//! Replication commands (stage 11C). `REPLICAOF`, `ROLE`, `WAIT`, `PSYNC` and `REPLCONF` are
//! served by the router and the connection (`repl`); the handlers here only answer when such a
//! command reaches a shard anyway (inside `MULTI`). `REPLFLUSH` is the replica's form of a
//! master's `FLUSHALL` / `FLUSHDB`.

use super::{Ctx, ERR_SYNTAX, Effect, parse_i64};
use crate::db::{Db, free_value};
use crate::shard::shard_of;
use bytes::Bytes;
use resp::RespWrite;

pub fn not_here(ctx: &mut Ctx, argv: &[Bytes]) {
    ctx.out.error(&format!(
        "ERR {} is not allowed inside a transaction",
        String::from_utf8_lossy(&argv[0]).to_ascii_uppercase()
    ));
}

/// `REPLFLUSH n s ALL|DB [ASYNC|SYNC]`: a `FLUSHALL` / `FLUSHDB` that master shard `s` of `n`
/// logged. Every master shard logs its own copy and each one only stands for that shard's
/// keys: the copies reach the replica at different points of the interleaved streams, so a
/// copy deletes only the keys owned by master shard `s` (all keys when `n` is 1). Without that,
/// a late copy would delete keys another master shard wrote after the flush.
pub fn replflush(ctx: &mut Ctx, argv: &[Bytes]) {
    let n = parse_i64(&argv[1]).filter(|&n| n >= 1);
    let s = parse_i64(&argv[2]).filter(|&s| s >= 0);
    let all = argv[3].eq_ignore_ascii_case(b"ALL");
    let lazy = match argv.get(4) {
        None => Some(false),
        Some(a) if a.eq_ignore_ascii_case(b"ASYNC") => Some(true),
        Some(a) if a.eq_ignore_ascii_case(b"SYNC") => Some(false),
        Some(_) => None,
    };
    let (Some(n), Some(s), Some(lazy)) = (n, s, lazy) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    if !all && !argv[3].eq_ignore_ascii_case(b"DB") || argv.len() > 5 {
        return ctx.out.error(ERR_SYNTAX);
    }
    let (n, s) = (n as usize, s as usize);
    if n == 1 {
        ctx.dirty += ctx.db.flush(lazy).max(1) as u64;
        if all {
            ctx.effects.push(Effect::FlushAll { lazy });
        }
    } else {
        let mut removed = scoped_flush(ctx.db, n, s);
        if all {
            for d in ctx.before.iter_mut().chain(ctx.after.iter_mut()) {
                removed += scoped_flush(d, n, s);
            }
        }
        ctx.dirty += removed.max(1) as u64;
    }
    ctx.out.simple("OK");
}

/// Delete every key of `db` owned by shard `s` of `n`.
fn scoped_flush(db: &mut Db, n: usize, s: usize) -> usize {
    let mut keys: Vec<Bytes> = Vec::new();
    let mut cursor = 0;
    loop {
        cursor = db.scan(cursor, |k, _| {
            if shard_of(k, n) == s {
                keys.push(k.clone());
            }
        });
        if cursor == 0 {
            break;
        }
    }
    let mut removed = 0;
    for k in keys {
        if let Some(v) = db.remove(&k) {
            free_value(v, false);
            removed += 1;
        }
    }
    removed
}
