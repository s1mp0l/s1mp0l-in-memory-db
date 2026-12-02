//! Generic keyspace commands.

use super::{Ctx, ERR_NO_KEY, ERR_SYNTAX, Effect};
use crate::glob::glob_match;
use bytes::Bytes;
use resp::RespWrite;

pub fn del(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut n = 0;
    for k in &argv[1..] {
        if ctx.db.remove(k).is_some() {
            n += 1;
        }
    }
    ctx.dirty += n;
    ctx.out.int(n as i64);
}

pub fn exists(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut n = 0;
    for k in &argv[1..] {
        if ctx.db.lookup_read(k).is_some() {
            n += 1;
        }
    }
    ctx.out.int(n);
}

pub fn type_(ctx: &mut Ctx, argv: &[Bytes]) {
    let t = ctx
        .db
        .lookup_read(&argv[1])
        .map_or("none", |v| v.type_name());
    ctx.out.simple(t);
}

fn rename_generic(ctx: &mut Ctx, argv: &[Bytes], nx: bool) {
    let (src, dst) = (&argv[1], &argv[2]);
    if ctx.db.lookup_read(src).is_none() {
        return ctx.out.error(ERR_NO_KEY);
    }
    if src == dst {
        return if nx {
            ctx.out.int(0)
        } else {
            ctx.out.simple("OK")
        };
    }
    if nx && ctx.db.lookup_read(dst).is_some() {
        return ctx.out.int(0);
    }
    // TODO(stage 4): carry the source TTL over to `dst`.
    let v = ctx.db.remove(src).expect("checked above");
    ctx.db.set(dst, v);
    ctx.dirty += 1;
    if nx {
        ctx.out.int(1);
    } else {
        ctx.out.simple("OK");
    }
}

pub fn rename(ctx: &mut Ctx, argv: &[Bytes]) {
    rename_generic(ctx, argv, false)
}

pub fn renamenx(ctx: &mut Ctx, argv: &[Bytes]) {
    rename_generic(ctx, argv, true)
}

pub fn randomkey(ctx: &mut Ctx, _argv: &[Bytes]) {
    match ctx.db.random_key() {
        Some(k) => ctx.out.bulk(&k),
        None => ctx.out.null(),
    }
}

pub fn dbsize(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.out.int(ctx.db.len() as i64);
}

/// Optional ASYNC|SYNC argument.
fn flush_mode_ok(argv: &[Bytes]) -> bool {
    match argv.len() {
        1 => true,
        2 => argv[1].eq_ignore_ascii_case(b"ASYNC") || argv[1].eq_ignore_ascii_case(b"SYNC"),
        _ => false,
    }
}

pub fn flushdb(ctx: &mut Ctx, argv: &[Bytes]) {
    if !flush_mode_ok(argv) {
        return ctx.out.error(ERR_SYNTAX);
    }
    ctx.dirty += ctx.db.clear() as u64;
    ctx.out.simple("OK");
}

pub fn flushall(ctx: &mut Ctx, argv: &[Bytes]) {
    if !flush_mode_ok(argv) {
        return ctx.out.error(ERR_SYNTAX);
    }
    ctx.dirty += ctx.db.clear() as u64;
    // The other databases are not reachable from here; the event loop applies this.
    ctx.effects.push(Effect::FlushAll);
    ctx.out.simple("OK");
}

pub fn keys(ctx: &mut Ctx, argv: &[Bytes]) {
    let pat = &argv[1];
    let matched: Vec<&Bytes> = ctx.db.keys().filter(|k| glob_match(pat, k)).collect();
    ctx.out.array_len(matched.len());
    for k in matched {
        ctx.out.bulk(k);
    }
}
