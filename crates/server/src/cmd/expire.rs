//! TTL commands: EXPIRE family, TTL family, PERSIST.

use super::{Ctx, ERR_NOT_INT, argv_of, parse_i64};
use bytes::Bytes;
use resp::RespWrite;

/// Redis' "invalid expire time" error for `cmd`.
pub fn err_invalid_expire(cmd: &[u8]) -> String {
    format!(
        "ERR invalid expire time in '{}' command",
        String::from_utf8_lossy(cmd).to_ascii_lowercase()
    )
}

/// Convert a user value to an absolute unix time in ms. `unit_ms`: 1000 for seconds, 1 for ms.
/// `base`: `now` for relative commands, 0 for absolute ones. `None` on overflow.
pub fn absolute_ms(n: i64, unit_ms: i64, base: i64) -> Option<i64> {
    n.checked_mul(unit_ms)?.checked_add(base)
}

/// EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT key n [NX|XX|GT|LT]
fn expire_generic(ctx: &mut Ctx, argv: &[Bytes], unit_ms: i64, relative: bool) {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for a in &argv[3..] {
        if a.eq_ignore_ascii_case(b"NX") {
            nx = true;
        } else if a.eq_ignore_ascii_case(b"XX") {
            xx = true;
        } else if a.eq_ignore_ascii_case(b"GT") {
            gt = true;
        } else if a.eq_ignore_ascii_case(b"LT") {
            lt = true;
        } else {
            return ctx.out.error(&format!(
                "ERR Unsupported option {}",
                String::from_utf8_lossy(a)
            ));
        }
    }
    if nx && (xx || gt || lt) {
        return ctx
            .out
            .error("ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if gt && lt {
        return ctx
            .out
            .error("ERR GT and LT options at the same time are not compatible");
    }
    let Some(n) = parse_i64(&argv[2]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let now = ctx.db.now();
    let base = if relative { now as i64 } else { 0 };
    let Some(when) = absolute_ms(n, unit_ms, base) else {
        return ctx.out.error(&err_invalid_expire(&argv[0]));
    };
    let key = &argv[1];
    let Some(cur) = ctx.db.expire_of(key) else {
        return ctx.out.int(0);
    };
    // A key without TTL counts as "infinite" for GT/LT.
    let ok = match cur {
        None => !xx && !gt,
        Some(c) => !nx && !(gt && when <= c as i64) && !(lt && when >= c as i64),
    };
    if !ok {
        return ctx.out.int(0);
    }
    // A replica applying its master's stream never expires a key by itself (Redis
    // `checkAlreadyExpired`).
    if when <= now as i64 && !ctx.db.expiry_ignored() {
        ctx.db.remove(key);
        ctx.propagate(argv_of(&[b"DEL", key]));
    } else {
        ctx.db.set_expire(key, Some(when as u64));
        ctx.propagate(argv_of(&[b"PEXPIREAT", key, when.to_string().as_bytes()]));
    }
    ctx.dirty += 1;
    ctx.out.int(1);
}

pub fn expire(ctx: &mut Ctx, argv: &[Bytes]) {
    expire_generic(ctx, argv, 1000, true)
}
pub fn pexpire(ctx: &mut Ctx, argv: &[Bytes]) {
    expire_generic(ctx, argv, 1, true)
}
pub fn expireat(ctx: &mut Ctx, argv: &[Bytes]) {
    expire_generic(ctx, argv, 1000, false)
}
pub fn pexpireat(ctx: &mut Ctx, argv: &[Bytes]) {
    expire_generic(ctx, argv, 1, false)
}

/// TTL family: `absolute` = EXPIRETIME, `ms` = P-variant.
fn ttl_generic(ctx: &mut Ctx, key: &[u8], absolute: bool, ms: bool) {
    let now = ctx.db.now();
    match ctx.db.expire_of(key) {
        None => ctx.out.int(-2),
        Some(None) => ctx.out.int(-1),
        Some(Some(t)) => {
            let v = if absolute { t } else { t.saturating_sub(now) };
            ctx.out.int(if ms { v } else { (v + 500) / 1000 } as i64);
        }
    }
}

pub fn ttl(ctx: &mut Ctx, argv: &[Bytes]) {
    ttl_generic(ctx, &argv[1], false, false)
}
pub fn pttl(ctx: &mut Ctx, argv: &[Bytes]) {
    ttl_generic(ctx, &argv[1], false, true)
}
pub fn expiretime(ctx: &mut Ctx, argv: &[Bytes]) {
    ttl_generic(ctx, &argv[1], true, false)
}
pub fn pexpiretime(ctx: &mut Ctx, argv: &[Bytes]) {
    ttl_generic(ctx, &argv[1], true, true)
}

pub fn persist(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.expire_of(&argv[1]) {
        Some(Some(_)) => {
            ctx.db.set_expire(&argv[1], None);
            ctx.dirty += 1;
            ctx.out.int(1);
        }
        _ => ctx.out.int(0),
    }
}
