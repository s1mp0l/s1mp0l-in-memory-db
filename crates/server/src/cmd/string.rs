//! String and counter commands.

use super::{
    Ctx, ERR_NOT_FLOAT, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, MAX_STRING_LEN, parse_i64,
    wrong_args,
};
use crate::db::{Db, Value};
use bytes::Bytes;
use resp::RespWrite;

struct WrongType;

fn get_str<'a>(db: &'a mut Db, key: &[u8]) -> Result<Option<&'a Vec<u8>>, WrongType> {
    match db.lookup_read(key) {
        None => Ok(None),
        Some(v) => v.as_str().map(Some).ok_or(WrongType),
    }
}

fn get_str_mut<'a>(db: &'a mut Db, key: &[u8]) -> Result<Option<&'a mut Vec<u8>>, WrongType> {
    match db.lookup_write(key) {
        None => Ok(None),
        Some(v) => v.as_str_mut().map(Some).ok_or(WrongType),
    }
}

fn reply_opt(out: &mut bytes::BytesMut, v: Option<&[u8]>) {
    match v {
        Some(s) => out.bulk(s),
        None => out.null(),
    }
}

pub fn get(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_str(ctx.db, &argv[1]) {
        Ok(v) => reply_opt(ctx.out, v.map(|v| v.as_slice())),
        Err(WrongType) => ctx.out.error(ERR_WRONGTYPE),
    }
}

pub fn set(ctx: &mut Ctx, argv: &[Bytes]) {
    let (mut nx, mut xx, mut get, mut keepttl, mut has_expire) =
        (false, false, false, false, false);
    let mut i = 3;
    while i < argv.len() {
        let a = &argv[i];
        let is = |s: &str| a.eq_ignore_ascii_case(s.as_bytes());
        if is("NX") && !xx {
            nx = true;
        } else if is("XX") && !nx {
            xx = true;
        } else if is("GET") {
            get = true;
        } else if is("KEEPTTL") && !has_expire {
            keepttl = true;
        } else if (is("EX") || is("PX") || is("EXAT") || is("PXAT"))
            && !keepttl
            && !has_expire
            && i + 1 < argv.len()
        {
            let Some(n) = parse_i64(&argv[i + 1]) else {
                return ctx.out.error(ERR_NOT_INT);
            };
            let mult = if is("EX") || is("EXAT") { 1000 } else { 1 };
            if n <= 0 || n.checked_mul(mult).is_none() {
                return ctx.out.error("ERR invalid expire time in 'set' command");
            }
            has_expire = true;
            i += 1;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 1;
    }
    // TODO(stage 4): EX/PX/EXAT/PXAT are validated but not applied yet; plain SET
    // (without KEEPTTL) must clear any existing TTL.
    let _ = keepttl;

    let old = if get {
        match get_str(ctx.db, &argv[1]) {
            Ok(v) => v.cloned(),
            Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        }
    } else {
        None
    };
    let exists = get && old.is_some() || !get && ctx.db.lookup_read(&argv[1]).is_some();
    if (nx && exists) || (xx && !exists) {
        if get {
            reply_opt(ctx.out, old.as_deref());
        } else {
            ctx.out.null();
        }
        return;
    }
    ctx.db.set(&argv[1], Value::Str(argv[2].to_vec()));
    ctx.dirty += 1;
    if get {
        reply_opt(ctx.out, old.as_deref());
    } else {
        ctx.out.simple("OK");
    }
}

pub fn setnx(ctx: &mut Ctx, argv: &[Bytes]) {
    if ctx.db.lookup_read(&argv[1]).is_some() {
        return ctx.out.int(0);
    }
    ctx.db.set(&argv[1], Value::Str(argv[2].to_vec()));
    ctx.dirty += 1;
    ctx.out.int(1);
}

pub fn getset(ctx: &mut Ctx, argv: &[Bytes]) {
    let old = match get_str(ctx.db, &argv[1]) {
        Ok(v) => v.cloned(),
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
    };
    ctx.db.set(&argv[1], Value::Str(argv[2].to_vec()));
    ctx.dirty += 1;
    reply_opt(ctx.out, old.as_deref());
}

pub fn getdel(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_str(ctx.db, &argv[1]) {
        Err(WrongType) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.null(),
        Ok(Some(_)) => {
            if let Some(Value::Str(s)) = ctx.db.remove(&argv[1]) {
                ctx.out.bulk(&s);
            }
            ctx.dirty += 1;
        }
    }
}

pub fn mget(ctx: &mut Ctx, argv: &[Bytes]) {
    ctx.out.array_len(argv.len() - 1);
    for k in &argv[1..] {
        // Non-string values reply nil, not WRONGTYPE.
        let v = ctx.db.lookup_read(k).and_then(|v| v.as_str());
        reply_opt(ctx.out, v.map(|v| v.as_slice()));
    }
}

pub fn mset(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len().is_multiple_of(2) {
        return wrong_args(ctx.out, "mset");
    }
    for kv in argv[1..].chunks(2) {
        ctx.db.set(&kv[0], Value::Str(kv[1].to_vec()));
        ctx.dirty += 1;
    }
    ctx.out.simple("OK");
}

pub fn msetnx(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len().is_multiple_of(2) {
        return wrong_args(ctx.out, "msetnx");
    }
    for kv in argv[1..].chunks(2) {
        if ctx.db.lookup_read(&kv[0]).is_some() {
            return ctx.out.int(0);
        }
    }
    for kv in argv[1..].chunks(2) {
        ctx.db.set(&kv[0], Value::Str(kv[1].to_vec()));
        ctx.dirty += 1;
    }
    ctx.out.int(1);
}

const ERR_TOO_BIG: &str = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";

pub fn append(ctx: &mut Ctx, argv: &[Bytes]) {
    let len = match get_str_mut(ctx.db, &argv[1]) {
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(Some(s)) => {
            if s.len().saturating_add(argv[2].len()) > MAX_STRING_LEN {
                return ctx.out.error(ERR_TOO_BIG);
            }
            s.extend_from_slice(&argv[2]);
            s.len()
        }
        Ok(None) => {
            ctx.db.set(&argv[1], Value::Str(argv[2].to_vec()));
            argv[2].len()
        }
    };
    ctx.dirty += 1;
    ctx.out.int(len as i64);
}

pub fn strlen(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_str(ctx.db, &argv[1]) {
        Ok(v) => ctx.out.int(v.map_or(0, |s| s.len()) as i64),
        Err(WrongType) => ctx.out.error(ERR_WRONGTYPE),
    }
}

pub fn getrange(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(mut start), Some(mut end)) = (parse_i64(&argv[2]), parse_i64(&argv[3])) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let s = match get_str(ctx.db, &argv[1]) {
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.bulk(b""),
        Ok(Some(s)) => s,
    };
    let len = s.len() as i64;
    if (start < 0 && end < 0 && start > end) || len == 0 {
        return ctx.out.bulk(b"");
    }
    if start < 0 {
        start = start.saturating_add(len);
    }
    if end < 0 {
        end = end.saturating_add(len);
    }
    start = start.max(0);
    end = end.max(0).min(len - 1);
    if start > end {
        return ctx.out.bulk(b"");
    }
    ctx.out.bulk(&s[start as usize..=end as usize]);
}

pub fn setrange(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(offset) = parse_i64(&argv[2]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let val = &argv[3];
    let existing = match get_str_mut(ctx.db, &argv[1]) {
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(e) => e,
    };
    if offset < 0 {
        return ctx.out.error("ERR offset is out of range");
    }
    let offset = offset as usize;
    if val.is_empty() {
        // Nothing to write: never creates a key.
        return ctx.out.int(existing.map_or(0, |s| s.len()) as i64);
    }
    if offset.saturating_add(val.len()) > MAX_STRING_LEN {
        return ctx.out.error(ERR_TOO_BIG);
    }
    let end = offset + val.len();
    let new_len = match existing {
        Some(s) => {
            if s.len() < end {
                s.resize(end, 0);
            }
            s[offset..end].copy_from_slice(val);
            s.len()
        }
        None => {
            let mut s = vec![0u8; end];
            s[offset..].copy_from_slice(val);
            ctx.db.set(&argv[1], Value::Str(s));
            end
        }
    };
    ctx.dirty += 1;
    ctx.out.int(new_len as i64);
}

fn incr_generic(ctx: &mut Ctx, key: &[u8], delta: i64) {
    let cur = match get_str(ctx.db, key) {
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => 0,
        Ok(Some(s)) => match parse_i64(s) {
            Some(n) => n,
            None => return ctx.out.error(ERR_NOT_INT),
        },
    };
    let Some(new) = cur.checked_add(delta) else {
        return ctx.out.error("ERR increment or decrement would overflow");
    };
    ctx.db.set(key, Value::Str(new.to_string().into_bytes()));
    ctx.dirty += 1;
    ctx.out.int(new);
}

pub fn incr(ctx: &mut Ctx, argv: &[Bytes]) {
    incr_generic(ctx, &argv[1], 1)
}

pub fn decr(ctx: &mut Ctx, argv: &[Bytes]) {
    incr_generic(ctx, &argv[1], -1)
}

pub fn incrby(ctx: &mut Ctx, argv: &[Bytes]) {
    match parse_i64(&argv[2]) {
        Some(d) => incr_generic(ctx, &argv[1], d),
        None => ctx.out.error(ERR_NOT_INT),
    }
}

pub fn decrby(ctx: &mut Ctx, argv: &[Bytes]) {
    match parse_i64(&argv[2]) {
        Some(i64::MIN) => ctx.out.error("ERR decrement would overflow"),
        Some(d) => incr_generic(ctx, &argv[1], -d),
        None => ctx.out.error(ERR_NOT_INT),
    }
}

/// Parse a float like Redis (`strtold`, no surrounding spaces, NaN rejected).
fn parse_float(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.starts_with(|c: char| c.is_whitespace()) {
        return None;
    }
    let v: f64 = s.parse().ok()?;
    (!v.is_nan()).then_some(v)
}

/// Format like Redis' "human friendly" long double output: no exponent, no
/// trailing zeros. Redis computes in 80-bit long double; we use f64 and round
/// to 15 significant digits so that e.g. 0.1 + 0.2 prints as 0.3.
fn format_float(v: f64) -> String {
    if v == 0.0 {
        return "0".into();
    }
    if v.abs() < 1.0 {
        // Fixed 16 decimals, like Redis' fixed-point output (and no "-0").
        let s = format!("{v:.16}");
        let s = s.trim_end_matches('0').trim_end_matches('.');
        return if s == "-0" { "0".into() } else { s.into() };
    }
    let rounded: f64 = format!("{v:.14e}").parse().unwrap_or(v);
    format!("{rounded}")
}

pub fn incrbyfloat(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(incr) = parse_float(&argv[2]) else {
        return ctx.out.error(ERR_NOT_FLOAT);
    };
    let cur = match get_str(ctx.db, &argv[1]) {
        Err(WrongType) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => 0.0,
        Ok(Some(s)) => match parse_float(s) {
            Some(f) => f,
            None => return ctx.out.error(ERR_NOT_FLOAT),
        },
    };
    let new = cur + incr;
    if !new.is_finite() {
        return ctx.out.error("ERR increment would produce NaN or Infinity");
    }
    let s = format_float(new).into_bytes();
    ctx.out.bulk(&s);
    ctx.db.set(&argv[1], Value::Str(s));
    ctx.dirty += 1;
}

#[cfg(test)]
mod tests {
    use super::format_float;

    #[test]
    fn float_format() {
        assert_eq!(format_float(10.5 + 0.1), "10.6");
        assert_eq!(format_float(0.1 + 0.2), "0.3");
        assert_eq!(format_float(3.0), "3");
        assert_eq!(format_float(-1.5), "-1.5");
        assert_eq!(format_float(5200.0), "5200");
        assert_eq!(format_float(1e20), "100000000000000000000");
        assert_eq!(format_float(1.5e-7), "0.00000015");
        assert_eq!(format_float(1.0 / 41.0 - 0.024390243902439), "0");
        assert_eq!(format_float(-1e-20), "0");
    }
}
