//! Connection and server-introspection commands (mostly stubs).

use super::{COMMANDS, Ctx, ERR_NOT_INT, wrong_args};
use crate::db::NUM_DBS;
use crate::glob::glob_match;
use bytes::Bytes;
use resp::RespWrite;

pub fn ping(ctx: &mut Ctx, argv: &[Bytes]) {
    match argv.len() {
        1 => ctx.out.simple("PONG"),
        2 => ctx.out.bulk(&argv[1]),
        _ => wrong_args(ctx.out, "ping"),
    }
}

pub fn echo(ctx: &mut Ctx, argv: &[Bytes]) {
    ctx.out.bulk(&argv[1]);
}

pub fn select(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(id) = super::parse_i64(&argv[1]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    if id < 0 || id as usize >= NUM_DBS {
        return ctx.out.error("ERR DB index is out of range");
    }
    ctx.client.db = id as usize;
    ctx.out.simple("OK");
}

pub fn quit(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.client.close = true;
    ctx.out.simple("OK");
}

fn unknown_sub(ctx: &mut Ctx, argv: &[Bytes], cmd: &str) {
    ctx.out.error(&format!(
        "ERR unknown subcommand '{}'. Try {} HELP.",
        String::from_utf8_lossy(&argv[1]).replace(['\r', '\n'], " "),
        cmd.to_ascii_uppercase()
    ));
}

pub fn command(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len() == 1 || argv[1].eq_ignore_ascii_case(b"DOCS") {
        // Stub: clients only need a well-formed reply.
        return ctx.out.array_len(0);
    }
    if argv[1].eq_ignore_ascii_case(b"COUNT") {
        return ctx.out.int(COMMANDS.len() as i64);
    }
    unknown_sub(ctx, argv, "command");
}

const CONFIG: &[(&str, &str)] = &[
    ("appendonly", "no"),
    ("databases", "16"),
    ("hz", "10"),
    ("maxclients", "10000"),
    ("maxmemory", "0"),
    ("proto-max-bulk-len", "536870912"),
    ("save", ""),
    ("timeout", "0"),
];

pub fn config(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = &argv[1];
    if sub.eq_ignore_ascii_case(b"GET") {
        if argv.len() < 3 {
            return wrong_args(ctx.out, "config|get");
        }
        let mut found: Vec<(&str, &str)> = Vec::new();
        for pat in &argv[2..] {
            let pat = pat.to_ascii_lowercase();
            for &(k, v) in CONFIG {
                if glob_match(&pat, k.as_bytes()) && !found.iter().any(|(fk, _)| *fk == k) {
                    found.push((k, v));
                }
            }
        }
        ctx.out.array_len(found.len() * 2);
        for (k, v) in found {
            ctx.out.bulk(k.as_bytes());
            ctx.out.bulk(v.as_bytes());
        }
    } else if sub.eq_ignore_ascii_case(b"SET") {
        if argv.len() < 4 || !argv.len().is_multiple_of(2) {
            return wrong_args(ctx.out, "config|set");
        }
        // Stub: accepted and ignored.
        ctx.out.simple("OK");
    } else {
        unknown_sub(ctx, argv, "config");
    }
}

pub fn info(ctx: &mut Ctx, _argv: &[Bytes]) {
    let mut s = String::new();
    s.push_str("# Server\r\nredis_version:7.2.0\r\nredis_mode:standalone\r\narch_bits:64\r\n");
    s.push_str(&format!("process_id:{}\r\n\r\n", std::process::id()));
    s.push_str("# Keyspace\r\n");
    let n = ctx.db.len();
    if n > 0 {
        s.push_str(&format!(
            "db{}:keys={n},expires=0,avg_ttl=0\r\n",
            ctx.client.db
        ));
    }
    ctx.out.bulk(s.as_bytes());
}

pub fn client(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = &argv[1];
    if sub.eq_ignore_ascii_case(b"SETNAME") {
        if argv.len() != 3 {
            return wrong_args(ctx.out, "client|setname");
        }
        if argv[2].iter().any(|&c| !(b'!'..=b'~').contains(&c)) {
            return ctx
                .out
                .error("ERR Client names cannot contain spaces, newlines or special characters.");
        }
        ctx.client.name = (!argv[2].is_empty()).then(|| argv[2].clone());
        ctx.out.simple("OK");
    } else if sub.eq_ignore_ascii_case(b"GETNAME") {
        match &ctx.client.name {
            Some(n) => ctx.out.bulk(n),
            None => ctx.out.null(),
        }
    } else if sub.eq_ignore_ascii_case(b"SETINFO") {
        if argv.len() != 4 {
            return wrong_args(ctx.out, "client|setinfo");
        }
        let attr = &argv[2];
        if attr.eq_ignore_ascii_case(b"LIB-NAME") || attr.eq_ignore_ascii_case(b"LIB-VER") {
            ctx.out.simple("OK");
        } else {
            ctx.out.error(&format!(
                "ERR Unrecognized option '{}'",
                String::from_utf8_lossy(attr).replace(['\r', '\n'], " ")
            ));
        }
    } else {
        unknown_sub(ctx, argv, "client");
    }
}

/// FUNCTION stub: only FLUSH (used by the test harness).
pub fn function(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv[1].eq_ignore_ascii_case(b"FLUSH") {
        ctx.out.simple("OK");
    } else {
        unknown_sub(ctx, argv, "function");
    }
}

pub fn time(ctx: &mut Ctx, _argv: &[Bytes]) {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    ctx.out.array_len(2);
    ctx.out.bulk(d.as_secs().to_string().as_bytes());
    ctx.out.bulk(d.subsec_micros().to_string().as_bytes());
}
