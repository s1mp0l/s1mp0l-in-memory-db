//! Temporary command set (PING/ECHO/GET/SET) for the event-loop stage.

use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::HashMap;

pub type Store = HashMap<Bytes, Bytes>;

fn wrong_args(out: &mut BytesMut, name: &str) {
    out.error(&format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ));
}

pub fn execute(store: &mut Store, argv: &[Bytes], out: &mut BytesMut) {
    let Some(name) = argv.first() else { return };
    let n = argv.len();
    if name.eq_ignore_ascii_case(b"PING") {
        match n {
            1 => out.simple("PONG"),
            2 => out.bulk(&argv[1]),
            _ => wrong_args(out, "ping"),
        }
    } else if name.eq_ignore_ascii_case(b"ECHO") {
        if n == 2 {
            out.bulk(&argv[1]);
        } else {
            wrong_args(out, "echo");
        }
    } else if name.eq_ignore_ascii_case(b"GET") {
        if n != 2 {
            return wrong_args(out, "get");
        }
        match store.get(&argv[1]) {
            Some(v) => out.bulk(v),
            None => out.null(),
        }
    } else if name.eq_ignore_ascii_case(b"SET") {
        if n != 3 {
            return wrong_args(out, "set");
        }
        store.insert(argv[1].clone(), argv[2].clone());
        out.simple("OK");
    } else {
        let shown = String::from_utf8_lossy(&name[..name.len().min(128)]);
        out.error(&format!("ERR unknown command '{shown}'"));
    }
}
