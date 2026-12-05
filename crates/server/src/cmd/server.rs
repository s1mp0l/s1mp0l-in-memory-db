//! Connection and server-introspection commands (mostly stubs).

use super::{COMMANDS, Ctx, ERR_NOT_INT, wrong_args};
use crate::db::NUM_DBS;
use crate::glob::glob_match;
use crate::persist::bg;
use crate::{config, evict, mem};
use bytes::Bytes;
use resp::RespWrite;

pub fn ping(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len() <= 2 && ctx.client.in_pubsub() && !ctx.client.resp3 {
        // Subscribe mode (RESP2; RESP3 replies normally): a push-like two-element array.
        ctx.out.array_len(2);
        ctx.out.bulk(b"pong");
        return ctx.out.bulk(argv.get(1).map_or(&b""[..], |a| a));
    }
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
    ("proto-max-bulk-len", "536870912"),
    ("save", ""),
];

pub fn config(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = &argv[1];
    if sub.eq_ignore_ascii_case(b"GET") {
        if argv.len() < 3 {
            return wrong_args(ctx.out, "config|get");
        }
        let mut found: Vec<(&str, String)> = Vec::new();
        let dynamic = config::all_names().map(|k| (k, config::get(k).expect("listed")));
        let all: Vec<(&str, String)> = CONFIG
            .iter()
            .map(|&(k, v)| (k, v.to_string()))
            .chain(dynamic)
            .collect();
        for pat in &argv[2..] {
            let pat = pat.to_ascii_lowercase();
            for (k, v) in &all {
                if glob_match(&pat, k.as_bytes()) && !found.iter().any(|(fk, _)| fk == k) {
                    found.push((k, v.clone()));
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
        // Parameters from `config::all_names` take effect; the others are accepted and ignored.
        for pair in argv[2..].chunks(2) {
            let name = String::from_utf8_lossy(&pair[0]).to_ascii_lowercase();
            let value = String::from_utf8_lossy(&pair[1]);
            if let Err(e) = config::set(&name, &value) {
                return ctx.out.error(&format!(
                    "ERR CONFIG SET failed (possibly related to argument '{}') - {}",
                    name.replace(['\r', '\n'], " "),
                    e.replace(['\r', '\n'], " ")
                ));
            }
        }
        ctx.out.simple("OK");
    } else {
        unknown_sub(ctx, argv, "config");
    }
}

/// Server-wide numbers shown by INFO. The router fills it from every shard; the INFO handler
/// (only reached inside EXEC) from the shard it runs on.
#[derive(Debug, Default, Clone)]
pub struct InfoStats {
    pub blocked_clients: usize,
    pub pubsub_channels: usize,
    pub pubsub_patterns: usize,
    /// Database selected by the client and its key count.
    pub db: usize,
    pub keys: usize,
    pub threads: usize,
    /// Jobs waiting in each shard's queue (unbounded channels hide overload otherwise).
    pub queue_lens: Vec<usize>,
    /// Transactions scheduled on each shard (stage 11A).
    pub tx_queue_lens: Vec<usize>,
}

pub fn format_info(st: &InfoStats) -> String {
    let mut s = String::new();
    s.push_str("# Server\r\nredis_version:7.2.0\r\nredis_mode:standalone\r\narch_bits:64\r\n");
    s.push_str(&format!("process_id:{}\r\n", std::process::id()));
    s.push_str(&format!(
        "io_threads_active:0\r\nthreads:{}\r\n",
        st.threads
    ));
    let queues: Vec<String> = st.queue_lens.iter().map(|n| n.to_string()).collect();
    s.push_str(&format!("shard_queue_lengths:{}\r\n", queues.join(",")));
    let txq: Vec<String> = st.tx_queue_lens.iter().map(|n| n.to_string()).collect();
    s.push_str(&format!("tx_queue_lengths:{}\r\n\r\n", txq.join(",")));
    let used = mem::used_memory() as u64;
    let max = config::maxmemory();
    s.push_str(&format!(
        "# Memory\r\nused_memory:{used}\r\nused_memory_human:{}\r\nmaxmemory:{max}\r\nmaxmemory_human:{}\r\nmaxmemory_policy:{}\r\nlazyfree_pending_objects:{}\r\n\r\n",
        mem::human(used),
        mem::human(max),
        config::policy().name(),
        bg::pending_frees(),
    ));
    s.push_str(&crate::persist::job::info());
    s.push_str(&crate::repl::info());
    s.push_str(&format!(
        "# Clients\r\nblocked_clients:{}\r\n\r\n# Stats\r\nevicted_keys:{}\r\nlazyfreed_objects:{}\r\npubsub_channels:{}\r\npubsub_patterns:{}\r\n\r\n",
        st.blocked_clients,
        evict::evicted_keys(),
        bg::lazyfreed_objects(),
        st.pubsub_channels,
        st.pubsub_patterns,
    ));
    s.push_str("# Keyspace\r\n");
    if st.keys > 0 {
        s.push_str(&format!(
            "db{}:keys={},expires=0,avg_ttl=0\r\n",
            st.db, st.keys
        ));
    }
    s
}

/// INFO inside EXEC: numbers of the shard the transaction runs on (the whole server when
/// `--threads 1`). Outside a transaction the router answers INFO from every shard.
pub fn info(ctx: &mut Ctx, _argv: &[Bytes]) {
    let st = InfoStats {
        blocked_clients: ctx.blocked_clients,
        pubsub_channels: ctx.pubsub.num_channels(),
        pubsub_patterns: ctx.pubsub.num_patterns(),
        db: ctx.client.db,
        keys: ctx.db.len(),
        threads: 1,
        queue_lens: vec![0],
        tx_queue_lens: vec![0],
    };
    ctx.out.bulk(format_info(&st).as_bytes());
}

pub fn client(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = &argv[1];
    if sub.eq_ignore_ascii_case(b"SETNAME") {
        if argv.len() != 3 {
            return wrong_args(ctx.out, "client|setname");
        }
        if argv[2].iter().any(|&c| !(b'!'..=b'~').contains(&c)) {
            return ctx.out.error(ERR_BAD_NAME);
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

/// Rough byte estimate of a value (payload bytes plus a fixed per-element overhead).
fn approx_size(v: &crate::db::Value) -> usize {
    use crate::db::Value;
    const OVERHEAD: usize = 16;
    let b = |x: &Bytes| x.len() + OVERHEAD;
    OVERHEAD
        + match v {
            Value::Str(s) => s.len(),
            Value::List(l) => l.iter().map(b).sum(),
            Value::Hash(h) => h.iter().map(|(k, v)| b(k) + b(v)).sum(),
            Value::Set(s) => s.members().iter().map(b).sum(),
            Value::ZSet(z) => z.iter().map(|(k, _)| b(k) + 8).sum(),
        }
}

/// MEMORY USAGE key [SAMPLES n]: an estimate, not real allocator accounting.
pub fn memory(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv[1].eq_ignore_ascii_case(b"USAGE") && argv.len() >= 3 {
        match ctx.db.lookup_read(&argv[2]) {
            Some(v) => ctx.out.int(approx_size(v) as i64),
            None => ctx.out.null(),
        }
    } else {
        unknown_sub(ctx, argv, "memory");
    }
}

const ERR_BAD_NAME: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

/// HELLO [protover [AUTH username password] [SETNAME clientname]]: `HELLO 3` switches the
/// connection to RESP3 (the reply map is converted by the connection, `net/resp3.rs`). There
/// are no users or passwords: AUTH accepts the `default` user with any password, like Redis
/// without `requirepass`.
pub fn hello(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut ver = None;
    if let Some(v) = argv.get(1) {
        match super::parse_i64(v) {
            Some(n @ 2..=3) => ver = Some(n),
            Some(_) => return ctx.out.error("NOPROTO unsupported protocol version"),
            None => {
                return ctx
                    .out
                    .error("ERR Protocol version is not an integer or out of range");
            }
        }
    }
    let mut name = None;
    let mut i = 2;
    while i < argv.len() {
        let more = argv.len() - i - 1;
        if argv[i].eq_ignore_ascii_case(b"AUTH") && more >= 2 {
            if !argv[i + 1].eq_ignore_ascii_case(b"default") {
                return ctx
                    .out
                    .error("WRONGPASS invalid username-password pair or user is disabled.");
            }
            i += 3;
        } else if argv[i].eq_ignore_ascii_case(b"SETNAME") && more >= 1 {
            if argv[i + 1].iter().any(|&c| !(b'!'..=b'~').contains(&c)) {
                return ctx.out.error(ERR_BAD_NAME);
            }
            name = Some(argv[i + 1].clone());
            i += 2;
        } else {
            return ctx.out.error(&format!(
                "ERR Syntax error in HELLO option '{}'",
                String::from_utf8_lossy(&argv[i]).replace(['\r', '\n'], " ")
            ));
        }
    }
    if let Some(n) = name {
        ctx.client.name = (!n.is_empty()).then_some(n);
    }
    if let Some(v) = ver {
        ctx.client.resp3 = v == 3;
    }
    // RESP2 form: a flat array; a RESP3 connection gets it as a map.
    ctx.out.array_len(14);
    for (k, v) in [("server", "rudis"), ("version", "7.2.4")] {
        ctx.out.bulk(k.as_bytes());
        ctx.out.bulk(v.as_bytes());
    }
    ctx.out.bulk(b"proto");
    ctx.out.int(if ctx.client.resp3 { 3 } else { 2 });
    ctx.out.bulk(b"id");
    ctx.out.int(ctx.client.id as i64);
    ctx.out.bulk(b"mode");
    ctx.out.bulk(b"standalone");
    ctx.out.bulk(b"role");
    ctx.out.bulk(if crate::repl::is_replica() {
        &b"replica"[..]
    } else {
        b"master"
    });
    ctx.out.bulk(b"modules");
    ctx.out.array_len(0);
}

/// SAVE: synchronous snapshot of every database (the command pauses the loop while it runs).
pub fn save(ctx: &mut Ctx, _argv: &[Bytes]) {
    if let Err(e) = crate::persist::job::check_idle_for_save() {
        return ctx.out.error(&e);
    }
    let dbs: Vec<&crate::db::Db> = ctx
        .before
        .iter()
        .chain(std::iter::once(&*ctx.db))
        .chain(ctx.after.iter())
        .collect();
    let path = crate::persist::snapshot::config().path();
    match crate::persist::snapshot::save(&path, &dbs) {
        Ok(()) => {
            crate::persist::job::after_save();
            ctx.out.simple("OK")
        }
        Err(e) => ctx.out.error(&format!(
            "ERR snapshot failed: {}",
            e.to_string().replace(['\r', '\n'], " ")
        )),
    }
}
