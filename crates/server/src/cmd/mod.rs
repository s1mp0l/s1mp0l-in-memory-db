//! Command table, dispatch and the per-command context.

mod aofcmd;
mod expire;
mod hash;
mod keys;
mod list;
mod server;
mod set;
mod string;
mod zset;

use crate::db::Db;
use bitflags::bitflags;
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::HashMap;

pub const ERR_WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";
pub const ERR_NOT_FLOAT: &str = "ERR value is not a valid float";
pub const ERR_SYNTAX: &str = "ERR syntax error";
pub const ERR_NO_KEY: &str = "ERR no such key";

pub const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CmdFlags: u16 {
        const WRITE    = 1 << 0;
        const READONLY = 1 << 1;
        const DENYOOM  = 1 << 2;
        const ADMIN    = 1 << 3;
        const BLOCKING = 1 << 4;
        const NO_MULTI = 1 << 5;
    }
}

/// Per-connection state visible to commands.
#[derive(Default)]
pub struct ClientState {
    pub db: usize,
    pub name: Option<Bytes>,
    /// Close the connection after flushing replies (QUIT).
    pub close: bool,
}

/// Side effects a handler asks the event loop to apply after it returns.
#[derive(Debug)]
pub enum Effect {
    /// Empty every database (FLUSHALL); `lazy`: hand the tables to the background thread.
    FlushAll { lazy: bool },
    /// BGREWRITEAOF: compact the append-only file.
    RewriteAof,
}

pub struct Ctx<'a> {
    /// The database selected by the client.
    pub db: &'a mut Db,
    /// Databases before and after the selected one (for COPY / MOVE).
    pub before: &'a mut [Db],
    pub after: &'a mut [Db],
    pub out: &'a mut BytesMut,
    pub client: &'a mut ClientState,
    pub dirty: u64,
    pub effects: Vec<Effect>,
    /// Commands to append to the AOF instead of the client's own (relative TTLs, random
    /// choices and float results are turned into deterministic forms).
    pub rewrite: Option<Vec<Vec<Bytes>>>,
}

pub use zset::format_score;

/// Build an argv from byte-string parts.
pub fn argv_of(parts: &[&[u8]]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::copy_from_slice(p)).collect()
}

impl Ctx<'_> {
    /// Append `cmd` to what the AOF records for the current command (replaces the original).
    pub fn propagate(&mut self, cmd: Vec<Bytes>) {
        self.rewrite.get_or_insert_with(Vec::new).push(cmd);
    }

    /// A database other than the selected one.
    pub fn other_db(&mut self, idx: usize) -> Option<&mut Db> {
        let cur = self.client.db;
        if idx < cur {
            self.before.get_mut(idx)
        } else if idx > cur {
            self.after.get_mut(idx - cur - 1)
        } else {
            None
        }
    }
}

pub type Handler = fn(&mut Ctx, &[Bytes]);

pub struct CommandSpec {
    pub name: &'static str,
    /// 2 = exactly 2 including the command name; -3 = at least 3.
    pub arity: i16,
    pub flags: CmdFlags,
    #[allow(dead_code)] // used for shard selection (stage 9)
    pub first_key: i8,
    #[allow(dead_code)]
    pub last_key: i8,
    #[allow(dead_code)]
    pub key_step: i8,
    pub handler: Handler,
}

const fn spec(
    name: &'static str,
    arity: i16,
    flags: CmdFlags,
    keys: (i8, i8, i8),
    handler: Handler,
) -> CommandSpec {
    CommandSpec {
        name,
        arity,
        flags,
        first_key: keys.0,
        last_key: keys.1,
        key_step: keys.2,
        handler,
    }
}

const NOKEY: (i8, i8, i8) = (0, 0, 0);
const ONE: (i8, i8, i8) = (1, 1, 1);
const ALL: (i8, i8, i8) = (1, -1, 1);
const R: CmdFlags = CmdFlags::READONLY;
const W: CmdFlags = CmdFlags::WRITE;
const WM: CmdFlags = CmdFlags::WRITE.union(CmdFlags::DENYOOM);
const A: CmdFlags = CmdFlags::ADMIN;

pub static COMMANDS: &[CommandSpec] = &[
    // strings
    spec("get", 2, R, ONE, string::get),
    spec("set", -3, WM, ONE, string::set),
    spec("setnx", 3, WM, ONE, string::setnx),
    spec("getset", 3, WM, ONE, string::getset),
    spec("getdel", 2, W, ONE, string::getdel),
    spec("mget", -2, R, ALL, string::mget),
    spec("mset", -3, WM, (1, -1, 2), string::mset),
    spec("msetnx", -3, WM, (1, -1, 2), string::msetnx),
    spec("append", 3, WM, ONE, string::append),
    spec("strlen", 2, R, ONE, string::strlen),
    spec("getrange", 4, R, ONE, string::getrange),
    spec("substr", 4, R, ONE, string::getrange),
    spec("setrange", 4, WM, ONE, string::setrange),
    spec("incr", 2, WM, ONE, string::incr),
    spec("decr", 2, WM, ONE, string::decr),
    spec("incrby", 3, WM, ONE, string::incrby),
    spec("decrby", 3, WM, ONE, string::decrby),
    spec("incrbyfloat", 3, WM, ONE, string::incrbyfloat),
    // expiry
    spec("expire", -3, W, ONE, expire::expire),
    spec("pexpire", -3, W, ONE, expire::pexpire),
    spec("expireat", -3, W, ONE, expire::expireat),
    spec("pexpireat", -3, W, ONE, expire::pexpireat),
    spec("ttl", 2, R, ONE, expire::ttl),
    spec("pttl", 2, R, ONE, expire::pttl),
    spec("expiretime", 2, R, ONE, expire::expiretime),
    spec("pexpiretime", 2, R, ONE, expire::pexpiretime),
    spec("persist", 2, W, ONE, expire::persist),
    spec("setex", 4, WM, ONE, string::setex),
    spec("psetex", 4, WM, ONE, string::psetex),
    spec("getex", -2, W, ONE, string::getex),
    // lists
    spec("lpush", -3, WM, ONE, list::lpush),
    spec("rpush", -3, WM, ONE, list::rpush),
    spec("lpushx", -3, WM, ONE, list::lpushx),
    spec("rpushx", -3, WM, ONE, list::rpushx),
    spec("lpop", -2, W, ONE, list::lpop),
    spec("rpop", -2, W, ONE, list::rpop),
    spec("llen", 2, R, ONE, list::llen),
    spec("lrange", 4, R, ONE, list::lrange),
    spec("lindex", 3, R, ONE, list::lindex),
    spec("lset", 4, WM, ONE, list::lset),
    spec("lrem", 4, W, ONE, list::lrem),
    spec("ltrim", 4, W, ONE, list::ltrim),
    spec("linsert", 5, WM, ONE, list::linsert),
    spec("lmove", 5, WM, (1, 2, 1), list::lmove),
    spec("rpoplpush", 3, WM, (1, 2, 1), list::rpoplpush),
    spec("lpos", -3, R, ONE, list::lpos),
    // movable keys (numkeys form): no static key range
    spec("lmpop", -4, W, NOKEY, list::lmpop),
    // hashes
    spec("hset", -4, WM, ONE, hash::hset),
    spec("hmset", -4, WM, ONE, hash::hmset),
    spec("hsetnx", 4, WM, ONE, hash::hsetnx),
    spec("hget", 3, R, ONE, hash::hget),
    spec("hmget", -3, R, ONE, hash::hmget),
    spec("hdel", -3, W, ONE, hash::hdel),
    spec("hgetall", 2, R, ONE, hash::hgetall),
    spec("hexists", 3, R, ONE, hash::hexists),
    spec("hlen", 2, R, ONE, hash::hlen),
    spec("hkeys", 2, R, ONE, hash::hkeys),
    spec("hvals", 2, R, ONE, hash::hvals),
    spec("hstrlen", 3, R, ONE, hash::hstrlen),
    spec("hincrby", 4, WM, ONE, hash::hincrby),
    spec("hincrbyfloat", 4, WM, ONE, hash::hincrbyfloat),
    spec("hrandfield", -2, R, ONE, hash::hrandfield),
    spec("hscan", -3, R, ONE, hash::hscan),
    // sets
    spec("sadd", -3, WM, ONE, set::sadd),
    spec("srem", -3, W, ONE, set::srem),
    spec("sismember", 3, R, ONE, set::sismember),
    spec("smismember", -3, R, ONE, set::smismember),
    spec("smembers", 2, R, ONE, set::smembers),
    spec("scard", 2, R, ONE, set::scard),
    spec("spop", -2, W, ONE, set::spop),
    spec("srandmember", -2, R, ONE, set::srandmember),
    spec("smove", 4, W, (1, 2, 1), set::smove),
    spec("sinter", -2, R, (1, -1, 1), set::sinter),
    spec("sintercard", -3, R, NOKEY, set::sintercard),
    spec("sunion", -2, R, (1, -1, 1), set::sunion),
    spec("sdiff", -2, R, (1, -1, 1), set::sdiff),
    spec("sinterstore", -3, WM, (1, -1, 1), set::sinterstore),
    spec("sunionstore", -3, WM, (1, -1, 1), set::sunionstore),
    spec("sdiffstore", -3, WM, (1, -1, 1), set::sdiffstore),
    spec("sscan", -3, R, ONE, set::sscan),
    // sorted sets
    spec("zadd", -4, WM, ONE, zset::zadd),
    spec("zincrby", 4, WM, ONE, zset::zincrby),
    spec("zrem", -3, W, ONE, zset::zrem),
    spec("zcard", 2, R, ONE, zset::zcard),
    spec("zscore", 3, R, ONE, zset::zscore),
    spec("zmscore", -3, R, ONE, zset::zmscore),
    spec("zrank", -3, R, ONE, zset::zrank),
    spec("zrevrank", -3, R, ONE, zset::zrevrank),
    spec("zcount", 4, R, ONE, zset::zcount),
    spec("zlexcount", 4, R, ONE, zset::zlexcount),
    spec("zrange", -4, R, ONE, zset::zrange),
    spec("zrevrange", -4, R, ONE, zset::zrevrange),
    spec("zrangebyscore", -4, R, ONE, zset::zrangebyscore),
    spec("zrevrangebyscore", -4, R, ONE, zset::zrevrangebyscore),
    spec("zrangebylex", -4, R, ONE, zset::zrangebylex),
    spec("zrevrangebylex", -4, R, ONE, zset::zrevrangebylex),
    spec("zrangestore", -5, WM, (1, 2, 1), zset::zrangestore),
    spec("zremrangebyrank", 4, W, ONE, zset::zremrangebyrank),
    spec("zremrangebyscore", 4, W, ONE, zset::zremrangebyscore),
    spec("zremrangebylex", 4, W, ONE, zset::zremrangebylex),
    spec("zpopmin", -2, W, ONE, zset::zpopmin),
    spec("zpopmax", -2, W, ONE, zset::zpopmax),
    spec("zmpop", -4, W, NOKEY, zset::zmpop),
    spec("zunionstore", -4, WM, NOKEY, zset::zunionstore),
    spec("zinterstore", -4, WM, NOKEY, zset::zinterstore),
    spec("zdiffstore", -4, WM, NOKEY, zset::zdiffstore),
    spec("zunion", -3, R, NOKEY, zset::zunion),
    spec("zinter", -3, R, NOKEY, zset::zinter),
    spec("zdiff", -3, R, NOKEY, zset::zdiff),
    spec("zintercard", -3, R, NOKEY, zset::zintercard),
    spec("zrandmember", -2, R, ONE, zset::zrandmember),
    spec("zscan", -3, R, ONE, zset::zscan),
    // keys
    spec("del", -2, W, ALL, keys::del),
    spec("unlink", -2, W, ALL, keys::unlink),
    spec("exists", -2, R, ALL, keys::exists),
    spec("type", 2, R, ONE, keys::type_),
    spec("copy", -3, WM, (1, 2, 1), keys::copy),
    spec("move", 3, W, ONE, keys::move_),
    spec("rename", 3, W, (1, 2, 1), keys::rename),
    spec("renamenx", 3, W, (1, 2, 1), keys::renamenx),
    spec("randomkey", 1, R, NOKEY, keys::randomkey),
    spec("dbsize", 1, R, NOKEY, keys::dbsize),
    spec("flushdb", -1, W, NOKEY, keys::flushdb),
    spec("flushall", -1, W, NOKEY, keys::flushall),
    spec("save", 1, A, NOKEY, server::save),
    spec("keys", 2, R, NOKEY, keys::keys),
    spec("scan", -2, R, NOKEY, keys::scan),
    spec("select", 2, CmdFlags::empty(), NOKEY, server::select),
    // server
    spec("ping", -1, R, NOKEY, server::ping),
    spec("echo", 2, R, NOKEY, server::echo),
    spec("time", 1, R, NOKEY, server::time),
    spec("command", -1, R, NOKEY, server::command),
    spec("config", -2, A, NOKEY, server::config),
    spec("info", -1, R, NOKEY, server::info),
    spec("client", -2, A, NOKEY, server::client),
    spec("quit", -1, CmdFlags::empty(), NOKEY, server::quit),
    spec("function", -2, A, NOKEY, server::function),
    spec("hello", -1, CmdFlags::empty(), NOKEY, server::hello),
    spec("bgrewriteaof", 1, A, NOKEY, aofcmd::bgrewriteaof),
    spec("memory", -2, R, NOKEY, server::memory),
];

pub struct CommandTable {
    map: HashMap<String, &'static CommandSpec>,
}

impl Default for CommandTable {
    fn default() -> Self {
        Self::new()
    }
}

impl CommandTable {
    pub fn new() -> Self {
        // Keys are upper-case names.
        let map = COMMANDS
            .iter()
            .map(|c| (c.name.to_ascii_uppercase(), c))
            .collect();
        CommandTable { map }
    }

    pub fn lookup(&self, name: &[u8]) -> Option<&'static CommandSpec> {
        let mut buf = [0u8; 32];
        let dst = buf.get_mut(..name.len())?;
        dst.copy_from_slice(name);
        dst.make_ascii_uppercase();
        self.map.get(std::str::from_utf8(dst).ok()?).copied()
    }

    /// Look up, check arity and run the handler. Returns the spec if the handler ran.
    pub fn execute(&self, ctx: &mut Ctx, argv: &[Bytes]) -> Option<&'static CommandSpec> {
        let name = argv.first()?;
        let Some(spec) = self.lookup(name) else {
            unknown_command(ctx.out, argv);
            return None;
        };
        let n = argv.len() as i32;
        let arity = spec.arity as i32;
        if (arity > 0 && n != arity) || n < -arity {
            wrong_args(ctx.out, spec.name);
            return None;
        }
        (spec.handler)(ctx, argv);
        Some(spec)
    }
}

/// What one executed command left behind for the event loop / AOF.
pub struct Outcome {
    /// `None` if the command did not run (unknown, wrong arity).
    pub spec: Option<&'static CommandSpec>,
    pub dirty: u64,
    pub rewrite: Option<Vec<Vec<Bytes>>>,
}

impl Outcome {
    /// A command that was refused before running.
    pub fn none() -> Self {
        Outcome {
            spec: None,
            dirty: 0,
            rewrite: None,
        }
    }

    /// True if the command changed data and must be appended to the AOF.
    pub fn is_logged_write(&self) -> bool {
        self.dirty > 0 && self.spec.is_some_and(|s| s.flags.contains(CmdFlags::WRITE))
    }
}

/// Run one command against `dbs` for `client` and apply its effects to the other databases.
/// Used by the event loop and by the AOF loader (a client without a socket).
/// `Effect::RewriteAof` is returned to the caller; the others are applied here.
pub fn run_command(
    table: &CommandTable,
    dbs: &mut [Db],
    client: &mut ClientState,
    out: &mut BytesMut,
    argv: &[Bytes],
) -> (Outcome, Vec<Effect>) {
    let (before, rest) = dbs.split_at_mut(client.db);
    let (db, after) = rest.split_first_mut().expect("db index in range");
    let mut ctx = Ctx {
        db,
        before,
        after,
        out,
        client,
        dirty: 0,
        effects: Vec::new(),
        rewrite: None,
    };
    let spec = table.execute(&mut ctx, argv);
    let (dirty, rewrite, effects) = (ctx.dirty, ctx.rewrite.take(), ctx.effects);
    let mut left = Vec::new();
    for e in effects {
        match e {
            Effect::FlushAll { lazy } => dbs.iter_mut().for_each(|d| {
                d.flush(lazy);
            }),
            e => left.push(e),
        }
    }
    (
        Outcome {
            spec,
            dirty,
            rewrite,
        },
        left,
    )
}

pub fn wrong_args(out: &mut BytesMut, name: &str) {
    out.error(&format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ));
}

fn clip(b: &[u8], max: usize) -> String {
    String::from_utf8_lossy(&b[..b.len().min(max)]).replace(['\r', '\n'], " ")
}

fn unknown_command(out: &mut BytesMut, argv: &[Bytes]) {
    let mut args = String::new();
    for a in &argv[1..] {
        if args.len() >= 128 {
            break;
        }
        args.push_str(&format!("'{}' ", clip(a, 128 - args.len())));
    }
    out.error(&format!(
        "ERR unknown command '{}', with args beginning with: {}",
        clip(&argv[0], 128),
        args
    ));
}

/// Strict integer parse like Redis `string2ll`: no spaces, no `+`, no leading zeros.
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    match digits {
        [] => return None,
        [b'0'] => {
            if b.len() != 1 {
                return None; // "-0"
            }
        }
        [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit) => {}
        _ => return None,
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Normalise an inclusive `start..=end` range with negative indices counting from the end
/// (LRANGE/LTRIM semantics). Returns a half-open range, `None` if it is empty.
pub fn normalize_range(start: i64, end: i64, len: usize) -> Option<std::ops::Range<usize>> {
    let len = len as i64;
    let s = if start < 0 {
        start.saturating_add(len)
    } else {
        start
    }
    .max(0);
    let e = if end < 0 {
        end.saturating_add(len)
    } else {
        end
    }
    .min(len - 1);
    if s > e || s >= len {
        return None;
    }
    Some(s as usize..e as usize + 1)
}

/// Normalise a single index (negative = from the end); `None` if out of bounds.
pub fn normalize_index(idx: i64, len: usize) -> Option<usize> {
    let i = if idx < 0 {
        idx.checked_add(len as i64)?
    } else {
        idx
    };
    (0..len as i64).contains(&i).then_some(i as usize)
}

/// Run a handler against a fresh context (unit-test helper): returns the raw reply.
#[cfg(test)]
pub fn run(db: &mut Db, client: &mut ClientState, args: &[&str]) -> String {
    thread_local! { static TABLE: CommandTable = CommandTable::new(); }
    let argv: Vec<Bytes> = args
        .iter()
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect();
    let mut out = BytesMut::new();
    let mut ctx = Ctx {
        db,
        before: &mut [],
        after: &mut [],
        out: &mut out,
        client,
        dirty: 0,
        effects: Vec::new(),
        rewrite: None,
    };
    TABLE.with(|t| t.execute(&mut ctx, &argv));
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Value;

    #[test]
    fn parse_i64_strict() {
        assert_eq!(parse_i64(b"0"), Some(0));
        assert_eq!(parse_i64(b"-1"), Some(-1));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_i64(b"9223372036854775808"), None);
        for bad in ["", "-", "+1", "01", "-0", " 1", "1 ", "1.0", "0x1", "--1"] {
            assert_eq!(parse_i64(bad.as_bytes()), None, "{bad:?}");
        }
    }

    #[test]
    fn dispatch_case_insensitive_and_arity() {
        let (mut db, mut c) = (Db::new(), ClientState::default());
        assert_eq!(run(&mut db, &mut c, &["sEt", "a", "1"]), "+OK\r\n");
        assert_eq!(run(&mut db, &mut c, &["GeT", "a"]), "$1\r\n1\r\n");
        assert_eq!(
            run(&mut db, &mut c, &["get"]),
            "-ERR wrong number of arguments for 'get' command\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["set", "a"]),
            "-ERR wrong number of arguments for 'set' command\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["nope", "a", "b"]),
            "-ERR unknown command 'nope', with args beginning with: 'a' 'b' \r\n"
        );
    }

    #[test]
    fn wrongtype_paths() {
        let (mut db, mut c) = (Db::new(), ClientState::default());
        db.set(b"l", Value::List(Default::default()));
        let wt = format!("-{ERR_WRONGTYPE}\r\n");
        for args in [
            &["get", "l"][..],
            &["set", "l", "x", "get"],
            &["getset", "l", "x"],
            &["getdel", "l"],
            &["append", "l", "x"],
            &["strlen", "l"],
            &["getrange", "l", "0", "1"],
            &["setrange", "l", "0", "x"],
            &["incr", "l"],
            &["incrbyfloat", "l", "1"],
        ] {
            assert_eq!(run(&mut db, &mut c, args), wt, "{args:?}");
        }
        // SET GET failing on type must not overwrite.
        assert_eq!(run(&mut db, &mut c, &["type", "l"]), "+list\r\n");
        // MGET returns nil, SET without GET overwrites.
        assert_eq!(run(&mut db, &mut c, &["mget", "l"]), "*1\r\n$-1\r\n");
        assert_eq!(run(&mut db, &mut c, &["set", "l", "x"]), "+OK\r\n");
        assert_eq!(run(&mut db, &mut c, &["type", "l"]), "+string\r\n");
    }
}

#[cfg(test)]
mod index_tests {
    use super::*;

    #[test]
    fn range_and_index_normalisation() {
        assert_eq!(normalize_range(0, -1, 5), Some(0..5));
        assert_eq!(normalize_range(-3, -2, 5), Some(2..4));
        assert_eq!(normalize_range(-100, 100, 5), Some(0..5));
        assert_eq!(normalize_range(3, 1, 5), None);
        assert_eq!(normalize_range(5, 9, 5), None);
        assert_eq!(normalize_range(0, -1, 0), None);
        assert_eq!(normalize_range(i64::MIN, i64::MAX, 3), Some(0..3));
        assert_eq!(normalize_index(-1, 3), Some(2));
        assert_eq!(normalize_index(3, 3), None);
        assert_eq!(normalize_index(-4, 3), None);
        assert_eq!(normalize_index(i64::MIN, 3), None);
    }
}

#[cfg(test)]
mod aof_rewrite_tests {
    use super::*;

    /// Run a command at time `now`; returns the commands the AOF would record.
    fn logged(db: &mut Db, args: &[&str]) -> Vec<String> {
        thread_local! { static TABLE: CommandTable = CommandTable::new(); }
        let argv: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        let mut client = ClientState::default();
        let mut out = BytesMut::new();
        let (o, _) =
            TABLE.with(|t| run_command(t, std::slice::from_mut(db), &mut client, &mut out, &argv));
        if !o.is_logged_write() {
            return vec![];
        }
        let strs = |c: &[Bytes]| {
            c.iter()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .collect::<Vec<_>>()
                .join(" ")
        };
        match o.rewrite {
            Some(v) => v.iter().map(|c| strs(c)).collect(),
            None => vec![strs(&argv)],
        }
    }

    fn db_at(now: u64) -> Db {
        let mut db = Db::new();
        db.set_now(now);
        db
    }

    #[test]
    fn relative_ttls_become_absolute() {
        let mut db = db_at(1_000);
        assert_eq!(
            logged(&mut db, &["set", "k", "v", "ex", "100"]),
            ["SET k v PXAT 101000"]
        );
        assert_eq!(
            logged(&mut db, &["set", "k", "v", "px", "5"]),
            ["SET k v PXAT 1005"]
        );
        assert_eq!(
            logged(&mut db, &["set", "k", "v", "keepttl"]),
            ["SET k v KEEPTTL"]
        );
        assert_eq!(
            logged(&mut db, &["set", "k", "w", "nx"]),
            Vec::<String>::new()
        );
        assert_eq!(
            logged(&mut db, &["set", "k", "w", "xx", "get"]),
            ["SET k w"]
        );
        assert_eq!(
            logged(&mut db, &["setex", "k", "10", "v"]),
            ["SET k v PXAT 11000"]
        );
        assert_eq!(
            logged(&mut db, &["psetex", "k", "10", "v"]),
            ["SET k v PXAT 1010"]
        );
        assert_eq!(
            logged(&mut db, &["expire", "k", "100"]),
            ["PEXPIREAT k 101000"]
        );
        assert_eq!(
            logged(&mut db, &["pexpire", "k", "7"]),
            ["PEXPIREAT k 1007"]
        );
        assert_eq!(
            logged(&mut db, &["expireat", "k", "5000"]),
            ["PEXPIREAT k 5000000"]
        );
        assert_eq!(
            logged(&mut db, &["getex", "k", "ex", "2"]),
            ["PEXPIREAT k 3000"]
        );
        assert_eq!(logged(&mut db, &["getex", "k", "persist"]), ["PERSIST k"]);
        assert_eq!(
            logged(&mut db, &["getex", "k", "persist"]),
            Vec::<String>::new()
        );
        // A TTL in the past deletes the key: log DEL.
        assert_eq!(logged(&mut db, &["expireat", "k", "1"]), ["DEL k"]);
        assert_eq!(logged(&mut db, &["set", "k", "v", "pxat", "5"]), ["DEL k"]);
    }

    #[test]
    fn random_and_float_commands_are_made_deterministic() {
        let mut db = db_at(0);
        logged(&mut db, &["sadd", "s", "a", "b", "c"]);
        let one = logged(&mut db, &["spop", "s"]);
        assert!(
            one[0].starts_with("SREM s ") && one[0].len() == 8,
            "{one:?}"
        );
        let two = logged(&mut db, &["spop", "s", "5"]);
        assert!(
            two[0].starts_with("SREM s ") && two[0].split(' ').count() == 4,
            "{two:?}"
        );
        assert_eq!(logged(&mut db, &["spop", "s"]), Vec::<String>::new());
        assert_eq!(
            logged(&mut db, &["incrbyfloat", "f", "0.1"]),
            ["SET f 0.1 KEEPTTL"]
        );
        assert_eq!(
            logged(&mut db, &["incrbyfloat", "f", "0.2"]),
            ["SET f 0.3 KEEPTTL"]
        );
        assert_eq!(
            logged(&mut db, &["hincrbyfloat", "h", "x", "1.5"]),
            ["HSET h x 1.5"]
        );
    }

    #[test]
    fn deterministic_commands_and_noops() {
        let mut db = db_at(0);
        assert_eq!(logged(&mut db, &["RPUSH", "l", "a", "b"]), ["RPUSH l a b"]);
        assert_eq!(
            logged(&mut db, &["LMOVE", "l", "l2", "left", "right"]),
            ["LMOVE l l2 left right"]
        );
        assert_eq!(logged(&mut db, &["ZADD", "z", "1", "m"]), ["ZADD z 1 m"]);
        assert_eq!(logged(&mut db, &["ZPOPMIN", "z"]), ["ZPOPMIN z"]);
        assert_eq!(
            logged(&mut db, &["srem", "none", "x"]),
            Vec::<String>::new()
        );
        assert_eq!(logged(&mut db, &["get", "l"]), Vec::<String>::new());
        assert_eq!(logged(&mut db, &["del", "none"]), Vec::<String>::new());
        assert_eq!(logged(&mut db, &["FLUSHALL"]), ["FLUSHALL"]); // even when empty
    }
}
