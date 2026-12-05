//! Command table, dispatch and the per-command context.

mod aofcmd;
mod collscan;
pub mod debug;
mod expire;
mod hash;
pub mod keys;
mod list;
pub mod pubsub;
mod replcmd;
pub mod server;
mod set;
mod string;
mod tx;
mod zset;

use crate::db::{BlockKind, Db};
use crate::evict::ERR_OOM;
use bitflags::bitflags;
use bytes::{Bytes, BytesMut};
pub use pubsub::PubSub;
use resp::RespWrite;
use std::collections::{HashMap, HashSet};

pub const ERR_WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";
pub const ERR_NOT_FLOAT: &str = "ERR value is not a valid float";
pub const ERR_SYNTAX: &str = "ERR syntax error";
pub const ERR_NO_KEY: &str = "ERR no such key";

pub const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    pub struct CmdFlags: u16 {
        const WRITE    = 1 << 0;
        const READONLY = 1 << 1;
        const DENYOOM  = 1 << 2;
        const ADMIN    = 1 << 3;
        const BLOCKING = 1 << 4;
        /// Runs immediately inside MULTI instead of being queued (EXEC, DISCARD, ...).
        const NO_QUEUE = 1 << 5;
        /// Allowed while the client is in subscribe mode.
        const PUBSUB   = 1 << 6;
    }
}

/// A transaction being queued (between MULTI and EXEC).
#[derive(Default)]
pub struct MultiState {
    pub queued: Vec<(&'static CommandSpec, Vec<Bytes>)>,
    /// A command was refused while queueing: EXEC must abort.
    pub dirty: bool,
    /// Union of the queued commands' flags (EXEC is DENYOOM if any of them is).
    pub flags: CmdFlags,
}

/// A client waiting in a blocking command. On wake-up the event loop re-runs `argv`.
pub struct Blocked {
    pub db: usize,
    pub keys: Vec<Bytes>,
    /// Absolute unix ms; `None` waits forever.
    pub deadline_ms: Option<u64>,
    pub kind: BlockKind,
    pub argv: Vec<Bytes>,
    /// Timeout reply: null bulk (BLMOVE) instead of null array.
    pub null_bulk: bool,
}

/// Per-connection state visible to commands.
#[derive(Default)]
pub struct ClientState {
    /// Connection id (slab index); unique among the connected clients.
    pub id: usize,
    pub db: usize,
    pub name: Option<Bytes>,
    /// Close the connection after flushing replies (QUIT).
    pub close: bool,
    pub multi: Option<MultiState>,
    /// Watched keys as (database, key).
    pub watched: Vec<(usize, Bytes)>,
    /// Blocking commands answer immediately instead of blocking (inside EXEC, AOF loading).
    pub deny_blocking: bool,
    pub blocked: Option<Blocked>,
    pub subscriptions: HashSet<Bytes>,
    pub patterns: Vec<Bytes>,
    /// Stage 11A: the commands run as part of this transaction, which already holds intents on
    /// their keys (they skip the intent check; what they log goes to its AOF group).
    pub tx: Option<u64>,
    /// Stage 11C: the replica's pseudo-client applying its master's stream (writes allowed on a
    /// replica).
    pub master: bool,
    /// Stage 11: the connection speaks RESP3 (`HELLO 3`). Handlers always write RESP2; the
    /// connection converts the reply (`net/resp3.rs`).
    pub resp3: bool,
}

impl ClientState {
    /// Subscribed to at least one channel or pattern (RESP2 subscribe mode).
    pub fn in_pubsub(&self) -> bool {
        !self.subscriptions.is_empty() || !self.patterns.is_empty()
    }

    pub fn sub_count(&self) -> usize {
        self.subscriptions.len() + self.patterns.len()
    }
}

/// Side effects a handler asks the event loop to apply after it returns.
#[derive(Debug)]
pub enum Effect {
    /// Empty every database (FLUSHALL); `lazy`: hand the tables to the background thread.
    FlushAll { lazy: bool },
    /// BGSAVE / BGREWRITEAOF with one shard (prepared by the handler): start the snapshot.
    StartSnapshot(crate::persist::job::Target),
    /// Append `data` to another client's output (PUBLISH).
    Send { client: usize, data: Bytes },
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
    /// Channel and pattern subscriptions of the clients of this shard's thread.
    pub pubsub: &'a mut PubSub,
    /// Clients waiting in a blocking command on this shard (INFO inside EXEC).
    pub blocked_clients: usize,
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

    /// Any database by index, including the selected one.
    pub fn db_at(&mut self, idx: usize) -> Option<&mut Db> {
        if idx == self.client.db {
            Some(&mut *self.db)
        } else {
            self.other_db(idx)
        }
    }

    /// Block the client on `keys` (the event loop re-runs `argv` when one of them gets data).
    /// Inside EXEC / while loading the caller replies null instead (`deny_blocking`).
    pub fn block(
        &mut self,
        keys: &[Bytes],
        deadline_ms: Option<u64>,
        kind: BlockKind,
        argv: &[Bytes],
        null_bulk: bool,
    ) {
        let mut uniq: Vec<Bytes> = Vec::with_capacity(keys.len());
        for k in keys {
            if !uniq.contains(k) {
                self.db.block_on(k, self.client.id);
                uniq.push(k.clone());
            }
        }
        self.client.blocked = Some(Blocked {
            db: self.client.db,
            keys: uniq,
            deadline_ms,
            kind,
            argv: argv.to_vec(),
            null_bulk,
        });
    }
}

/// Parse a blocking timeout in seconds (Redis `getTimeoutFromObjectOrReply`): `Ok(None)` waits
/// forever, `Ok(Some(t))` is an absolute unix ms deadline. The error is the reply text.
pub fn parse_timeout(arg: &[u8], now_ms: u64) -> Result<Option<u64>, &'static str> {
    let secs: f64 = std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|v: &f64| !v.is_nan())
        .ok_or("ERR timeout is not a float or out of range")?;
    let ms = (secs * 1000.0).ceil();
    if ms > i64::MAX as f64 {
        return Err("ERR timeout is out of range");
    }
    if ms < 0.0 {
        return Err("ERR timeout is negative");
    }
    let ms = ms as u64;
    if ms == 0 {
        return Ok(None);
    }
    if ms > i64::MAX as u64 - now_ms {
        return Err("ERR timeout is out of range");
    }
    Ok(Some(now_ms + ms))
}

pub type Handler = fn(&mut Ctx, &[Bytes]);

pub struct CommandSpec {
    pub name: &'static str,
    /// 2 = exactly 2 including the command name; -3 = at least 3.
    pub arity: i16,
    pub flags: CmdFlags,
    /// Static key positions (Redis `firstkey`/`lastkey`/`step`); `last_key` < 0 counts from
    /// the end. 0 = no static keys (see `key_indices` for numkeys-style commands).
    pub first_key: i8,
    pub last_key: i8,
    pub key_step: i8,
    pub handler: Handler,
}

impl CommandSpec {
    /// Positions of the keys in `argv` (shard routing). Static ranges come from the table;
    /// numkeys-style commands (`LMPOP`, `ZUNIONSTORE`, ...) and `MEMORY USAGE` are parsed here.
    /// An unparsable numkeys yields no keys: the handler then replies with the error.
    pub fn key_indices(&self, argv: &[Bytes]) -> Vec<usize> {
        let n = argv.len();
        if self.first_key > 0 {
            let first = self.first_key as usize;
            let last = if self.last_key < 0 {
                n as isize + self.last_key as isize
            } else {
                self.last_key as isize
            };
            if last < first as isize {
                return Vec::new();
            }
            let last = (last as usize).min(n.saturating_sub(1));
            return (first..=last)
                .step_by(self.key_step.max(1) as usize)
                .collect();
        }
        // (index of numkeys, extra key positions before it)
        let (numkeys_at, fixed): (usize, &[usize]) = match self.name {
            "lmpop" | "zmpop" | "sintercard" | "zunion" | "zinter" | "zdiff" | "zintercard" => {
                (1, &[])
            }
            "blmpop" | "bzmpop" => (2, &[]),
            "zunionstore" | "zinterstore" | "zdiffstore" => (2, &[1]),
            "object" | "debug" => return debug::key_indices(self.name, argv),
            "memory" => {
                return if n >= 3 && argv[1].eq_ignore_ascii_case(b"USAGE") {
                    vec![2]
                } else {
                    Vec::new()
                };
            }
            _ => return Vec::new(),
        };
        let Some(k) = argv.get(numkeys_at).and_then(|a| parse_i64(a)) else {
            return Vec::new();
        };
        if k < 1 || k as usize > n.saturating_sub(numkeys_at + 1) {
            return Vec::new();
        }
        let mut v = fixed.to_vec();
        v.extend(numkeys_at + 1..numkeys_at + 1 + k as usize);
        v
    }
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
const B: CmdFlags = CmdFlags::WRITE.union(CmdFlags::BLOCKING);
const BM: CmdFlags = B.union(CmdFlags::DENYOOM);
/// Transaction control: never queued.
const TX: CmdFlags = CmdFlags::NO_QUEUE;
/// Subscription commands (allowed in subscribe mode).
const PS: CmdFlags = CmdFlags::PUBSUB;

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
    // blocking list commands (the timeout is the last argument)
    spec("blpop", -3, B, (1, -2, 1), list::blpop),
    spec("brpop", -3, B, (1, -2, 1), list::brpop),
    spec("blmove", 6, BM, (1, 2, 1), list::blmove),
    spec("brpoplpush", 4, BM, (1, 2, 1), list::brpoplpush),
    spec("blmpop", -5, B, NOKEY, list::blmpop),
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
    spec("bzpopmin", -3, B, (1, -2, 1), zset::bzpopmin),
    spec("bzpopmax", -3, B, (1, -2, 1), zset::bzpopmax),
    spec("bzmpop", -5, B, NOKEY, zset::bzmpop),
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
    spec("ping", -1, R.union(PS), NOKEY, server::ping),
    spec("echo", 2, R, NOKEY, server::echo),
    spec("time", 1, R, NOKEY, server::time),
    spec("command", -1, R, NOKEY, server::command),
    spec("config", -2, A, NOKEY, server::config),
    spec("info", -1, R, NOKEY, server::info),
    spec("client", -2, A, NOKEY, server::client),
    spec("quit", -1, TX.union(PS), NOKEY, server::quit),
    spec("function", -2, A, NOKEY, server::function),
    spec("hello", -1, CmdFlags::empty(), NOKEY, server::hello),
    spec("bgrewriteaof", 1, A, NOKEY, aofcmd::bgrewriteaof),
    spec("bgsave", -1, A, NOKEY, aofcmd::bgsave),
    spec("lastsave", 1, R, NOKEY, aofcmd::lastsave),
    spec("memory", -2, R, NOKEY, server::memory),
    spec("object", -2, R, NOKEY, debug::object),
    spec("debug", -2, A, NOKEY, debug::debug),
    // replication (stage 11C; served by the router, see `repl`)
    spec("replicaof", 3, A, NOKEY, replcmd::not_here),
    spec("slaveof", 3, A, NOKEY, replcmd::not_here),
    spec("role", 1, A, NOKEY, replcmd::not_here),
    spec("wait", 3, A, NOKEY, replcmd::not_here),
    spec("psync", -3, A, NOKEY, replcmd::not_here),
    spec("replconf", -1, A, NOKEY, replcmd::not_here),
    spec("replflush", -4, W, NOKEY, replcmd::replflush),
    // transactions
    spec("multi", 1, TX, NOKEY, tx::multi),
    spec("exec", 1, TX, NOKEY, tx::exec_outside_dispatch),
    spec("discard", 1, TX, NOKEY, tx::discard),
    spec("watch", -2, TX, ALL, tx::watch),
    spec("unwatch", 1, CmdFlags::empty(), NOKEY, tx::unwatch),
    spec("reset", 1, TX.union(PS), NOKEY, tx::reset),
    // pub/sub
    spec("subscribe", -2, PS, NOKEY, pubsub::subscribe),
    spec("unsubscribe", -1, PS, NOKEY, pubsub::unsubscribe),
    spec("psubscribe", -2, PS, NOKEY, pubsub::psubscribe),
    spec("punsubscribe", -1, PS, NOKEY, pubsub::punsubscribe),
    spec("publish", 3, CmdFlags::empty(), NOKEY, pubsub::publish),
    spec("pubsub", -2, CmdFlags::empty(), NOKEY, pubsub::pubsub),
];

pub struct CommandTable {
    map: HashMap<String, &'static CommandSpec>,
}

/// The process-wide command table (immutable, shared by every shard thread).
pub fn table() -> &'static CommandTable {
    static T: std::sync::OnceLock<CommandTable> = std::sync::OnceLock::new();
    T.get_or_init(CommandTable::new)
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

    /// Look up and check arity; replies with the error and returns `None` if that fails.
    pub fn resolve(&self, out: &mut BytesMut, argv: &[Bytes]) -> Option<&'static CommandSpec> {
        let name = argv.first()?;
        let Some(spec) = self.lookup(name) else {
            unknown_command(out, argv);
            return None;
        };
        let n = argv.len() as i32;
        let arity = spec.arity as i32;
        if (arity > 0 && n != arity) || n < -arity {
            wrong_args(out, spec.name);
            return None;
        }
        Some(spec)
    }

    /// Look up, check arity and run the handler (no MULTI/pubsub handling; unit tests).
    #[cfg(test)]
    pub fn execute(&self, ctx: &mut Ctx, argv: &[Bytes]) -> Option<&'static CommandSpec> {
        let spec = self.resolve(ctx.out, argv)?;
        (spec.handler)(ctx, argv);
        Some(spec)
    }
}

/// What one client command left behind for the event loop / AOF.
#[derive(Default)]
pub struct Outcome {
    /// Commands to append to the AOF, with the database each one ran in: the command itself or
    /// its deterministic rewrite, `DEL` for keys the server deleted meanwhile (expiry,
    /// eviction), and `MULTI` ... `EXEC` around a transaction that wrote more than once.
    pub log: Vec<(usize, Vec<Bytes>)>,
}

/// Executes commands for one client and collects what they leave behind.
struct Runner<'a> {
    table: &'a CommandTable,
    dbs: &'a mut [Db],
    pubsub: &'a mut PubSub,
    blocked_clients: usize,
    log: Vec<(usize, Vec<Bytes>)>,
    effects: Vec<Effect>,
}

impl Runner<'_> {
    /// Run one resolved command now.
    fn one(
        &mut self,
        client: &mut ClientState,
        out: &mut BytesMut,
        spec: &CommandSpec,
        argv: &[Bytes],
    ) {
        let dbi = client.db;
        // Stage 11C, on a replica: writes come only from the master's stream and see expired
        // keys as live (the master decides when they go); reads hide them.
        let replica = self.dbs[0].is_replica();
        if replica {
            let ignore = spec.flags.contains(CmdFlags::WRITE);
            self.dbs
                .iter_mut()
                .for_each(|d| d.set_expiry_ignored(ignore));
        }
        let (before, rest) = self.dbs.split_at_mut(dbi);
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
            pubsub: self.pubsub,
            blocked_clients: self.blocked_clients,
        };
        (spec.handler)(&mut ctx, argv);
        let (dirty, rewrite, effects) = (ctx.dirty, ctx.rewrite.take(), ctx.effects);
        if replica {
            self.dbs
                .iter_mut()
                .for_each(|d| d.set_expiry_ignored(false));
        }
        for e in effects {
            match e {
                Effect::FlushAll { lazy } => self.dbs.iter_mut().for_each(|d| {
                    d.flush(lazy);
                }),
                e => self.effects.push(e),
            }
        }
        // Keys deleted by expiry/eviction before or during the command come first.
        for (i, d) in self.dbs.iter_mut().enumerate() {
            d.end_command(dirty > 0);
            for k in d.del_log.drain(..) {
                self.log.push((i, vec![Bytes::from_static(b"DEL"), k]));
            }
        }
        if dirty > 0 && spec.flags.contains(CmdFlags::WRITE) {
            match rewrite {
                Some(cmds) => self.log.extend(cmds.into_iter().map(|c| (dbi, c))),
                None => self.log.push((dbi, argv.to_vec())),
            }
        }
    }

    /// EXEC: run the queued commands back to back (nothing else runs in between: the loop is
    /// single-threaded). Errors of single commands do not roll back the others.
    fn exec(&mut self, client: &mut ClientState, out: &mut BytesMut, oom: bool) {
        let Some(m) = client.multi.take() else {
            return out.error("ERR EXEC without MULTI");
        };
        if m.dirty {
            unwatch_all(self.dbs, client);
            return out.error("EXECABORT Transaction discarded because of previous errors.");
        }
        if oom && m.flags.contains(CmdFlags::DENYOOM) {
            unwatch_all(self.dbs, client);
            return out.error(&format!(
                "EXECABORT Transaction discarded because of: {ERR_OOM}"
            ));
        }
        let failed = client
            .watched
            .iter()
            .any(|(i, k)| self.dbs[*i].watch_failed(k, client.id));
        unwatch_all(self.dbs, client);
        if failed {
            return out.null_array();
        }
        out.array_len(m.queued.len());
        let mark = self.log.len();
        let deny = std::mem::replace(&mut client.deny_blocking, true);
        for (spec, argv) in &m.queued {
            self.one(client, out, spec, argv);
        }
        client.deny_blocking = deny;
        // Wrap in MULTI/EXEC so that loading applies all of it or nothing.
        if self.log.len() - mark > 1 {
            let first = self.log[mark].0;
            let last = self.log.last().expect("non-empty").0;
            self.log
                .insert(mark, (first, vec![Bytes::from_static(b"MULTI")]));
            self.log.push((last, vec![Bytes::from_static(b"EXEC")]));
        }
    }
}

/// Drop every WATCH of the client.
pub fn unwatch_all(dbs: &mut [Db], client: &mut ClientState) {
    for (i, k) in std::mem::take(&mut client.watched) {
        dbs[i].unwatch(&k, client.id);
    }
}

/// Run one client command: MULTI queueing, subscribe-mode and OOM checks, EXEC, then the
/// handler. Used by the event loop and by the AOF loader (a client without a socket).
/// `oom`: memory is over `maxmemory` and eviction could not free enough.
/// `Effect::FlushAll` is applied here; the other effects are returned to the caller.
pub fn run_command(
    dbs: &mut [Db],
    pubsub: &mut PubSub,
    client: &mut ClientState,
    out: &mut BytesMut,
    argv: &[Bytes],
    oom: bool,
    blocked_clients: usize,
) -> (Outcome, Vec<Effect>) {
    let mut r = Runner {
        table: table(),
        dbs,
        pubsub,
        blocked_clients,
        log: Vec::new(),
        effects: Vec::new(),
    };
    r.dispatch(client, out, argv, oom);
    (Outcome { log: r.log }, r.effects)
}

/// Whether `run_command` would refuse `argv` with OOM when memory is over the limit (queueing
/// inside MULTI, a DENYOOM command, or EXEC of a transaction containing one). Lets a shard ask
/// the router to evict on other shards first, before anything has run.
pub fn refused_on_oom(table: &CommandTable, client: &ClientState, argv: &[Bytes]) -> bool {
    let Some(spec) = argv.first().and_then(|n| table.lookup(n)) else {
        return false;
    };
    match &client.multi {
        Some(m) if spec.name == "exec" => m.flags.contains(CmdFlags::DENYOOM),
        Some(_) => !spec.flags.contains(CmdFlags::NO_QUEUE),
        None => spec.flags.contains(CmdFlags::DENYOOM),
    }
}

impl Runner<'_> {
    fn dispatch(
        &mut self,
        client: &mut ClientState,
        out: &mut BytesMut,
        argv: &[Bytes],
        oom: bool,
    ) {
        // A refused command inside MULTI makes EXEC abort.
        let flag = |client: &mut ClientState| {
            if let Some(m) = &mut client.multi {
                m.dirty = true;
            }
        };
        let Some(spec) = self.table.resolve(out, argv) else {
            return flag(client);
        };
        let queueing = client.multi.is_some() && !spec.flags.contains(CmdFlags::NO_QUEUE);
        // Like Redis: while queueing, every command is refused on OOM (the queue itself grows).
        if oom && (queueing || spec.flags.contains(CmdFlags::DENYOOM)) {
            out.error(ERR_OOM);
            return flag(client);
        }
        // RESP3 clients may run any command while subscribed (stage 11).
        if client.in_pubsub() && !client.resp3 && !spec.flags.contains(CmdFlags::PUBSUB) {
            out.error(&format!(
                "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                spec.name
            ));
            return flag(client);
        }
        if queueing {
            let m = client.multi.as_mut().expect("checked");
            m.queued.push((spec, argv.to_vec()));
            m.flags |= spec.flags;
            return out.simple("QUEUED");
        }
        if spec.name == "exec" {
            return self.exec(client, out, oom);
        }
        self.one(client, out, spec, argv);
    }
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
    let mut pubsub = PubSub::default();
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
        pubsub: &mut pubsub,
        blocked_clients: 0,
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
        let argv: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        let mut client = ClientState::default();
        run_logged(std::slice::from_mut(db), &mut client, &argv)
    }

    /// Run `argv` as `client`; the AOF records as "db: command" strings.
    fn run_logged(dbs: &mut [Db], client: &mut ClientState, argv: &[Bytes]) -> Vec<String> {
        let mut out = BytesMut::new();
        let mut ps = PubSub::default();
        let (o, _) = run_command(dbs, &mut ps, client, &mut out, argv, false, 0);
        o.log
            .iter()
            .map(|(_, c)| {
                c.iter()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect()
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

#[cfg(test)]
mod timeout_tests {
    use super::parse_timeout;

    #[test]
    fn blocking_timeouts() {
        assert_eq!(parse_timeout(b"0", 1000), Ok(None));
        assert_eq!(parse_timeout(b"1", 1000), Ok(Some(2000)));
        assert_eq!(parse_timeout(b"0.001", 1000), Ok(Some(1001)));
        assert_eq!(parse_timeout(b"0.0001", 1000), Ok(Some(1001))); // rounded up
        assert_eq!(parse_timeout(b"-1", 0), Err("ERR timeout is negative"));
        for bad in [&b"abc"[..], b"", b"nan", b"1s"] {
            assert_eq!(
                parse_timeout(bad, 0),
                Err("ERR timeout is not a float or out of range")
            );
        }
        assert_eq!(parse_timeout(b"inf", 0), Err("ERR timeout is out of range"));
        assert_eq!(
            parse_timeout(b"1e300", 0),
            Err("ERR timeout is out of range")
        );
    }
}
