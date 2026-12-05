# Compatibility with the Redis Tcl test suite

## Status

Run against the real Redis 7.2.4 Tcl harness (release build, port 6380):

`unit/type/string`, `unit/type/incr`, `unit/keyspace`, `unit/expire`, `unit/type/list`, `unit/type/hash` pass, apart from the tests skipped
below (via `--skipfile`; each is skipped because it needs a feature that does not exist
yet, not because of a failing assertion). `crates/server/tests/commands.rs` and the unit tests
in `crates/server/src` cover the same commands without needing the harness.

```bash
./runtest --host 127.0.0.1 --port 6380 \
  --single unit/type/string --single unit/type/incr --single unit/keyspace --single unit/expire \
  --skipfile /path/to/crates/server/tests/tcl-skips.txt --ignore-encoding --ignore-digest \
  --tags "-needs:debug -needs:repl -needs:save -resp3"
```

Skipped test groups (`tcl-skips.txt` regexes, prefixed with `/`): `SETBIT`/`GETBIT`/`LCS` (not implemented);
`propagate` (replication, no `needs:repl` tag); tests needing lists/sets/hashes/zsets/streams
(stage 5: `non-string key`, `wrong type`, `wrong key type`, `holding a list`, `COPY basic usage for
list/set/zset/hash/stream`, `EXPIRE - write on expire should work`); `MOVE basic usage` and
`MOVE against key existing` (they assert `DBSIZE` of the shared db, which is polluted by keys left
by the skipped `needs:debug` tests; MOVE itself is covered by `copy_move_substr` and `ttl_commands`).
Ignored by tags: tests needing `DEBUG`.

## Known deviations (expected to fail in the Tcl suite)

| Area | Reason |
| --- | --- |
| `INCRBYFLOAT` precision | Redis uses 80-bit `long double`; rudis uses `f64` rounded to 15 significant digits, so results with more than 15 digits differ. |
| `LCS`, `SETBIT`/`GETBIT`/`BITCOUNT`, `OBJECT`, `DEBUG` | Not implemented. |
| `CLIENT UNBLOCK`, `CLIENT ID`, `SWAPDB`, keyspace notifications, sharded pub/sub (`SSUBSCRIBE`/`SPUBLISH`) | Not implemented (`PUBSUB SHARDCHANNELS`/`SHARDNUMSUB` reply empty). |
| `HELLO` | `HELLO`/`HELLO 2` work; `HELLO 3` replies `NOPROTO` (RESP3 not implemented). |
| `CONFIG SET` | `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `lazyfree-lazy-user-del` take effect; everything else is accepted and ignored. `CONFIG GET` knows those plus a handful of static parameters. |
| `COMMAND` | Returns an empty array; `COMMAND COUNT` returns the table size. |
| `INFO` | Minimal `# Server`, `# Memory`, `# Persistence`, `# Stats` and `# Keyspace` (current db only) sections; the section argument is ignored. |

## Stage 3: Dict, SCAN

`Db` is now backed by `ds::Dict` (incremental rehash, ticked from the event loop every 100 ms with a
1 ms budget). `SCAN cursor [MATCH] [COUNT] [TYPE]`, `KEYS` (built on the scan cursor) and `RANDOMKEY`
(`Dict::random_entry`) use it. The three suites above still pass unchanged. `unit/scan` was run too:
`SCAN basic`, `SCAN COUNT`, `SCAN MATCH` and `SCAN TYPE` pass; the run then aborts at the first test
that uses `SADD` (sets/hashes/zsets arrive in stage 5), so the rest of that file is unverified.
Deviations: `SCAN` returns only up to `COUNT` matching elements per call but may overshoot by the
size of the last visited buckets; there is no `NOVALUES`/`SSCAN`/`HSCAN`/`ZSCAN`.

## Stage 4: TTL

`Entry{value, expire_at}` plus a second `expires` Dict holding only keys with a TTL. Lazy expiry
runs inside `Db::lookup_*` (decide, then delete) and `scan`/`random_key` hide expired keys; `DBSIZE`
counts not-yet-deleted expired keys. The 10 Hz cron runs the active cycle (20-key samples, repeat
while >10% expired, 25 ms budget, clock checked every 16 rounds). Implemented: `EXPIRE`, `PEXPIRE`,
`EXPIREAT`, `PEXPIREAT` (NX/XX/GT/LT), `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`, `SET`
`EX/PX/EXAT/PXAT/KEEPTTL`, `SETEX`, `PSETEX`, `GETEX`, `TIME`; `RENAME`/`COPY`/`MOVE` carry the TTL;
`SET`/`GETSET`/`MSET` drop it, `INCR*` keep it. `unit/expire` passes with the full run
(187 ok / 40 skipped / 10 ignored across the four suites, 0 failures); ignored are the tests needing
`DEBUG` (`set-active-expire`, `loadaof`), `needs:repl` and the external-server-unsupported ones; the
rest only use features from later stages (list command in one test). Time is injected through the
`Clock` trait (`EventLoop::with_clock`; `ManualClock` in unit tests); there is no `DEBUG` command.

## Stage 5: lists and hashes

`Value` is now `Str | List(VecDeque<Bytes>) | Hash(HashMap<Bytes, Bytes>) | Set | ZSet` (Set/ZSet carry
placeholder payloads for later steps). Run: `unit/type/list`, `list-2`, `list-3`, `unit/type/hash`
pass, and string/incr/keyspace/expire still pass (the previously skipped WRONGTYPE/COPY-list tests
now run). Added beyond the plan: `LMPOP`, `LPOS`, `HRANDFIELD`, `HSCAN`, `MEMORY USAGE` (estimate), `HELLO 2`.

Skipped via `tcl-skips.txt`: everything blocking (`BLPOP`/`BRPOP`/`BLMOVE`/`BRPOPLPUSH`/`BLMPOP`, "Linked LMOVEs",
"Unblock fairness", "client unblock", commandstats; stage 8 lifted the blocking-command skips, see below); `RESP3`-only tests (run with `--tags -resp3`);
`DUMP`/`RESTORE` ("... of various encodings"); `COPY` for set/zset/stream and `MGET against non-string
key` (need set/zset/stream commands). `DEBUG`-tagged encoding tests are ignored by tag.

Deviations: `HSCAN` returns the whole hash with cursor 0 in one call (COUNT is validated, then ignored; MATCH and
NOVALUES work); `HGETALL` order is the `HashMap` order; `LREM`/`LINSERT`/`LSET` are O(n) on `VecDeque`;
`unit/scan` still aborts at its first `SADD` (needs sets). `LMPOP` has no static key range in the command table
(movable keys).

### Stage 5: sets

`Value::Set` is `SetRepr::{Int(IntSet), Hash(HashSet<Bytes>)}`: an IntSet while every member is a canonical
i64 and there are at most 512, converted one way to a HashSet otherwise. Implemented: `SADD`, `SREM`,
`SISMEMBER`, `SMISMEMBER`, `SMEMBERS`, `SCARD`, `SPOP [count]`, `SRANDMEMBER [±count]`, `SMOVE`, `SINTER`,
`SINTERCARD`, `SUNION`, `SDIFF`, the three `*STORE` variants and `SSCAN`. `unit/type/set` passes, and
`unit/scan` now runs to the end (previously blocked on `SADD`); string/incr/keyspace/expire/list/hash still pass.
Skipped: `SMOVE only notify dstset ...` (needs keyspace notifications, not implemented); the `DEBUG RELOAD`/long-chain
tests are ignored by tag. Deviations: `SSCAN` returns the whole set at cursor 0 in one call (COUNT validated,
then ignored); multi-key commands clone the source sets; `SMEMBERS`/`SUNION` order is HashSet order
(IntSets come out sorted); there is no `OBJECT ENCODING` (encoding assertions run with `--ignore-encoding`);
the Hash form has no listpack stage.

## Stage 5: sorted sets

`unit/type/zset` passes (`--ignore-encoding`, same tags as above) apart from skips: `BZPOPMIN/BZPOPMAX/BZMPOP`
and their blocking tests (blocking commands arrived in stage 8, which removed the `/BZ(M)?POP` skips from
`tcl-skips.txt`; see below), `RESP3` variants, `ZMPOP propagate` (replication) and `ZSCORE after a DEBUG RELOAD` (`needs:debug`).
Implemented: ZADD (NX XX GT LT CH INCR), ZINCRBY, ZREM, ZCARD, ZSCORE, ZMSCORE, ZRANK/ZREVRANK (WITHSCORE), ZCOUNT,
ZRANGE (BYSCORE, BYLEX, REV, LIMIT, WITHSCORES), ZREVRANGE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX,
ZREVRANGEBYLEX, ZRANGESTORE, ZLEXCOUNT, ZREMRANGEBY{RANK,SCORE,LEX}, ZPOPMIN/ZPOPMAX, ZMPOP, ZUNION/ZINTER/ZDIFF(+STORE),
ZINTERCARD, ZRANDMEMBER, ZSCAN (always the whole set, cursor 0). Deviations: lex ranges are an O(n) scan, not a
skiplist descent; scores print as the shortest round-trip decimal (like Redis 7.2 `fpconv`), exponent form outside
1e-6..1e21 (not checked against Redis for extreme values).

## Stage 7: eviction and lazy free

`used_memory` comes from a counting `#[global_allocator]`: it is the exact number of bytes requested by the
process, so (unlike Redis) it includes client buffers, the AOF buffer and command arguments being executed, and
excludes allocator overhead/fragmentation (RSS is ~20% higher). `maxmemory` accepts Redis units (`100mb`, `1gb`,
`1k`=1000). Policies: `noeviction`, `allkeys-lru`, `allkeys-random`, `volatile-lru`, `volatile-random`,
`volatile-ttl`; the LFU policies are not implemented (`CONFIG SET` rejects them). Eviction runs before every
command and in the cron tick; it is limited to 500 us per call and replies `-OOM command not allowed when used
memory > 'maxmemory'.` to `DENYOOM` commands only when nothing could be freed (no candidates left, or the time ran
out without lowering memory), like Redis `EVICT_FAIL`; a time-limited round that freed something lets the command
run. The LRU clock has 1 s resolution and lives in the entry as a full `u32` (Redis: 24 bits). Evicted keys go to
the AOF as `DEL`; evicted values are freed synchronously.

Lazy free: `UNLINK` always hands the value to the background thread (Redis frees small values inline); `DEL` does it
for collections over 64 elements because `lazyfree-lazy-user-del` defaults to `yes` here (Redis default: `no`);
`FLUSHALL`/`FLUSHDB ASYNC` hand over the whole tables, without an argument they stay synchronous. Overwrites
(`SET` over a big collection) and expiry still free inline. INFO shows `lazyfree_pending_objects`,
`lazyfreed_objects`, `evicted_keys`. `DEL`/`UNLINK` of a key that is expired but not yet deleted now return 0
(previously 1). The Tcl `unit/maxmemory` suite was not run (the harness is not set up in this environment; it
also needs `DEBUG` and client-eviction features that do not exist).

## Stage 8: transactions, blocking commands, pub/sub

**The Tcl suites were not run for this stage** (no `tclsh` in the build environment): `unit/multi`,
`unit/pubsub` and the blocking tests of `unit/type/list` and `unit/type/zset` are unverified. The behaviour is
covered by `crates/server/tests/tx_blocking_pubsub.rs` (MULTI/EXEC/WATCH semantics, OOM on EXEC, the
50-client WATCH race, wake-up order, BLMOVE chains, pipelining behind a blocked command, pub/sub and the slow
subscriber) and by `transaction_is_logged_as_multi_exec_and_a_torn_one_is_dropped` in `tests/aof.rs`.
`tcl-skips.txt` no longer skips `BLPOP`/`BRPOP`/`BLMOVE`/`BRPOPLPUSH`/`BLMPOP`/`BZPOP*`/`BZMPOP` and
"Linked LMOVEs"; it now skips tests for features that do not exist (`SORT`, `SWAPDB`, keyspace notifications,
`CLIENT UNBLOCK`/`CLIENT REPLY`, scripts, replication propagation, RESP3 push, sharded pub/sub). Run with
`--single unit/multi --single unit/pubsub` added to the command above.

Implemented: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `RESET`; `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`,
`BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`; `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`,
`PUBSUB CHANNELS|NUMSUB|NUMPAT`; `PING` in subscribe mode replies `["pong", arg]`; INFO has `blocked_clients`,
`pubsub_channels`, `pubsub_patterns`.

How it works and where it differs from Redis:

- **Change notification.** `Db::touch` is called by every mutating `Db` path (set/insert/overwrite, TTL change,
  remove, lazy and active expiry, eviction, `FLUSHDB`/`FLUSHALL`). Keys opened with `lookup_write`/
  `get_typed_mut` are touched at the end of the command only if it changed data, so a no-op write (`SREM` of a
  missing member) does not fail a `WATCH`. Writes that report a change touch every key they opened for writing,
  which can be slightly broader than Redis' per-command `signalModifiedKey`.
- **WATCH** follows Redis 7: a key that expires after `WATCH` fails `EXEC`; a key already expired at `WATCH`
  time does not fail it when it is deleted; `FLUSH*` fails only watchers of keys that existed.
- **EXEC** with a queued `DENYOOM` command over `maxmemory` replies `EXECABORT ... OOM ...`; while queueing, every
  command is refused with OOM (as Redis). Errors while queueing (unknown command, arity, OOM, subscribe mode)
  make `EXEC` abort. In the AOF, a transaction with two or more logged writes is wrapped in `MULTI`/`EXEC`;
  on load, a file that ends inside `MULTI` is truncated back to the `MULTI`.
- **Blocking.** A blocked client is queued per key (`Db` keeps `key -> VecDeque<client>`) and its remaining
  pipeline waits in the input buffer. After each command (and after `EXEC` as a whole) the loop serves the keys
  touched meanwhile, waking waiters in blocking order while the key holds a value of the right type; a woken
  client re-runs its original command (as Redis 7 does), so a `BRPOPLPUSH` to a wrong-type destination gets
  `WRONGTYPE` and the element stays for the next waiter. There is no `Effect::Wake`: readiness lives in `Db`.
  Timeouts are checked every loop iteration (the poll timeout is shortened to the nearest deadline), not only
  in the 10 Hz cron. Served pops are logged as `LPOP`/`RPOP`/`LMOVE`/`ZPOPMIN`/`ZPOPMAX` (with a count for
  `BLMPOP`/`BZMPOP`). Inside `MULTI` (and while loading the AOF) blocking commands reply null at once.
- **Pub/sub.** `PUBLISH` returns one `Effect::Send` per receiver; the loop appends the message to their output
  buffers. A subscriber whose output buffer exceeds 32 MB is disconnected (Redis' pubsub hard limit; there is
  no soft limit/time window). `PUBSUB CHANNELS` order is hash order.
- Connection ids are slab indices (reused after a disconnect); there is no `CLIENT ID`.

## Stage 9: thread-per-core

`--threads N` (default 1) starts N threads, each with a single-threaded Tokio runtime, its own `Shard`
(`crates/server/src/shard.rs`) and its own listening socket on the shared port (`SO_REUSEPORT`; a plain probe
bind first keeps "port already in use" an error). A key belongs to shard `xxh3(key) % N`. The integration
tests run with `RUDIS_TEST_THREADS=1` (default) and `=4`; `tests/multi_shard.rs` always uses at least 4 shards
(cross-shard transactions, `WATCH`, blocking, pipeline order, 1000 concurrent clients). With `--threads 1`
every command runs on the one shard exactly as in stage 8. With N > 1:

- **Routing** (`net/router.rs`): a command whose keys all belong to one shard runs there as a whole, with the
  client state moved along (no channel when it is the connection's own thread). Replies keep their order: the
  connection awaits each command (or each pipeline group, below) before the next one.
- **Split commands**: `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` with keys on several shards are split per
  shard, sent in parallel and merged in argument order. Since stage 11A they are atomic (see below).
- **Global barrier** (`Router::barrier` in `net/server.rs`): since stage 11A only for `FLUSHDB`, `FLUSHALL`, `SAVE`, the
  `BGSAVE` / `BGREWRITEAOF` cut and `EXEC` of a transaction queueing a server-wide command (it first takes a
  global transaction, see stage 11A). The connection's thread takes a process-wide async
  lock (so only one barrier exists at a time and two never wait for each other), sends every other shard a
  "park" job and waits until all of them run it. A parked shard thread then only executes jobs sent on its
  private park channel (blocking its thread, so neither its connections' fast path nor its queue runs). The
  holder's own shard is protected by not yielding: the section runs through `run_now`, which polls the future
  once and panics if it would wait (every hop under the barrier is a synchronous round trip to a parked
  thread). On release each shard writes its AOF buffer before the reply goes out. What a shard logs during one
  barrier is one group in its AOF (`MULTI` ... `EXEC` if more than one command), so a torn write is dropped on
  load per shard; there is no cross-file atomicity (a crash can keep one shard's part of a transaction and
  lose another's).
- **Other multi-key commands across shards** (`RENAME`, `COPY` (also with `DB`), `SMOVE`, `LMOVE`, `RPOPLPUSH`,
  `SINTERSTORE`, `ZUNIONSTORE`, `SUNION`, `MSETNX`, `LMPOP`, ...) run atomically: the keys are copied from their
  shards, the command runs on a scratch keyspace, and changed keys are written back (logged as `DEL` + rewrite
  form). Stage 9 did this under the barrier (a pause of every shard); since stage 11A it is a transaction with
  intents on its keys only.
- **`MULTI`/`EXEC`**: a transaction whose queued and watched keys all belong to one shard runs there as
  before (no barrier). One that queues a server-wide command (`DBSIZE`, `FLUSHALL`, `KEYS`, `PUBLISH`, `INFO`,
  `SAVE`, ...) runs under the barrier: `EXEC` takes the barrier, checks the watches, and routes each
  queued command as if sent alone (split, gathered, fanned out), so no other client sees it half done.
  Since stage 11A one that only spans shards (no server-wide command) is a transaction with intents on its
  keys instead (see below; stage 9 used the barrier for it too).
  `SUBSCRIBE` queued in a transaction subscribes on the connection's own thread, as outside one. Blocking
  commands in a transaction answer at once, as with one shard. `SAVE` inside such a transaction writes the
  file on the shard thread (it cannot leave the barrier section) and is a point-in-time image.
- **`WATCH`** registers the client on the owner shard of each key (the existing per-key watcher lists and
  dirty flags of `Db`, which serve as key versions); a cross-shard `EXEC` checks those flags on every shard
  once its keys are locked (stage 11A; under the barrier in stage 9). `UNWATCH`, `DISCARD`, `RESET`, `EXEC` and a disconnect drop watches on every shard.
- **Blocking commands whose keys span shards** (`BLPOP a b`, `BLMOVE src dst` to another shard, `BLMPOP`,
  `BZPOP*`, `BZMPOP`): the command is first tried as a transaction with intents on its keys (stage 9: under
  the barrier). If it would block, the client is
  registered as a *remote waiter* on every shard owning a key it waits on, in the same per-key FIFO queues as
  local waiters. When such a key gets data the shard does not serve the remote waiter itself: it notifies the
  connection and keeps the key for it (the waiters behind it are not served meanwhile, so FIFO order holds
  across shards). The connection retries the whole command as a transaction (under the barrier in stage 9): if served, the result is
  written back and the client leaves every queue (the key is then offered to the next waiter); if the data was
  taken by a non-blocking command in between, it keeps its place and waits again. Timeouts are handled by the
  connection. `INFO blocked_clients` counts such a client once.
- **Pipelines**: the connection parses every complete command in its buffer (up to 1024) before running them.
  Consecutive commands that each have keys on a single shard (not blocking, not server-wide, outside `MULTI`
  and subscribe mode) are sent as one message per shard and the replies are reassembled in the original
  order. Within a shard the order is kept; across shards the commands run concurrently, so another client may
  observe a later write of the pipeline (on one shard) before an earlier one (on another), which Redis would
  not allow. A command that needs memory freed on other shards stops its shard's batch; the rest of that
  shard's commands then run one by one.
- **Server-wide commands** run on every shard and are merged: `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `KEYS`,
  `RANDOMKEY` (random start shard, so not uniform by key count), `INFO`, `SAVE`, `BGREWRITEAOF`, `PUBLISH`,
  `PUBSUB CHANNELS|NUMSUB|NUMPAT`. `SCAN` cursors are `inner * N + shard` (a finished shard hands over to the
  next within the same call while `COUNT` is not reached). `SELECT` is per connection and travels with the
  client state. `CONFIG SET` changes process-wide atomics, so it applies to every shard at once.
- **Memory**: the counting allocator is process-wide, so `maxmemory` is enforced on the process total: each
  shard evicts its own keys while the total is above the limit (with uniform hashing each shard settles near
  `maxmemory / N`). When a shard cannot free anything for a DENYOOM command, the router asks the other shards
  to evict before replying OOM.
- **AOF**: one file per shard, `appendonly.aof` with N = 1, `appendonly.aof.<i>-of-<N>` otherwise; startup
  refuses files written with another N (no resharding). `SAVE` writes one snapshot file assembled from
  per-shard parts (each shard serialized at its own instant); loading routes records by key, so a snapshot
  loads with any N. (`BGREWRITEAOF` and the AOF file layout changed in stage 10, see below.)
- `INFO` has `threads:` and `shard_queue_lengths:` (jobs waiting in each shard's unbounded channel).
- Client ids are a process-wide counter (no longer slab indices).

## Stage 10: snapshot without fork

- **`BGSAVE [SCHEDULE]`** runs in the background on every shard (no fork: entry versions plus a pre-write hook,
  see `docs/PLAN.md`); `SCHEDULE` is accepted and behaves like plain `BGSAVE`. With several shards the cut is
  taken on all shards at once under the global barrier, so the file set is one point in time. Inside a
  cross-shard `MULTI`/`EXEC` each shard starts right after the transaction instead (no common instant).
  `LASTSAVE` and `INFO persistence` (`rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`,
  `rdb_last_bgsave_time_sec`, `aof_enabled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`,
  `aof_last_rewrite_time_sec`; `loading` and `aof_rewrite_scheduled` are always 0) work as in Redis.
- **Snapshot files**: `BGSAVE` writes one part per shard (`<dbfilename>.<gen>.<i>.part`, the stage 6 format)
  and then atomically replaces `<dbfilename>` with a text manifest naming the parts. `SAVE` is still
  synchronous and writes a single file in the stage 6 format; startup loads either form, with any `--threads`.
  Not RDB-compatible (as before).
- **AOF layout** (like Redis 7 multi-part AOF, but per shard and in the dump directory, no `appenddirname`):
  `appendonly.aof.manifest` lists per shard an optional base (`appendonly.aof.<seq>.<i>.base`, snapshot format,
  i.e. an RDB-preamble-like binary base) and the incr files (`appendonly.aof.<seq>.<i>.incr`, RESP). Loading =
  base, then each incr file in order. Stage 6 files (`appendonly.aof`, `appendonly.aof.<i>-of-<N>`) are adopted
  into a manifest at the first start. Files not named by the manifest are deleted at startup.
- **`BGREWRITEAOF`** replies at once and runs in the background; with `appendonly no` it is ignored (Redis would
  write an AOF anyway). Redis queues `BGREWRITEAOF` during `BGSAVE` (and vice versa); rudis refuses with an
  `ERR ... in progress` error. `SAVE` during `BGSAVE` is refused as in Redis. With one shard (and inside a
  transaction) `BGREWRITEAOF` creates the new incr file and writes the manifest on the shard thread (a few
  fsyncs); with several shards that happens on a blocking-pool thread.
- **Big values**: the pre-write hook serializes a not-yet-saved value synchronously before the first write to it
  during a snapshot, so the first write to a huge collection pays for serializing it (see `BENCH.md`).

## Stage 11A: atomic cross-shard operations

A simplified version of Dragonfly's transactions (`crates/server/src/txn.rs`, `Router::tx_begin` in
`net/server.rs`) replaces the global barrier for every operation on known keys:

- **Transactions.** A cross-shard operation takes an id from a process-wide `AtomicU64` and is scheduled on
  every shard involved: the shard puts it in a queue ordered by id and records a shared or exclusive *intent*
  on each of its keys there (read-only commands take shared intents; locks are on key names, regardless of the
  database). It becomes *active* on a shard as soon as no transaction with a smaller id holds a conflicting
  intent there (the first in the queue always is; so is one whose keys are free). Once active on all its
  shards the coordinator (the connection task) runs its hops; the last hop releases it, which activates the
  ones waiting behind. Waits only go from larger to smaller ids, so there is no deadlock. A transaction that
  reaches a shard where a conflicting *larger* id is already active is rejected there, cancelled everywhere
  and rescheduled with a new id (in theory a transaction could be rejected repeatedly; nothing bounds it).
- **Fast path.** A command on one shard runs at once (no id, no queue; one branch when the shard has no
  transaction scheduled) unless one of its keys carries a conflicting intent; then it is scheduled as a
  transaction of that shard and runs in its turn. The same holds for `EXEC` of a single-shard transaction
  (its queued and watched keys), for commands of a pipeline group (the group stops there) and for blocked
  clients woken by a write: a blocked command whose keys are locked is served when the transaction ends.
- **Atomic now:** `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` across shards (one hop per shard that runs the
  sub-command and releases; `MSET` checks memory once for all shards), `RENAME`, `COPY`, `SMOVE`, `LMOVE`,
  `*STORE`, `MSETNX`, ... (copied, run, written back while the keys are locked), `MULTI`/`EXEC` over several
  shards (intents on every queued key and on the watched keys; `WATCH` is checked once they are held; the
  queued commands are routed one by one), and blocking commands over keys of several shards (tried, registered
  and retried as transactions). Other shards keep serving every other key meanwhile.
- **Global barrier**, kept for what needs the whole keyspace at one instant: `FLUSHDB`, `FLUSHALL`, `SAVE`
  (now a point-in-time image across shards, serialized shard by shard while all are paused), the cut of
  `BGSAVE` / `BGREWRITEAOF`, and `EXEC` of a transaction that queues a server-wide command. It first takes a
  *global* transaction (conflicts with every key) on every shard, so no transaction is halfway through its hops
  while the shards are parked. `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY` and `INFO` still read each shard at its
  own instant, without locks.
- **AOF**: what a transaction's hops log on a shard is buffered apart (other commands of the shard may run
  between its hops) and appended as one group when it is released there (`MULTI` ... `EXEC` if more than one
  command). As before there is no atomicity across the per-shard files.
- **Known gaps**: active expiry and eviction do not look at intents, so a key of a running transaction may
  expire or be evicted between two of its hops (and that `DEL` is logged before the transaction's group).
  Pipelines still group commands per shard without a transaction (see stage 9). `INFO` has
  `tx_queue_lengths:` (transactions scheduled on each shard).
