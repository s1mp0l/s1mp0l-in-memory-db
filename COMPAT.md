# Compatibility with the Redis Tcl test suite

## Status

Run against the real Redis 7.2.4 Tcl harness (release build, port 6380):

`unit/type/string`, `unit/type/incr` and `unit/keyspace` pass, apart from the tests skipped
below (via `--skipfile`; each is skipped because it needs a feature that does not exist
yet, not because of a failing assertion). `crates/server/tests/commands.rs` and the unit tests
in `crates/server/src` cover the same commands without needing the harness.

```bash
./runtest --host 127.0.0.1 --port 6380 \
  --single unit/type/string --single unit/type/incr --single unit/keyspace \
  --skipfile /path/to/crates/server/tests/tcl-skips.txt --ignore-encoding --ignore-digest \
  --tags "-needs:debug -needs:repl -needs:save"
```

Skipped test groups (`skips.txt` regexes, prefixed with `/`): `GETEX` (stage 4 TTL),
`volatile`, `Extended SET (EX|PX|EXAT|PXAT|using multiple)`, `RENAME with volatile`,
`MOVE can move key expire`, `MOVE does not create an expire`, `DEL against expired` (TTL, stage 4);
`SETBIT`/`GETBIT`/`LCS` (not implemented); `propagate` (replication, no `needs:repl` tag);
tests needing lists/sets/hashes/zsets/streams (stage 5: `non-string key`, `wrong type`,
`wrong key type`, `holding a list`, `COPY basic usage for list/set/zset/hash/stream`);
`COPY can copy key expire`, `COPY does not create an expire`; `MOVE basic usage` and
`MOVE against key existing` (they depend on cleanup done by the skipped COPY/TTL tests; MOVE
itself is covered by `copy_move_substr`).
Ignored by tags: tests needing `DEBUG`.

## Known deviations (expected to fail in the Tcl suite)

| Area | Reason |
| --- | --- |
| `SET ... EX/PX/EXAT/PXAT/KEEPTTL`, `GETEX`, `SETEX`, `PSETEX` | TTL arrives in stage 4. The EX/PX options are validated but the expiry is ignored; `GETEX`/`SETEX`/`PSETEX` are not implemented. |
| `INCRBYFLOAT` precision | Redis uses 80-bit `long double`; rudis uses `f64` rounded to 15 significant digits, so results with more than 15 digits differ. |
| `LCS`, `SETBIT`/`GETBIT`/`BITCOUNT`, `OBJECT`, `DEBUG` | Not implemented. |
| `WRONGTYPE` against real non-string types | Only strings exist until stage 5; the paths are covered by unit tests with a test-only value variant. |
| `HELLO` | Not implemented; replies `ERR unknown command` (clients fall back to RESP2). |
| `CONFIG SET` | Accepted and ignored; `CONFIG GET` knows a handful of static parameters. |
| `COMMAND` | Returns an empty array; `COMMAND COUNT` returns the table size. |
| `INFO` | Minimal `# Server` and `# Keyspace` (current db only) sections. |

## Stage 3: Dict, SCAN

`Db` is now backed by `ds::Dict` (incremental rehash, ticked from the event loop every 100 ms with a
1 ms budget). `SCAN cursor [MATCH] [COUNT] [TYPE]`, `KEYS` (built on the scan cursor) and `RANDOMKEY`
(`Dict::random_entry`) use it. The three suites above still pass unchanged. `unit/scan` was run too:
`SCAN basic`, `SCAN COUNT`, `SCAN MATCH` and `SCAN TYPE` pass; the run then aborts at the first test
that uses `SADD` (sets/hashes/zsets arrive in stage 5), so the rest of that file is unverified.
Deviations: `SCAN` returns only up to `COUNT` matching elements per call but may overshoot by the
size of the last visited buckets; there is no `NOVALUES`/`SSCAN`/`HSCAN`/`ZSCAN`.
