# Compatibility with the Redis Tcl test suite

## Status

The Redis Tcl suite (`unit/type/string`, `unit/type/incr`) has **not been run**
against rudis: the development environment has no `tclsh` (and no network
access to fetch one), so `./runtest` cannot start. This is an environment
limitation, not a test result. In its place, `crates/server/tests/commands.rs`
and the unit tests in `crates/server/src` cover every stage-2 command against
Redis semantics (error strings, edge cases of GETRANGE/SETRANGE, i64 overflow,
INCRBYFLOAT formatting, SELECT isolation, glob matching).

To run the real suite later:

```bash
./runtest --host 127.0.0.1 --port 6380 \
  --single unit/type/string --single unit/type/incr \
  --ignore-encoding --ignore-digest \
  --tags "-needs:debug -needs:repl -needs:save"
```

## Known deviations (expected to fail in the Tcl suite)

| Area | Reason |
| --- | --- |
| `SET ... EX/PX/EXAT/PXAT/KEEPTTL`, `GETEX`, `SETEX`, `PSETEX` | TTL arrives in stage 4. The EX/PX options are validated but the expiry is ignored; `GETEX`/`SETEX`/`PSETEX` are not implemented. |
| `INCRBYFLOAT` precision | Redis uses 80-bit `long double`; rudis uses `f64` rounded to 15 significant digits, so results with more than 15 digits differ. |
| `LCS`, `SUBSTR`, `SETBIT`/`GETBIT`/`BITCOUNT`, `OBJECT`, `DEBUG` | Not implemented in stage 2. |
| `WRONGTYPE` against real non-string types | Only strings exist until stage 5; the paths are covered by unit tests with a test-only value variant. |
| `HELLO` | Not implemented; replies `ERR unknown command` (clients fall back to RESP2). |
| `CONFIG SET` | Accepted and ignored; `CONFIG GET` knows a handful of static parameters. |
| `COMMAND` | Returns an empty array; `COMMAND COUNT` returns the table size. |
| `INFO` | Minimal `# Server` and `# Keyspace` (current db only) sections. |
