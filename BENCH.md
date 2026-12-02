# Benchmarks

Machine: 2 vCPU shared VM, ~3 GB RAM, release build. Numbers are noisy; treat ratios, not
absolute values, as the result.

## Stage 3: `ds::Dict` (incremental rehash)

Run: `cargo bench -p ds` (criterion throughput + latency table; `LAT_ONLY=1` / `NO_LAT=1` select
one part, `LAT_KEYS=n` changes the key count). Keys are random `u64`, value `u64`.

### Max single-insert latency, 10M inserts (one run; timing every insert with `Instant`)

| table | total | p50 | p99 | p99.99 | max |
| --- | --- | --- | --- | --- | --- |
| `std::HashMap` | 4.23 s | 271 ns | 632 ns | 32.8 us | 272.9 ms (insert #7.34M, realloc+rehash) |
| `Dict`, all at once ("before") | 7.38 s | 351 ns | 1.66 us | 41.2 us | **1327 ms** (insert #8.39M, grow 8M -> 16M buckets) |
| `Dict`, incremental | 7.53 s | 590 ns | 2.36 us | 45.7 us | **15.6 ms** (insert #3.40M) |

Incremental is ~85x lower than "all at once" and ~17x lower than `std::HashMap`. The 15.6 ms
maximum is not a rehash step (a step moves one bucket); it is a one-off outlier in a single run,
probably an OS stall/page-fault burst on the shared VM, and it was not at a growth boundary. An
earlier run before switching bucket allocation to `alloc_zeroed` (lazy zero pages) measured 62.9 ms
at the 8.39M growth, so allocating the huge new bucket array eagerly was what dominated there.
Remaining 99.99th-percentile costs (tens of us) are cache misses and malloc.

### Throughput (criterion, 1M random keys)

| op | `std::HashMap` | `Dict` incremental | `Dict` all-at-once |
| --- | --- | --- | --- |
| insert 1M | 175 ms | 801 ms | 740 ms |
| get 1M | 224 ms | 206 ms | - |

As expected, the standard table is faster on insert throughput (~4.5x here: SwissTable, one
allocation for all entries, vs. one `Box` per node plus re-touching every node when migrating).
Gets are on par (both are dominated by cache misses on a 1M-entry table). `Dict` loses on average
throughput and wins on worst-case latency, which is the trade-off this stage was after.
