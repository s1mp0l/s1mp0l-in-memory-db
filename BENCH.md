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

## Stage 4: TTL, active expiry

Release build, redis-benchmark/redis-cli from Redis 7.2.4, shared VM, one run each. Active expiry:
every 100 ms tick samples 20 keys from the `expires` dict, deletes the expired ones and repeats
while more than 10% were expired; budget 25 ms per tick, clock read every 16 rounds.

### 1M keys with a TTL disappear without being read

- 1M x `SET k v EX 1` pipelined through `redis-cli --pipe` (load took 3.2 s, so ~200k keys had
  already been removed during the load by the cron): after the load `DBSIZE` was 796,774 and
  reached 0 **5.5 s** later. No key was accessed.
- Same-instant variant (used for the latency test): 1M keys `SET ... PXAT <now+20s>` all expire at
  the same moment. `DBSIZE` 1,100,000 -> 100,000 (the 100k persistent keys) in ~6.2 s after the
  expiry instant (1.06M at +0.2 s, 0.83M at +1.4 s, 0.50M at +3.8 s, 0.10M at +6.2 s).
  That is ~12-13k deleted keys per tick in 25 ms (~2 us per key: random pick from a 1M-entry
  table plus two hash lookups and removal, mostly cache misses). The 25 ms budget is the
  limiting factor, by design (25% of the thread).

### `redis-benchmark -t get -c 50 -n 1000000 -r 100000` during the cleanup

| run | avg | p50 | p95 | p99 | max |
| --- | --- | --- | --- | --- | --- |
| baseline, 100k keys, no TTL keys | 0.979 ms | 0.423 | 0.863 | 42.3 | 51.4 |
| during the 1M-key expiry (25 ms/tick) | 1.097 ms | 0.431 | 0.887 | 42.1 | 89.0 |

No p99 collapse: p50/p95/p99 are unchanged, only the average rises 12% and the max grows once
(89 ms, a single outlier). The 42 ms p99 is present in the baseline too (50 connections on a
single thread with the benchmark and server on the same VM, not caused by expiry); it is not
analysed further here.

## Сравнение с настоящим Redis (после этапа 4)

`redis-benchmark -t set,get -n 1000000 -c 50 -q`, сервер и клиент на одной машине (2 vCPU, loopback), сборка `--release`, Redis 7.2.4 без персистентности. Один прогон, поэтому разница в несколько процентов — шум; клиент делит ядра с сервером.

| Сервер | P | SET, req/s | GET, req/s | p50 SET/GET, мс |
| --- | --- | --- | --- | --- |
| rudis (порт 6380) | 1 | 35 405 | 37 869 | 0.455 / 0.415 |
| Redis 7.2.4 | 1 | 34 597 | 33 114 | 0.455 / 0.479 |
| rudis | 16 | 372 856 | 430 107 | 0.903 / 0.695 |
| Redis 7.2.4 | 16 | 355 366 | 372 578 | 1.071 / 0.839 |

При `-P 1` упор в системные вызовы и loopback, поэтому цифры почти равны. p99 и максимум в этих прогонах не снимались (`-q` их не печатает); `strace -c` не запускался.

## Этап 5: ранг в упорядоченном множестве (skiplist против BTreeSet)

`cargo bench -p ds --bench zrank` (criterion, 10 замеров, `--release`-профиль bench, 2 vCPU VM). Ключи: оценки псевдослучайные, члены `member:{i}`. Измеряется `rank(score, member)` для членов, перебираемых с шагом 7919.

| Реализация | N | время на один rank |
| --- | --- | --- |
| SkipList на арене (span на уровнях) | 1 000 000 | 5.75 µs (5.5–5.9) |
| BTreeSet, ранг как `iter().position(..)`, O(n) | 100 000 | 246 µs (237–253) |

Базовый вариант замерен только на 100k элементов (на 1M прогон слишком долгий для этого бенчмарка). Линейная экстраполяция на 1M даёт около 2.5 мс, то есть примерно в 400 раз медленнее skiplist; это оценка, а не измерение. На 100k разница с skiplist-ом (на 1M) уже около 40 раз. Скорость skiplist-а на 1M ограничена промахами кэша при обходе арены. Один запуск; первый запуск до правки бенчмарка показал больший разброс (6.4–12.8 µs), так что цифры шумят в пределах десятков процентов.

### ZRANK через сервер, 1M элементов

Release-сборка, один клиент на localhost (маленькая программа на Rust, не в репозитории): 1M `ZADD big <score> member:<i>` пайплайном, затем 100k `ZRANK` по членам с шагом 7919.

| Режим | время на ZRANK |
| --- | --- |
| по одному запросу (круг по сети) | 63 µs |
| пайплайн по 1000 | 8.2 µs |

Загрузка 1M `ZADD` пайплайном: 7.8 с. В пайплайне цифра близка к 5.75 µs от `ds`-бенчмарка (сам `rank` плюс разбор и ответ); без пайплайна доминирует системный вызов и переключение процессов. Версия на `BTreeSet` через сервер не измерялась: её оценка по ds-бенчмарку около 2.5 мс на 1M, то есть на два порядка больше. Один запуск.

## Этап 6: пауза BGREWRITEAOF (простая версия, остановка цикла)

Измерено в release-сборке: сервер с `--appendonly yes --appendfsync no`, ключи `key:N` = `value:N`
(SET, загрузка через `redis-cli --pipe`), затем `BGREWRITEAOF`; пауза — время всего прохода по базе,
записи во временный файл, `sync_all`, `rename` и `fsync` каталога (из лога сервера). 2 ядра, 3 ГБ RAM.

| Ключей | Размер AOF после перезаписи | Пауза | RSS сервера |
| --- | --- | --- | --- |
| 1 млн | 48,7 МБ | 1,0–1,3 с | 277 МБ |
| 5 млн | 252,7 МБ | 3,0 с (оба прогона) | 1,40 ГБ |
| 10 млн | не измерено | оценка линейной экстраполяцией ~6 с | ~2,8 ГБ — не помещается в 3 ГБ RAM стенда |

Заметки: пауза не только CPU — перезапись держит `sync_all` на файле в 250 МБ; на 5 млн ключей это
порядка 0,6 мкс/ключ. Именно эту паузу убирает этап 10. 10 млн ключей на этом стенде не запускались
из-за нехватки памяти (и места на диске), цифра для них — оценка, а не замер.

## Этап 7: вытеснение и отложенное освобождение

Release-сборка, 2 vCPU, 3 ГБ RAM; нагрузку давала маленькая программа на Rust вне репозитория (по одному
соединению, пайплайн). Один прогон на каждую конфигурацию, если не сказано иное.

### `maxmemory 100mb`, `allkeys-lru`, непрерывная запись новых ключей

`SET key:N <100 байт>` пайплайном по 1000 команд, 90 с; раз в секунду `INFO` и `DBSIZE` с другого соединения.

| Момент | Записей | `used_memory` | Ключей | Вытеснено | Ошибок |
| --- | --- | --- | --- | --- | --- |
| 1 с | 346 000 | 100,0 МБ | 317 209 | 28 791 | 0 |
| 10 с | 1 804 000 | 100,0 МБ | 305 234 | 1 498 766 | 0 |
| 60 с | 9 734 000 | 100,0 МБ | 305 214 | 9 428 786 | 0 |
| 90 с | 14 462 000 | 100,0 МБ | 304 301 | 14 157 699 | 0 |

`used_memory` (счётчик аллокатора) держится на лимите, ни одного OOM, ~160 тыс. записей/с вместе с вытеснением;
RSS процесса в конце 120 МБ (накладные расходы malloc). На ключ уходит около 340 байт: узел `Dict`
с `Entry`, копия ключа, `Vec` значения, бакеты таблицы. Масштабированная версия (16 МБ, 200 тыс. записей) — тест
`allkeys_lru_holds_the_limit_without_oom` в `crates/server/tests/evict.rs`.

### `DEL` множества из 5 млн элементов: задержка соседних команд

`SADD big member:0 … member:4999999` (загрузка 5,4 с, `used_memory` 389 МБ), затем второе соединение шлёт
`PING` в цикле, а первое через 1 с делает `DEL big`. Задержка `PING` в течение секунды после `DEL`; режим
переключается `CONFIG SET lazyfree-lazy-user-del yes|no`. Три прогона с отложенным освобождением, два без.

| Режим | Ответ на `DEL` | max `PING` рядом с `DEL` | p99 `PING` | max `PING` до `DEL` |
| --- | --- | --- | --- | --- |
| без отложенного освобождения (`no`) | 55–59 мс | 55–59 мс | 0,11–0,12 мс | 0,8–1,8 мс |
| отложенное освобождение (`yes`) | 1,2–1,7 мс | 27–41 мс | 0,10–0,13 мс | 1,0–1,7 мс |

Сам `DEL` стал в 35–45 раз быстрее, а худшая задержка соседа упала примерно вдвое, но не до фона: остался
одиночный выброс в 27–41 мс. Вероятная причина —
фоновый поток освобождает ~260 МБ таблицы и тысячи буферов через тот же glibc-аллокатор и `munmap`, и основной
поток ждёт блокировку арены или `mmap_lock` (на 2 vCPU фоновый поток ещё и конкурирует за ядро). Это гипотеза, не
проверенная профилированием. Члены множества здесь — срезы общих входных буферов (`Bytes`), поэтому освобождение
дешевле, чем было бы при отдельной аллокации на каждый член.

### 7.3: качество приближённого LRU на распределении Ципфа

`cargo test --release -p server --bin server zipf_table -- --ignored --nocapture` (тестовый код в
`crates/server/src/evict.rs`). 200 тыс. ключей, ёмкость 100 тыс. (данных в 2 раза больше лимита), 4 млн
обращений; промах вставляет ключ и вытесняет один при превышении. Доля попаданий по второй половине обращений.
Точный LRU — `HashMap` + `BTreeMap` только в тесте; `random` — `allkeys-random`.

| Распределение | random | выборка 1 | выборка 5 | выборка 10 | точный LRU |
| --- | --- | --- | --- | --- | --- |
| Ципф s = 1.0 | 0,9010 | 0,9011 | 0,9195 | 0,9208 | 0,9227 |
| Ципф s = 0.8 | 0,7680 | 0,7677 | 0,8002 | 0,8023 | 0,8059 |
| s = 1.0, часы тикают раз в 1000 обращений | 0,9011 | 0,9011 | 0,9196 | 0,9206 | 0,9227 |

Выборка из 10 отстаёт от точного LRU на 0,2–0,4 п.п. попаданий (промахов 7,9 % против 7,7 % при s = 1),
выборка из 5 — на 0,3–0,6 п.п., а выборка из 1 не отличается от случайного вытеснения: пул из 16 кандидатов
с устаревшими оценками простоя сам по себе не помогает, нужен выбор лучшего из нескольких свежих. Грубые часы
(аналог секундного разрешения) почти не меняют результат. Это и объясняет выбор Redis: 5 по умолчанию, 10 почти
неотличимо от точного алгоритма без памяти на списки.
