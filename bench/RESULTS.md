# NEDB Benchmark Results

**Version:** `8.0.0`  
**Python:** `3.11.7`  
**Platform:** `Darwin x86_64`  
**Date:** `2026-09-15`  

> Run: `python3 bench/benchmarks.py --save`

---

### Core operations

| Operation | Throughput | Latency (avg) |
|-----------|-----------|---------------|
| PUT (replace, no index) | 65.2K/s | 15.34 µs |
| GET (point read, HEAD) | 1.39M/s | 0.72 µs |
| GET (AS OF — time-travel) | 1.77M/s | 0.56 µs |

### Index performance

| Operation | Throughput | Latency (avg) |
|-----------|-----------|---------------|
| QUERY: eq filter, no index (scan) | 776.0K/s | 1.29 µs |
| QUERY: eq filter, eq index | 1.97M/s | 0.51 µs |
| QUERY: ORDER BY, ordered index, LIMIT 20 | 500.7K/s | 2.00 µs |
| QUERY: SEARCH, inverted index | 507.3K/s | 1.97 µs |

### Adapter overhead (SQL · Redis · AutoIndex)

| Operation | Throughput | Latency (avg) |
|-----------|-----------|---------------|
| NQL: WHERE eq (raw) | 2.85M/s | 0.35 µs |
| SQL: SELECT WHERE (adapter → NQL) | 2.55M/s | 0.39 µs |
| Redis: HSET ×10 (adapter) | 55.0K/s | 18.17 µs |
| Redis: HGET ×10 (adapter) | 512.8K/s | 1.95 µs |
| AutoIndexDB: same query via wrapper | 2.66M/s | 0.38 µs |

### Persistence: in-memory vs AOF

| Operation | Throughput | Latency (avg) |
|-----------|-----------|---------------|
| PUT in-memory (no AOF) | 78.3K/s | 12.76 µs |
| PUT durable (AOF + fsync) | 7.9K/s | 126.79 µs |
| RELOAD from AOF (1000 ops) | — | 48.3 ms total |

### NEDB embedded vs nedbd HTTP

| Operation | Throughput | Latency (avg) |
|-----------|-----------|---------------|
| NEDB embedded query (in-process) | 1.02M/s | 0.98 µs |
| nedbd HTTP query (over TCP) | 43.0K/s | 23.27 µs |

---

## Reading these numbers honestly

Two rows above will be misread if taken at face value. Both are properties of
the harness, not of the engine.

**`GET (AS OF)` is not comparable to `GET (point read)`.** The point-read loop
walks all `MEDIUM` (10,000) keys; the AS OF loop walks `min(n, 1000)` — a
tenth of the working set, which fits cache far better. The resulting "AS OF is
27% faster than a point read" is an artifact of that difference. Time-travel
reads are *competitive* with point reads here, which is the real and still
notable result; they are not faster. Fixing the comparison means equalising the
two loops in `bench/benchmarks.py` and re-running.

**`SQL: SELECT WHERE (adapter → NQL)` measures the PYTHON reference
translator**, via `from nedb.sql import sql_exec` — not the Rust evaluator that
serves nedbd, the pgwire port and the native wheels. The label is accurate for
what it measures, and the distinction matters because nothing in this file
exercises the Rust SQL evaluator at all. Those baselines live in
`docs/BENCH-sqlselect.md` and come from:

```text
cargo run --release --example sqlbench
cargo run --release --example fusebench
```

**Platform note:** taken on `Darwin x86_64`. These are Intel Mac numbers, not
Apple-silicon ones, so they are not comparable with any arm64 run.

---

## Head-to-head vs SQLite / PostgreSQL / Redis / MongoDB — speed-flag defaults

**Harness:** `bench/compare.py` via `.github/workflows/bench-compare.yml`
("Benchmark (head-to-head)") on the upstream master line (`721a06a`)  
**Runs:** clean flagged [52435901368](https://github.com/aiassistsecure/nedb/actions/runs/52435901368) ·
unflagged [52433825766](https://github.com/aiassistsecure/nedb/actions/runs/52433825766)  
**Runner:** Linux x86_64, 4 vCPU, Python 3.11.18 · **Date:** 2026-12-29  
**Dataset:** 500 customers · 200 products · 5,000 orders · 15,000 order items ·
refund wave of 200 orders · 400 ops per point phase. Every answer is checked
against an oracle; every NEDB leg is sealed with `verify()` (all PASS).

**Flagged** = exactly the speed defaults this release ships, exported into
both NEDB legs (embedded + nedbd): `NEDB_DAG_V3=1`, `NEDB_PORTAL_READS=1`,
`NITRO_NEDB_HYDRATION=true`, `NEDB_FAST_FSYNC=1`, `NEDB_FLUSH_MS=off`.
**Unflagged** = the same variables at `0`/`false`/`1000`. Rival columns are
from the clean flagged run. nedbd has no `durable` profile by harness
design — N/A is not a failure.

### Durable profile (ops/s, higher is better)

| Phase | NEDB flagged | NEDB off | nedbd flagged | nedbd off | SQLite | PostgreSQL | Redis | MongoDB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Load (rows/s) | **4,202** | 2,288 | N/A | N/A | 254,348 | 91,643 | 53,307 | 116,440 |
| Point read | **149,166** | 39,201 | N/A | N/A | 233,956 | 9,109 | 11,717 | 4,256 |
| Indexed lookup | **15,717** | 6,230 | N/A | N/A | 52,574 | 6,592 | 3,230 | 2,212 |
| 3-table join | **23,097** | 5,678 | N/A | N/A | 96,993 | 4,598 | 2,391 | 1,572 |
| Join + GROUP BY revenue | **252** | 45 | N/A | N/A | 1,753 | 1,460 | 80 | 59 |
| Update w/ history | 381 | **535** | N/A | N/A | 4,654 | 1,278 | 764 | 352 |
| AS-OF point read | **64,578** | 26,022 | N/A | N/A | 295,937 | 7,020 | 8,564 | 2,378 |
| AS-OF join + GROUP BY | 3,011 | **3,317** | N/A | N/A | 403 | 363 | 14 | 4 |

### Relaxed profile (ops/s, higher is better)

| Phase | NEDB flagged | NEDB off | nedbd flagged | nedbd off | SQLite | PostgreSQL | Redis | MongoDB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Load (rows/s) | **92,940** | 2,158 | **61,182** | 38,917 | 308,089 | 100,820 | 54,477 | 157,081 |
| Point read | **168,175** | 37,886 | **1,461** | 1,237 | 241,768 | 8,914 | 9,294 | 3,831 |
| Indexed lookup | **15,801** | 5,992 | **1,309** | 854 | 53,452 | 7,207 | 2,744 | 3,353 |
| 3-table join | **23,018** | 5,513 | **1,241** | 580 | 98,906 | 5,812 | 2,689 | 2,060 |
| Join + GROUP BY revenue | **269** | 43 | **196** | 50 | 1,826 | 1,596 | 83 | 60 |
| Update w/ history | **41,950** | 9,079 | **46** | 35 | 8,623 | 1,875 | 2,057 | 540 |
| AS-OF point read | **66,776** | 32,508 | **1,484** | 1,143 | 309,576 | 8,556 | 6,885 | 2,205 |
| AS-OF join + GROUP BY | **3,369** | 3,292 | **906** | 904 | 415 | 390 | 15 | 3 |

`verify()` also got faster flagged: ~22.5 ms vs ~83–87 ms unflagged.

### Reading these numbers honestly

**The wins are large and broad.** Relaxed load **43×** (92.9K vs 2.2K
rows/s), durable point read **3.8×**, durable 3-table join **4.1×**,
durable GROUP BY **5.6×**, relaxed update-with-history **4.6×**. Flagged
NEDB embedded beats PostgreSQL, Redis, and MongoDB in nearly every phase
in both profiles, and on the AS-OF join + GROUP BY — the historical
question the other engines answer through history tables — flagged NEDB
(3,011/s durable) beats every rival outright (best rival: SQLite at 403/s).
SQLite — in-process, with no integrity or history guarantees — still leads
most raw-speed rows. The flags were run as a bundle, so no single flag
owns the delta; `NEDB_FAST_FSYNC` is a no-op on the Linux runner (its
effect is macOS-only), so it contributed nothing here.

**One phase does not gain:** durable update-with-history ran slower
flagged in both flagged runs (381 clean / 486 earlier vs 535 off,
~0.7–0.9×) — a wash-to-modest-regression zone, while the same phase in
the relaxed profile gains 4.6×.

**The AS-OF regression in the earlier run was not the shipping defaults.**
A previous flagged run
([52433763153](https://github.com/aiassistsecure/nedb/actions/runs/52433763153))
showed AS-OF join + GROUP BY collapsing to 14/s. A read-only root-cause
trace attributes it to `NEDB_SHARED_OPEN=1`, an extra variable in that
run's bundle: it removes the data-dir lock, `can_cover()` goes false, and
the covering projection refuses to serve — a deliberate correctness gate.
`NEDB_SHARED_OPEN` is **not** part of this defaults change and is not
being flipped. The clean run above, with the bundle set to exactly the
shipping flags, shows AS-OF join + GROUP BY at parity (3,011 vs 3,317
durable; 3,369 vs 3,292 relaxed) and AS-OF point reads up 2.5×/2.1× —
**no regression in the shipping set**.
