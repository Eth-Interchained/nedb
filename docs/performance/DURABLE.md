# Durable commits and the first historical query after reopen

The branch keeps parallel fsync and the existing Rayon scans over pointer shards and document histories. An experiment also overlapped the two sides of a historical join. We reverted it after the larger dataset slowed down in every paired trial.

## First historical query

Median elapsed milliseconds on a Linux ext4 volume. Each trial starts a fresh process, loads the same synthetic orders, applies a refund, closes the database, reopens it and immediately requests revenue by city as of the original cutoff. The first-query timer starts after reopen and ends when the client has its rows. The filesystem page cache was warm. Trials alternated order, used CPUs 0–7, eight compute workers and eight fsync workers. SQLite used WAL with synchronous FULL and the indexed predicate-first query. NEDB flushed each logical commit. Neither engine rebuilt secondary indexes during reopen.

| Orders | Trials per variant | Retained NEDB first | Reverted experiment first | SQLite first¹ | Retained NEDB warm p50 | SQLite warm p50¹ |
|---:|---:|---:|---:|---:|---:|---:|
| 2,500 | 5 | 11.24 | 10.43 | 0.61 | 0.119 | 0.303 |
| 10,000 | 3 | 31.58 | 34.55 | 2.01 | 0.673 | 1.528 |

¹ Each NEDB configuration had its own SQLite control. This column uses the control paired with retained NEDB. The SQLite controls paired with the reverted experiment were 0.62 ms and 2.05 ms respectively. Every historical answer, including each new cutoff after a subsequent mutation, matched the independent Python totals.

| Orders | Median paired first-query gain from the experiment | SQLite-normalized gain | Retained close + reopen + first, ms | Retained fresh cutoff p50, ms | Retained first-query RSS increase, MiB |
|---:|---:|---:|---:|---:|---:|
| 2,500 | 1.065× | 1.047× | 19.16 | 0.262 | 2.47 |
| 10,000 | 0.961× | 0.955× | 46.53 | 0.888 | 6.92 |

The ratio of medians at 10,000 orders is 34.55 / 31.58, a 9.4% slowdown. The table also gives the median of the paired ratios. These are different statistics. The retained cold path still reads and verifies thousands of individual loose pointers and objects. Warm queries reuse bounded projections derived from those objects.

## Parallel fsync

One writer committed 24 batches of 96 records on ext4. Each run used the same 96 keys for 24 successive versions. Five fresh-process trials per worker count alternated order. The background flush ticker was disabled, and every batch explicitly flushed. Figures are medians of trial statistics. Commit time includes the application writes and durable flush.

| Fsync workers | Flush p50, ms | Flush p95, ms | Flush p99, ms | Commit p50, ms | Commit p95, ms | Commit p99, ms | Rows/s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 103.85 | 149.36 | 187.58 | 111.22 | 160.49 | 190.62 | 807 |
| 8 | 29.95 | 39.99 | 42.95 | 33.55 | 46.83 | 52.25 | 2,640 |

Parallel fsync delivered a 3.47× median paired improvement in flush latency. All 23,040 historical comparisons matched after reopen and every native verification passed. The storage pipeline was identical in the overlap experiment and the retained engine. The measurements represent a virtual block device. Physical power-cut survival and device-level write amplification remain unmeasured.

Native checked flush synchronizes newly written loose object files or the active packed segment, plus graph files. It then synchronizes deletion pointers, live pointers, and the atomically replaced MANIFEST in dependency order. Unix builds synchronize affected directory entries. The reference engine also synchronizes its AOF and containing directory on POSIX. A dedicated Rayon pool defaults to at most eight storage workers. NEDB_FSYNC_THREADS accepts 1 through 32. The immutable-file queues retain up to 32,768 paths each and synchronize additional paths inline at capacity. Persistent formats are unchanged.

## Current-state SQL, disk and verification

Three isolated trials per dataset size used the retained native build and SQLite under both profiles. The comparison below uses median p50 latency in microseconds, except for load throughput. Complete p50, p95, p99, phase throughput, latency samples where available, process RSS and logical file lengths are in the archive.

| Orders | Profile | Engine | Load, rows/s | Point, µs | Three-table detail, µs | Current revenue, µs | Historical revenue, µs | Update with history, µs | Logical MiB | Verify, ms |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 500 | durable | nedb | 2,942 | 15.8 | 97.3 | 1,068.7 | 37.4 | 2,576.2 | 0.606 | 13.64 |
| 500 | durable | sqlite | 256,852 | 2.5 | 5.4 | 37.9 | 256.7 | 681.6 | 1.403 | — |
| 500 | relaxed | nedb | 31,942 | 9.6 | 75.6 | 973.6 | 47.8 | 40.0 | 0.606 | 4.32 |
| 500 | relaxed | sqlite | 254,102 | 2.5 | 5.4 | 36.7 | 195.0 | 69.2 | 1.403 | — |
| 2,500 | durable | nedb | 2,799 | 17.2 | 104.9 | 5,939.6 | 176.9 | 2,455.4 | 2.797 | 17.37 |
| 2,500 | durable | sqlite | 312,807 | 2.8 | 6.0 | 233.4 | 1,229.6 | 524.3 | 3.167 | — |
| 2,500 | relaxed | nedb | 27,846 | 11.1 | 79.9 | 4,588.4 | 119.2 | 46.1 | 2.797 | 15.76 |
| 2,500 | relaxed | sqlite | 566,934 | 2.8 | 6.2 | 225.4 | 1,074.2 | 22.3 | 3.167 | — |

Historical rows in this matrix use the original general SQL harness. The dedicated first-use table above uses a stronger SQLite rewrite for this fixture. Matching NEDB’s older loose-object flush with the new strict flush would mix different acknowledgments. The historical comparison stays in the prior report. The single-trial external comparison uses disposable PostgreSQL, Redis and MongoDB services alongside SQLite and the NEDB HTTP daemon. The daemon exposes no explicit durable acknowledgment.

## Validation and release

All eight hosted CI jobs passed on the retained runtime. [Retained runtime CI](https://github.com/aiassistsecure/nedb/actions/runs/47170509782)

The full Rust run passed 828 tests with three default-ignored diagnostics. All seven native checkpoint tests, seven Python/Rust parity tests, three Python durability tests and eight upgrade, rollback and crash-recovery cases passed. The archived baseline evidence includes separate runs of all three optional diagnostics. A Linux test substitutes a writable device that rejects fsync and verifies the MANIFEST retains its prior contents. Restoring the object allows retry and hash verification. A separate test verifies the Python POSIX directory sync error reaches the caller.

CI previously timed out waiting for a checkpoint timestamp to change despite two successful saves at the same sequence. The regression observes the file identity and the bytes from the same descriptor. A deterministic replacement with equal timestamps exercises it. [Checkpoint fix CI](https://github.com/aiassistsecure/nedb/actions/runs/47167549257)

Release promotion remains on hold. The Python and Rust valid-time upper-bound conventions differ. Older tombstones may lack links to earlier deletion eras. Physical power loss and sustained production-scale operation remain untested. SQLite leads on the first query and several current-state and durable-write workloads. All fixtures are synthetic.

Suggested release notes. Historical grouped SQL uses a bounded reconstruction of verified records. Durable native flushes synchronize independent storage writes in parallel and report failures through the checked APIs. The native checkpoint test detects replacements when filesystem timestamps repeat.

## Reproduction

Use optimized native builds and a writable ext4 benchmark directory. Run each command separately on the same idle runner. Alternate variants. Each first-use invocation creates a fresh store. The early performance archive used the default temporary directory and supplies no physical-storage durability comparison.

```sh
export TMPDIR=/path/on/ext4/nedb-bench
mkdir -p "$TMPDIR"
export NEDB_FLUSH_MS=off NEDB_DAG_V3=false NITRO_NEDB_HYDRATION=false
export RAYON_NUM_THREADS=8 NEDB_FSYNC_THREADS=8
taskset -c 0-7 python bench/covering_aggregate.py --engine nedb --profile durable --orders 2500 --operations 12 --skip-reopen-indexes --revision "$(git rev-parse HEAD)" --json first.json
taskset -c 0-7 python bench/covering_aggregate.py --engine sqlite-indexed --profile durable --orders 2500 --operations 12 --skip-reopen-indexes --revision sqlite --json sqlite.json
NEDB_FSYNC_THREADS=1 taskset -c 0-7 python bench/fsync_batch.py --revision "$(git rev-parse HEAD)" --json one.json
NEDB_FSYNC_THREADS=8 taskset -c 0-7 python bench/fsync_batch.py --revision "$(git rev-parse HEAD)" --json eight.json
NEDB_FLUSH_MS=1000 taskset -c 0-7 python bench/compare.py --engines nedb,sqlite --require nedb,sqlite --orders 2500 --ops 80 --legacy-refund-warmup --json matrix.json
```

[Raw ext4 measurements and test logs](fsync-evidence.tar.gz) · [Earlier historical-index benchmarks](OVERDRIVE.md) · [Engineering evidence board](BOARD.md)
