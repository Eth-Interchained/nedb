# Historical SQL and reopen performance

The measurements below cover the earlier loose-object flush implementation. The ext4 measurements and release assessment for the stronger flush implementation are in [Durable commits and first use](DURABLE.md).

The 2,500-order durable-profile revenue query reached **0.126 ms warm p50**, compared with **6.54 ms** on the previous engine. The unchanged comparison harness measured **51.35× raw** and **50.70× SQLite-normalized** improvement over three paired trials. SQLite measured 1.03 ms on that harness. A separate, faster indexed SQLite rewrite is included below.

## First query after reopen

Five trials per configuration used identical synthetic orders, historical cutoffs, process affinity and logical mutations. “Bare reopen” means opening the database and immediately running the first query. The second scenario includes the existing application's four explicit secondary index registrations in the open time. Elapsed times include SQL parsing and delivery of verified results to the Python benchmark client. The filesystem page cache was warm. Each first query used a new engine handle. Physical device cold-start latency remains unmeasured.

### Bare reopen at 2,500 orders

| Engine | First query, ms | Close + reopen + first query, ms | Warm p50, ms | New cutoff after write p50, ms | RSS change, MiB |
|---|---:|---:|---:|---:|---:|
| Serial covering build | 30.479 | 34.341 | 0.114 | 0.198 | 0.516 |
| Shared budget and Rayon, 8 workers | 8.112 | 11.120 | 0.127 | 0.188 | 1.418 |
| Indexed SQLite rewrite | 0.583 | 1.876 | 0.334 | 0.343 | 0.207 |

### Reopen with secondary index registration at 2,500 orders

| Engine | First query, ms | Close + reopen + first query, ms | Warm p50, ms | New cutoff after write p50, ms | RSS change, MiB |
|---|---:|---:|---:|---:|---:|
| Serial covering build | 25.159 | 145.609 | 0.115 | 0.185 | 0.664 |
| Shared budget and Rayon, 8 workers | 9.688 | 137.376 | 0.156 | 0.199 | 1.398 |
| Indexed SQLite rewrite | 0.709 | 1.858 | 0.334 | 0.332 | 0.207 |

The median paired first-use speedups over serial were 3.76× raw and 3.89× SQLite-normalized on bare reopen. With index registration they were 2.61× raw and 2.64× normalized. Normalization divides the NEDB first-use speedup by the ratio of the paired SQLite first-query times. Both measured SQL queries returned the full group result. SQLite remains faster on first use in both scenarios.

### Larger fact table

| Engine | First query, ms | Close + reopen + first query, ms | Warm p50, ms | New cutoff after write p50, ms | RSS change, MiB |
|---|---:|---:|---:|---:|---:|
| Serial covering build | 185.496 | 197.001 | 109.264 | 110.325 | 0.660 |
| Shared budget and Rayon, 8 workers | 30.446 | 44.259 | 0.721 | 0.828 | 6.289 |
| Indexed SQLite rewrite | 2.099 | 3.476 | 1.580 | 1.673 | 0.207 |

The 10,000-order experiment exposed a discontinuity in the earlier 4 MiB per-table allocation rule. The per-table candidate took 112.14 ms warm in three trials once it fell back to ordinary execution. Sharing the same 16 MiB total allowance made that table eligible. The scale test used three trials on the final engine. Larger inventories or denser histories can still exhaust the allowance.

The earlier serial run on four CPUs measured 30.02 ms for first use and 0.103 ms warm at 2,500 orders. The first Rayon implementation then demonstrated parallel cold construction. A single-pass shard walk removed an extra serial inventory step. Four- and eight-worker measurements for these intermediate revisions are included in the raw records. The final table compares the earlier serial design and the released-for-review code on the same eight CPUs.

## What the engine does

* Historical field indexes retain candidate IDs for prior values. Reads resolve visibility through published live and graveyard pointers. Filtered reads recheck each visible version at the requested sequence. The Python reference rebuilds missing historical state from its retained operation log on pre-checkpoint queries.
* A historical fact table can join a dimension's document ID and group by its text or null column. The execution path covers a qualified group column followed by SUM, AVG or COUNT(*), with an optional fact-side text equality. The two relations may use independent cutoffs. Unfiltered scans remain proportional to fact IDs. A filtered warm query walks IDs that held the selected value and resolves the visible projected cells by binary search. It recomputes each group on every call.
* The first eligible query builds projected columns from reachable hashed objects. Rayon distributes pointer shards and independent document histories. Each document's chain is read in sequence. The sorted merge preserves first-seen group order and numeric accumulation order. Small mutation sets use the calling thread. WebAssembly uses sequential iterators.
* An open database holds at most four projected table/field selections sharing one 16 MiB accounting allowance. Transient pointer inventories have a separate bound. The accounting estimates projected storage. RSS also includes allocator space, scratch buffers and thread stacks. A 256-event per-collection publication journal identifies changed IDs. A reader rechecks journal stamps before publication and after evaluation. Missed events trigger rebuilding. Unsupported clauses, incompatible types, oversized selections and contention use the ordinary SQL executor. Shared-directory opens and packed compaction bypass the projection.
* A new tombstone can point to the prior published tombstone for its document. This retains earlier deletion and recreation eras through reopen. The ordinary previous-version link and the existing on-disk formats remain readable. Legacy tombstones lacking the additional link cannot prove the publication of earlier orphaned eras. Recovery does not invent that provenance.

## Resource cost and comparison limits

The new execution plan writes no projection file. In the 40-refund 2,500-order serial experiment the final logical store grew by 11,840 bytes versus 11,839 bytes previously. These figures include retained versions and pointers. Physical device write amplification was not instrumented.

The paired first-use table reports process RSS immediately before and after the query. Allocator reuse and thread stacks affect the delta. The raw samples also include peak process RSS, write p50/p95/p99, file footprints, open and index-registration time, verification time and digests for every checked result sequence.

SQLite used WAL with FULL or NORMAL synchronization. NEDB durable mode called flush after each logical commit. At that revision loose-object flush did not fsync every object file. These profiles establish the requested acknowledgment behavior of each engine. The test did not simulate a power failure. The external-engine run covers PostgreSQL 16.2, Redis 6.2.14 and MongoDB 7.0.15 on disposable local services. The HTTP daemon's durable profile is unavailable.

The baseline comparison preserves its historical five-refund warm-up in both revisions. The dedicated first-use test makes one initial refund and then queries fresh, distinct cutoffs after further refunds. Every answer is compared with independently computed Python city totals. The indexed SQLite control relaxes no workload semantics. Its two branches combine current paid orders and the earliest qualifying historical version. All fixture orders exist before the initial marker and their customer IDs remain fixed.

## Reproduction

Use matching Python versions and optimized native wheels built separately from the selected repository trees. Run sequentially on an otherwise idle runner. The paired trials used 2,500 orders and five fresh processes per variant, with affinity to CPUs 0 through 7. Set RAYON_NUM_THREADS to 4 or 8. Omit --skip-reopen-indexes to measure the index-registration scenario.

```sh
RAYON_NUM_THREADS=8 taskset -c 0-7 python bench/covering_aggregate.py --engine nedb --profile durable --orders 2500 --operations 12 --skip-reopen-indexes --revision "$(git rev-parse HEAD)" --json nedb.json
taskset -c 0-7 python bench/covering_aggregate.py --engine sqlite-indexed --profile durable --orders 2500 --operations 12 --skip-reopen-indexes --revision sqlite --json sqlite.json
python bench/compare.py --engines nedb,sqlite --require nedb,sqlite --orders 2500 --ops 80 --legacy-refund-warmup --json orders.json
python bench/temporal_workloads.py --engine nedb --commit "$(git rev-parse HEAD)" --profile relaxed --appointments 2500 --versions 5 --ops 32 --json temporal.json
```

For the six-engine run, supply PG_DSN, REDIS_URL, MONGO_URL and NEDBD_BIN. Use --engines nedb,nedbd,sqlite,postgres,redis,mongo and omit --legacy-refund-warmup. Every data source in this engagement was synthetic.

## Release assessment

The measured historical query beats both SQLite controls once warm. On bare reopen it still reads thousands of authoritative loose pointers and objects. SQLite completes its indexed first query in under 1 ms here. The final durable current-state revenue query takes 5.20 ms versus 0.23 ms for SQLite. The full matrix includes neutral results and regressions across small point lookups, other joins and relaxed writes. A sustained production-scale soak, full power-loss testing and a whole-engine SQLite win remain outstanding.

The Python reference supports the covered grouped join with text foreign keys and a text or null dimension group. Rust handles additional SQL shapes and dynamic types. For a fact at its exact valid-time upper boundary the historical implementations already differ. Python documents an inclusive upper bound while Rust uses a half-open interval. Choosing one public behavior requires a compatibility decision. No live customer stores were used.

**Release verdict — HOLD.** The candidate is available for review. The performance observations apply to the named workloads. The unresolved compatibility decisions and the remaining cold and current-state deficits prevent a comprehensive release-readiness claim.

### Proposed release notes

Historical SQL can now filter earlier values, resolve primary-key joins and compute grouped aggregates using bounded, rebuildable projections. Cold construction uses Rayon on native platforms. Python and Rust now agree on the covered grouped historical join and newly recorded deletion/recreation histories. Warm checkpoint loading reuses validated derived state.

[Full workload matrix](MATRIX.md) · [Validation and workstream board](BOARD.md) · [Raw measurements and logs](evidence.tar.gz)
