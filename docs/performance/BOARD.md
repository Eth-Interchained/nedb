# Performance evidence board

The measurements below cover the earlier loose-object flush implementation. The ext4 measurements and release assessment for the stronger flush implementation are in [Durable commits and first use](DURABLE.md).

The initial engine is identified by 5e05c0d. The temporal and general SQL candidate is identified by febb982. The later hand-written covering executor, retained deletion eras, Rayon construction and final allowance are measured separately. Commit IDs in raw local records identify the original builds. The GitHub publication has matching Git trees. Terminal binary SHA-256 digests are included in the evidence archive.

| Workstream | Branch and local revision | Implementation and gate evidence | Remaining dependency |
|---|---|---|---|
| Chronos, temporal access | overdrive/chronos, integrated 94edcc2 | Historical postings narrow ordered candidate IDs. Exact historical results pass against the independent mutation corpus. | Old tombstones cannot establish all earlier deletion eras. |
| Vector, SQL | overdrive/vector, integrated c92065c | Joined rows share inputs. Grouping and reductions avoid reconstructing full rows. Existing SQL differential and streaming suites pass. | Current-state revenue and three-table detail still trail SQLite. |
| Atlas, recovery | overdrive/atlas, integrated 5f1d7d9 | Same-head native checkpoint reuse passes reopen, corruption and shutdown tests. | Long production-scale mixed runs and physical power-loss behavior remain unmeasured. |
| Sentinel, independent validation | overdrive/sentinel, integrated 7d3191b | Prior repeated recreation failed. The persisted tombstone link fixes newly recorded histories. The original independent test corpus passes on the final engine. | Python inclusive and Rust exclusive valid-time endpoints require a public contract decision. |
| Abacus, performance | overdrive/abacus, integrated febb982 and 742a033 | Three original trials per configuration retained. The full matrix includes losses and raw and normalized results. | External services have one final cross-engine trial. |
| Circuit, concurrency | overdrive/circuit, integrated 3e5bc52 | Concurrent historical readers retain the target snapshot. Read/write overlap gate uses the original discrimination thresholds with a calibrated writer. | Sustained multi-hour mixed workloads remain open. |
| Ledger, compatibility | overdrive/ledger, integrated 4a21dcc | Previously written loose and encrypted packed stores opened, verified and survived flush, abrupt exit and code rollback. | Old binaries cannot follow optional links introduced after those binaries were written. |
| Oracle, covering reads and integration | perf/temporal-sql-execution, b930498 | Grouped reads match the generic Rust evaluator, Python reference and independent benchmark oracle. Candidate-only Rayon tests compare one and four workers. Timed trials include eight workers. | Review workload coverage and storage guarantees before promotion. |

## Gate evidence

| Gate | Verdict and scope |
|---|---|
| Existing Rust regressions | PASS. The final library and integration invocation reports 825 passes and three ignored by default. All three optional targets were run separately. |
| New targeted regressions | PASS. Covering queries, independent cutoffs, nulls, sum/average/count, mutation journals, memory admission and publication ordering have executable tests. |
| Exact query results | PASS within the tested SQL grammar, cross-engine workloads and fixed datasets. Every performance trial validates its result. |
| Historical parity | PASS for numeric cutoffs, current and historical dimensions, mutations, repeated recreation on new histories and reopen. FAIL for whole-dialect parity at the known valid-time boundary. |
| Cryptographic verification | PASS on the fixtures. Both engines reject the independently altered historical data. Rust checks stored object hashes. Python also checks its append-only chain and deterministic replay. |
| Hash linkage and retention | PASS for newly published object and deletion links. Old stores can contain authentic detached records whose historical publication cannot be established. |
| Transaction consistency | PASS for the existing transaction suites, Python preconditions and tested concurrent mutation cases. |
| Crash and recovery | PASS for confirmed flush followed by abrupt process exit and for a torn derived checkpoint in both tested disk layouts. Physical power loss remains unmeasured. |
| Checkpoint and replay | PASS for the six native hydration tests, the pure-Python pre-checkpoint query and deterministic replay fixtures. |
| Concurrency | PASS for the calibrated Rust overlap test and concurrent historical/current queries. The earlier 28 ms writer fell below the required 50 ms floor and its measurement is INVALID. |
| Backward compatibility | PASS in eight upgrade, recovery and rollback checks against prior compiled code. Differences in valid-time endpoints and unlinked legacy eras block a blanket compatibility verdict. |
| Performance regression | PASS for valid observed speedups on covered historical analytics. FAIL for whole-engine SQLite competitiveness. The matrix retains slower current-state work and adverse per-workload ratios. |

The two optional portal fixture tests pass in both directions, including all 501 Rust-emitted present and absent entries read by Python. A hand-built fixture initially used BLAKE2b with a 32-byte output where this format specifies the first 32 bytes of BLAKE2b-512. That instrument is INVALID and its log is retained. The optional sealed-segment RSS diagnostic ran in separate legacy and portal processes over 180,000 entries with 600 successful reads per mode. A 30,000-entry smoke fixture produced no sealed portals and cannot support a mode comparison.

The isolated runner refused Unix-domain sockets during one local PostgreSQL harness setup. Hosted CI ran that harness with a real server. The final comparative PostgreSQL benchmark used an isolated local TCP service. Earlier invalid and failed runs are retained with their contemporaneous evidence.

[Performance report](OVERDRIVE.md) · [Workload matrix](MATRIX.md) · [Raw evidence](evidence.tar.gz)
