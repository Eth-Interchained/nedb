# NEDB 30.10.90 — Major Upgrade Proposal: the Upcycle Release

**Status:** proposed for merge to `master`; on merge, release **30.10.90**
is cut from the merged tree.
**Scope:** five engine upgrades, built as five slice PRs (#28–#32, all
merged), plus this release PR, which aligns every version stamp to
30.10.90 and records the upgrade in full.
**Invariants preserved:** the BLAKE2b hash chain is untouched; no write
path bypasses the chain; the on-disk store format is unchanged; AS-OF /
bi-temporal semantics are unchanged; boot hydration remains fail-closed.

---

## Why this is a major release

Until now the engine could only do one thing at a time: a batch was one
serialized pass, hydration verified and loaded serially at boot, and —
the sharpest edge — every call through the Python binding held the GIL
for its entire duration, so one large write froze every reader in the
process. 30.10.90 removes those ceilings in five moves: the bulk writer
moves into the core, reads and writes travel separate lanes, batch
commits parallelize internally, hydration verifies and loads in
parallel, and hash verification gains an optional GPU backend. Nothing
about what NEDB *guarantees* changes; everything about how fast it can
move does.

## The five slices

### 1. The writer, in-core — PR #28 (merge `0f671da`)

The standalone `nedb-writer` bulk-ingest discipline (CSV + mapping TOML
→ deterministic ids → batched commits) is now part of the engine
itself, implemented identically in both cores:

- Rust: `nedb_engine::ingest` — `Db::ingest_csv` / `ingest_csv_text`
  over `Db::put_batch`; `NedbCore.ingest_csv` in the Python binding.
- Python: `nedb.ingest` — `ingest_csv` / `ingest_csv_text` /
  `IngestError` over `NEDB.tx`.
- Same mapping semantics in both: type conversions, empty-cell rules,
  deterministic ids (id column or key-join derived), 8192-row chunk
  commits, idempotent re-runs.

**Evidence:** acceptance dumps from the in-core path are byte-identical
to the standalone writer's on the reference ingest set (clients 3/3,
appointments 24/24, regenerated from the rehearsal store with the
planner's own serializer).

### 2. GPU verify for hydration — PR #29 (merge `03f6ce9`)

Hash verification — the standout wide-batch workload at boot — gains an
optional GPU backend behind a detection seam:

- `rust/nedb-v2/src/verify.rs` + `verify/gpu.rs`: an OpenCL backend,
  dynamically loaded (`libloading` / ctypes) — zero link-time
  dependency. OpenCL was chosen because BLAKE2b needs native 64-bit
  arithmetic; the kernel is a faithful RFC 7693 port, bit-identical by
  construction (parameter word pinned by test).
- Selection (`NEDB_VERIFY_BACKEND` = auto/cpu/gpu) resolves at open
  into a report — requested / active / fell_back / detail — with
  identical fields in the Rust core, the Python core, and the binding.
  Detection walks library → platform → GPU device → kernel build; any
  failure falls back to CPU silently. A mid-batch device failure
  finishes the batch on CPU; items over 4 MiB split to CPU inside the
  GPU backend.
- The Cargo feature `gpu-verify` is **off by default**.

**Proven:** the detection seam, selection/reporting, and CPU-contract
verdict equivalence at block boundaries (0/1/127/128/129/256/4096,
plus tamper cases) in both cores; the full suite is green with the GPU
path unavailable.
**Unproven, stated plainly:** on-GPU kernel execution and any speedup —
the build/verification VM has no GPU (no `/dev/dri`; OpenCL loads but
reports zero platforms), so the kernel has never run on a device. First
step on a GPU host: a CPU-vs-GPU verdict comparison over a real store
batch.

### 3. Parallel batch internals — PR #30 (merge `b7e3c79`)

Object writes and id-index publishing inside `put_batch` already ran on
Rayon; this slice parallelizes the serial remainder — prev resolution
(id-index lookups, superseded-object reads, sorted-index removals), the
seq-index/causal-graph tail, grouped sorted-index inserts (new
`SortedIndexes::insert_batch`: one lock per (collection, field), input
order preserved so ORDER BY tie order is identical), and
`update_head_batch` (the whole batch chained under one head lock, the
recurrence and order unchanged — pinned by a regression test that
recomputes the recurrence independently). A batch still commits as
**exactly one sequence run**: parallelism inside the commit, never
across commits.

**Evidence (agent bench, throttled shared VM, indicative):** one
`put_batch` of 20,000 small documents, median of 3 — fresh/indexed/
in-memory 1972 ms → 801 ms; overwrite/indexed 2306 ms → 1225 ms;
fresh/no-index/disk 5423 ms → 2898 ms (≈1.9–2.5×).

**Python core: deliberately unchanged, by measurement.** The Python
transaction path seals each op as `blake2b(hₙ₋₁ ‖ canon(body))` with
sequence assignment inside `OpLog.append`, and `apply_op` must fold in
sequence order (the MVCC ascending-version invariant). A profile of
5,000 puts (1,687 ms) puts ~68% of put time inside the seal's
canonicalization and ~17% in `apply_op` — no per-document stage is
safely parallelizable, and the sequencer is single-writer by contract.

### 4. Parallel hydration — PR #31 (merge `f7e1139`)

Boot hydration — verify + load of every live object — now fans out
over Rayon behind the existing `load_live` callback in
`IdIndex::hydrate`; `load_pointers` leaf reads fan out identically with
the merge kept serial in walk order, so the published snapshot is
byte-identical to the serial build's. Fail-closed is unchanged and
proven: hydration still refuses the boot when a live object cannot be
verified or a live pointer is empty. The `load_live` callback is the
verify-backend seam slice 2's GPU verifier plugs into — hydration owns
scheduling; per-object read+verify lives behind the callback.

**Evidence (agent bench, 30,003 live small documents, checkpoint
deleted per open, idle machine; VM I/O noise ±50%):** verify+load stage
51–89 s serial → 12–33 s parallel; full hydration open 56–96 s →
17–37 s.

**Python core: deliberately unchanged, by measurement.** The portal
hydrate resolve is GIL-bound JSON parsing, not I/O: 20,001 keys resolve
in 8.22 s serial vs 8.12 s over 8 threads, full-open A/B medians 9.0 s
vs 9.4 s threaded. A threaded-resolve change was built, measured, and
reverted rather than forced; Python users get the win through the
native core changed here.

### 5. Two paths, same dir — PR #32 (merge `c4429aa`)

The duality slice. Finding first: the Rust `Db` core was already
two-lane internally — lock-free DashMap indexes, only a short head lock
at commit. The serialized lane was the **PyO3 binding**: zero
`allow_threads` tree-wide, so every `NedbCore` call held the GIL
end-to-end (measured pre-fix: one 16 MiB put held the GIL 19.2 s; the
main thread could not return from `time.sleep`). The fix runs every
engine-touching binding method in `py.allow_threads` on a cloned
`Arc<Db>`. Writes still serialize inside the engine; ordering, AS-OF,
and hydration are unchanged. The Python core's `DagBackend` holds no
lock and inherits the lanes (contract documented in the code); the v1
engine already had this shape via its Sequencer.

**Acceptance:** reads proceed during back-to-back 500-document write
batches — sequence advanced 1003 → 4503 inside the read window, maximum
read-round latency 19.9 ms against a shortest batch commit of ≥350 ms,
AS-OF pinned reads stable throughout, chain verify clean. From Python:
a read returned the committed value in 0.4 ms **during** a 36.7 s
write — and that test fails on the unmodified build on exactly that
check.

## Compatibility

- **Store format:** unchanged. Stores written by 16.19.0 open under
  30.10.90 with no migration; the checkpoint format is untouched
  (pinned by `test_native_hydration_checkpoint`).
- **APIs:** additive only. New: `ingest_csv` / `ingest_csv_text`
  (both cores + binding), `verify_backend()` reporting. No existing
  signature changes.
- **Semantics:** sequence assignment, hash-chain recurrence, AS-OF and
  bi-temporal reads, idempotency — all unchanged, all covered by the
  pre-existing suites, which pass unmodified.
- **Defaults:** `gpu-verify` off by default; CPU remains the default
  verification path on every platform.
- **Rollback:** reverting this release is a code-only downgrade — no
  data migration exists to unwind.

## Verification ledger (lead's own runs, 2026-12-01)

Every number below was reproduced by the reviewing lead, not relayed
from the slice reports:

| Slice | Check | Result |
|---|---|---|
| S1 | Rust `cargo test -p nedb-engine` | **800 passed, 0 failed** |
| S1 | Python `tests/test_ingest.py` | **20 passed, 0 failed** |
| S1 | Acceptance dumps vs standalone writer | **byte-identical** (3 + 24 records) |
| S5 | Rust engine lib suite | **681 passed, 0 failed** |
| S5 | Verify tests, default / `gpu-verify` features | **5/5, 7/7** |
| S5 | Python `tests/test_verify_backend.py` | **all passed** |
| S3 | Rust `cargo test -p nedb-engine` | **797 passed, 0 failed** |
| S4 | Rust engine lib suite (incl. all hydration tests) | **676 passed, 0 failed** |
| S2 | Python `tests/test_dag_two_paths.py` | **7 passed, 0 failed** |
| S2 | Python `test_concurrent` / `test_tx` | **15/15, 17/17** |
| S2 | Rust `cargo test -p nedb-engine` | **green** (see note) |

Notes, for the record:

- S2's Rust two-paths test initially tripped its own anti-vacuity
  guard on the lead's idle verification box: with 256-byte payloads an
  in-memory 500-document batch commits in ~30 ms, under the test's
  50 ms discrimination floor, so the test refused to certify a
  measurement it could not discriminate. Every substantive assertion
  (overlap, AS-OF stability, chain verify) passed before the guard.
  The scenario payload was raised to 4 KiB — the floor and the latency
  bound are unchanged — and the test passes. The repair is a separate,
  disclosed commit on the slice branch.
- `tests/test_dag.py` requires a spawned `nedbd` binary and was not
  run in the verification environment (daemon-gated, unchanged by
  these slices).
- S4's Python portal (17/17) and checkpoint (6/6) counts are from the
  slice's own runs; the lead reproduced its Rust suite and diff.

## Release mechanics

This PR aligns all version stamps from 16.19.0 to **30.10.90** (the
established version-align pattern: root and client `package.json` /
`pyproject.toml`, `python/nedb/__init__.py`, the Rust workspace and
crate manifests including path-dependency pins). On merge, the release
is cut as tag `v30.10.90` with a GitHub Release carrying these notes;
the tag drives the established multi-platform build (GitHub Actions
Linux/Windows + Codemagic macOS → PyPI / npm) per `docs/RELEASE.md`.

© INTERCHAINED LLC
