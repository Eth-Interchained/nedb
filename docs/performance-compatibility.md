# Performance candidate compatibility

The upgrade probe opens a prior-build fixture with the candidate in a separate process. It then reopens candidate-written state with the prior build. The synthetic fixture models an appointment book, clients, settled and refunded sales, and payment records. The probe exercises a plaintext loose-object store and an encrypted packed-segment store.

## Reproduce

Build and install the baseline commit `5e05c0d` and the proposed candidate in separate Python import roots. Each root must contain the full `nedb` Python package with its compiled PyO3 extension. Then run:

```bash
python tests/test_performance_upgrade.py \
  --baseline /path/to/baseline/site-packages \
  --candidate /path/to/candidate/site-packages
```

The probe prints the SHA-256 of both extensions and exits `2` with INVALID when the artifacts are identical or missing. It checks the same ordered SQL and NQL answers, historical point reads, deletion boundaries, native method signatures, native verification, head, sequence, and tip on both builds. The cutoff uses an older appointment version and a refund that is still a settled sale in history. The candidate publishes a live hydration checkpoint, writes a multi-row checkout import, recreates a previously deleted appointment, calls `flush()`, and exits using `os._exit()`. Subsequent processes test both builds and recover from a deliberately torn derived checkpoint.

## Validation scope

| Check | Integrated native build | Covered layouts |
|---|---|---|
| Upgrade and exact API, query, and hash parity | PASS | Loose and encrypted packed |
| Reopen after durable flush and abrupt process exit | PASS | Loose and encrypted packed |
| Baseline executable reads candidate data and checkpoints | PASS | Loose and encrypted packed |
| Torn checkpoint falls back to canonical data | PASS | Loose and encrypted packed |

The integrated native extension tested has SHA-256 `bfeb93529c3ec2207ea20e77688e25f8e6c66944527260de9100f3c03dd36c01`. The prior `5e05c0d` extension has SHA-256 `4edd49c54f1e5d40eacf8ee7eb3dd7b2ba2c2f3fb5d1ca554d9c23ec9bd5e965`. All eight check and layout combinations passed on both the initial prototype and the integrated build. This probe tests native embedded process recovery after a completed flush. Power-loss durability, interrupted flush, old releases before `5e05c0d`, portal mode, and Python AOF replay require separate evidence. The production OpenSalon store is outside the fixture and probe scope.

## Upgrade and rollback procedure

1. Stop writers and flush the existing engine. Keep an offline copy of the entire data directory, including any packed segments, manifest, graveyard, and checkpoints. Preserve the store's directory basename and its existing key configuration so encrypted copies derive the correct key.
2. Open a copy using the candidate with the existing engine flags. Verify it and compare representative exact current and historical results against the previous build. Keep the pre-upgrade copy until both directions pass the compatibility check.
3. For a code-only rollback, stop the candidate and its writers, flush, and take a second offline copy that includes all post-upgrade writes. Open that copy with the previous build and verify the current and historical reads before switching binaries.
4. If checkpoint loading is the fault, stop the affected process and set aside the isolated copy's live hydration checkpoint. Reopen the copy and let the engine reconstruct the cache from canonical material. Avoid using compaction as a recovery measure because it can prune superseded objects.
5. If verification or query parity fails, retain both copies and hold promotion or rollback pending diagnosis. Restoring the pre-upgrade copy rolls back data as well as code. Reconcile post-upgrade writes before making that decision.
