#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Measure a single writer's durable batches and check each version after reopen."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import tempfile
import time

from compare import _pct
from nedb import _native


def distribution(samples):
    return {
        "samples_ms": samples,
        "p50_ms": statistics.median(samples),
        "p95_ms": _pct(samples, 95),
        "p99_ms": _pct(samples, 99),
    }


def run(root, batches, size):
    db = _native.NedbCore.open(str(root))
    writes, flushes, commits, cutoffs = [], [], [], []
    for epoch in range(batches):
        start = time.perf_counter_ns()
        for i in range(size):
            data = {"epoch": epoch, "cents": 100 * i + epoch}
            db.put("tickets", str(i), json.dumps(data))
        boundary = time.perf_counter_ns()
        db.flush()
        done = time.perf_counter_ns()
        writes.append((boundary - start) / 1e6)
        flushes.append((done - boundary) / 1e6)
        commits.append((done - start) / 1e6)
        cutoffs.append(db.seq() - 1)
    del db

    db = _native.NedbCore.open(str(root))
    digest = hashlib.sha256()
    for epoch, cutoff in enumerate(cutoffs):
        for i in range(size):
            row = json.loads(db.get("tickets", str(i), cutoff))
            if (row["epoch"], row["cents"]) != (epoch, 100 * i + epoch):
                raise AssertionError((epoch, i, row))
            digest.update(f"{epoch},{i},{row['cents']}\n".encode())
    if not db.verify():
        raise AssertionError("verification failed after reopen")
    del db
    return {
        "writes": distribution(writes),
        "flush": distribution(flushes),
        "commit": distribution(commits),
        "rows_per_s": 1000 * batches * size / sum(commits),
        "digest": digest.hexdigest(),
        "comparisons": batches * size,
        "verification": True,
        "logical_file_bytes": sum(f.stat().st_size for f in root.rglob("*") if f.is_file()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", type=int, default=24)
    parser.add_argument("--batch-size", type=int, default=96)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--json", type=Path, required=True)
    args = parser.parse_args()
    if args.batches < 1 or args.batch_size < 1:
        parser.error("both workload sizes must be positive")
    result = {
        "revision": args.revision,
        "batches": args.batches,
        "batch_size": args.batch_size,
        "fsync_threads": os.getenv("NEDB_FSYNC_THREADS"),
        "compute_threads": os.getenv("RAYON_NUM_THREADS"),
        "flush_contract": getattr(_native, "FSYNC_CONTRACT", "legacy-unspecified"),
        "ticker": os.getenv("NEDB_FLUSH_MS"),
    }
    try:
        with tempfile.TemporaryDirectory() as temp:
            result.update(run(Path(temp), args.batches, args.batch_size))
        result["verdict"] = "PASS"
    except Exception as exc:
        result.update(verdict="FAIL" if isinstance(exc, AssertionError) else "INVALID", error=repr(exc))
        raise
    finally:
        args.json.write_text(json.dumps(result, indent=2) + "\n")
