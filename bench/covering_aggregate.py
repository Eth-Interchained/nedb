#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Time first use, warm reads and never-before-queried cutoffs in separate processes.

Install the revision of nedb-engine to measure, then run this file with the
same orders, seed, profile and operations for each engine. Comparisons use
the unchanged revenue query in compare.py. sqlite-indexed additionally tests
a predicate-first rewrite on the same SQLite schema, indexes and data.
"""
import argparse
import hashlib
import json
import os
import platform
import resource
import sqlite3
import statistics
import time
from pathlib import Path

from compare import Dataset, NedbAdapter, SqliteAdapter, NEDB_INDEXES, _pct


class IndexedSqlite(SqliteAdapter):
    def revenue_by_city_as_of(self, marker):
        # Keep paid head rows without a superseding change after the cutoff,
        # plus the first historical version after it. The fixture's orders
        # all exist at the initial marker and customer_id never changes.
        rows = self.conn.execute("""
            WITH paid(customer_id, total) AS (
                SELECT o.customer_id, o.total FROM orders o WHERE o.status = 'paid'
                  AND NOT EXISTS (SELECT 1 FROM order_history h
                                  WHERE h.order_id = o.id AND h.valid_to > :m)
                UNION ALL
                SELECT h.customer_id, h.total FROM order_history h
                WHERE h.status = 'paid' AND h.valid_to > :m
                  AND NOT EXISTS (SELECT 1 FROM order_history x WHERE x.order_id = h.order_id
                                  AND x.valid_to > :m AND x.valid_to < h.valid_to)
            )
            SELECT c.city, SUM(p.total) FROM paid p JOIN customers c ON c.id = p.customer_id
            GROUP BY c.city
        """, {"m": marker})
        return dict(rows)


def rss():
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024


def timed(fn):
    start = time.perf_counter_ns()
    value = fn()
    return value, (time.perf_counter_ns() - start) / 1e6


def distribution(samples):
    return {"samples_ms": samples, "p50_ms": statistics.median(samples),
            "p95_ms": _pct(samples, 95), "p99_ms": _pct(samples, 99),
            "ops_per_s": 1000 * len(samples) / sum(samples)}


def run(args):
    ds = Dataset(args.orders)
    paid = [order for order in ds.orders if order["status"] == "paid"]
    if len(paid) < args.operations + 1:
        raise ValueError("not enough paid orders for distinct mutations")
    adapter = {"nedb": NedbAdapter, "sqlite": SqliteAdapter,
               "sqlite-indexed": IndexedSqlite}[args.engine]()
    adapter.setup(args.profile)
    try:
        _, load_ms = timed(lambda: adapter.load(ds, 250))
        frozen = adapter.mark()
        expected = ds.revenue_by_city(ds.orders)
        initial = dict(expected)
        def refund(order):
            adapter.refund_with_history(order["id"])
            order["status"] = "refunded"
            return ds.revenue_by_city(ds.orders)
        expected = refund(paid[0])
        size_before = adapter.footprint()
        def reopen():
            if isinstance(adapter, NedbAdapter):
                adapter.db = None
                adapter.db = adapter.core.open(adapter.dir)
                if not args.skip_reopen_indexes:
                    for coll, field in NEDB_INDEXES:
                        adapter.db.create_index(coll, field, "eq")
            else:
                adapter.conn.close()
                adapter.conn = sqlite3.connect(adapter.path, isolation_level="DEFERRED")
                adapter.conn.execute("PRAGMA synchronous=" + ("FULL" if args.profile == "durable" else "NORMAL"))
        _, open_ms = timed(reopen)
        rss_before = rss()
        checks = []
        def check(marker, want):
            got, ms = timed(lambda: adapter.revenue_by_city_as_of(marker))
            if got != want:
                raise AssertionError((marker, want, got))
            checks.append(got)
            return ms
        first = check(frozen, initial)
        rss_after = rss()
        warm = [check(frozen, initial) for _ in range(args.operations)]
        fresh, frozen_after_writes, writes = [], [], []
        for order in paid[1:args.operations+1]:
            _, ms = timed(lambda: adapter.refund_with_history(order["id"]))
            writes.append(ms)
            order["status"] = "refunded"
            expected = ds.revenue_by_city(ds.orders)
            fresh.append(check(adapter.mark(), expected))
            frozen_after_writes.append(check(frozen, initial))
        digest = hashlib.sha256(json.dumps(checks, sort_keys=True).encode()).hexdigest()
        verify = adapter.verify()
        if verify is not None and not verify["ok"]:
            raise AssertionError(verify)
        return {"verdict":"PASS", "engine_version":adapter.version(), "load_ms":load_ms,
                "flush_contract":getattr(adapter, "flush_contract", adapter.durability[args.profile]),
                "reopen_and_index_ms":open_ms, "first_query_ms":first,
                "warm":distribution(warm), "fresh_after_write":distribution(fresh),
                "frozen_after_write":distribution(frozen_after_writes), "writes":distribution(writes),
                "rss_before_bytes":rss_before,"rss_after_first_bytes":rss_after,
                "maxrss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "storage_before_bytes":size_before,"storage_after_bytes":adapter.footprint(),
                "checks":len(checks),"oracle_digest":digest,"verify":verify}
    finally:
        adapter.teardown()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--engine", choices=("nedb","sqlite","sqlite-indexed"), required=True)
    p.add_argument("--profile", choices=("durable","relaxed"), required=True)
    p.add_argument("--orders", type=int, default=2500)
    p.add_argument("--operations", type=int, default=60)
    p.add_argument("--skip-reopen-indexes", action="store_true",
                   help="query a fresh native handle before requesting secondary indexes")
    p.add_argument("--revision", required=True)
    p.add_argument("--json", type=Path, required=True)
    args = p.parse_args()
    data = {**vars(args), "json":str(args.json), "python":platform.python_version(),
            "platform":platform.platform(), "rayon_threads":os.environ.get("RAYON_NUM_THREADS"),
            "fsync_threads":os.environ.get("NEDB_FSYNC_THREADS"),
            "affinity": sorted(os.sched_getaffinity(0))}
    try:
        data.update(run(args))
    except Exception as exc:
        data.update(verdict="FAIL" if isinstance(exc, AssertionError) else "INVALID", error=repr(exc))
        raise
    finally:
        args.json.write_text(json.dumps(data, indent=2) + "\n")
