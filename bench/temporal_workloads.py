# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: MIT
"""Synthetic appointment history benchmark, one engine and configuration per process.

Run the same checkout of this harness against both native builds. Set PYTHONPATH
to the built Python package for each NEDB trial. Execute trials serially on the
same runner. Engine reopen retains the OS page cache. Cache preparation and
first query per shape are measured separately from repeated queries.

SQLite retains interval rows in its own transaction. NEDB retains native
versions. The two write paths' exact durability mechanisms are reported.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

from compare import BenchFailure, _pct


STYLISTS = {f"stylist-{i:02d}": f"Stylist {i:02d}" for i in range(16)}
SERVICES = {f"service-{i:02d}": f"Service {i:02d}" for i in range(8)}
FIELDS = ("slot", "station", "stylist", "service", "amount")
INDEX_FIELDS = ("slot", "station")
WARMUP_QUERIES = 2
PAGE_SIZE = 7
PAGE_OFFSET = 1


def appointment(index, revision):
    return {
        "id": f"appt-{index:08d}",
        "slot": 8 * index + revision % 8,
        "station": f"station-{index % 97:02d}",
        "stylist": f"stylist-{index % len(STYLISTS):02d}",
        "service": f"service-{index % len(SERVICES):02d}",
        "amount": 2600 + (index % 29) * 100 + revision,
    }


def visible_rows(size, revision, final=False):
    return [
        appointment(i, revision) for i in range(size + int(final))
        if not final or i % 13 != 0 or i == size
    ]


def statements(shape, source, id_field, point_index, station, lower):
    """Generate queries using only predictable, synthetic scalar values."""
    select = f"SELECT a.{id_field} AS appointment, a.slot, a.amount FROM {source}"
    order = f" ORDER BY a.slot, a.{id_field}"
    station_clause = f"a.station = '{station}'"
    range_clause = f"a.slot >= {lower} AND a.slot < {lower + 48}"
    if shape == "point":
        return f"{select} WHERE a.{id_field} = 'appt-{point_index:08d}'"
    if shape == "equality":
        return f"{select} WHERE {station_clause}{order}"
    if shape == "range":
        return f"{select} WHERE {range_clause}{order}"
    if shape == "pagination":
        return f"{select} WHERE {station_clause}{order} LIMIT {PAGE_SIZE} OFFSET {PAGE_OFFSET}"
    if shape == "scan":
        return f"{select}{order}"
    joined = (
        f"FROM {source} JOIN stylists t ON t.{id_field} = a.stylist "
        f"JOIN services s ON s.{id_field} = a.service"
    )
    if shape == "join":
        return (
            f"SELECT a.{id_field} AS appointment, t.name AS stylist_name, "
            f"s.name AS service_name {joined} WHERE {station_clause}{order}"
        )
    if shape == "aggregate":
        return (
            f"SELECT t.name AS stylist_name, SUM(a.amount) AS revenue, COUNT(*) AS visits "
            f"{joined} WHERE {station_clause} GROUP BY t.name ORDER BY t.name"
        )
    raise ValueError(f"unknown query shape: {shape}")


def expected(shape, snapshot, index, station, lower):
    if shape == "point":
        rows = [r for r in snapshot if r["id"] == f"appt-{index:08d}"]
    elif shape == "range":
        rows = [r for r in snapshot if lower <= r["slot"] < lower + 48]
    elif shape == "scan":
        rows = snapshot
    else:
        rows = [r for r in snapshot if r["station"] == station]
    rows = sorted(rows, key=lambda r: (r["slot"], r["id"]))
    if shape == "pagination":
        rows = rows[PAGE_OFFSET:PAGE_OFFSET + PAGE_SIZE]
    if shape == "join":
        return [
            {"appointment": row["id"], "stylist_name": STYLISTS[row["stylist"]],
             "service_name": SERVICES[row["service"]]}
            for row in rows
        ]
    if shape == "aggregate":
        groups = {}
        for row in rows:
            name = STYLISTS[row["stylist"]]
            group = groups.setdefault(name, {"stylist_name": name, "revenue": 0, "visits": 0})
            group["revenue"] += row["amount"]
            group["visits"] += 1
        return [groups[name] for name in sorted(groups)]
    return [
        {"appointment": row["id"], "slot": row["slot"], "amount": row["amount"]}
        for row in rows
    ]


class Native:
    id_field = "_id"
    verification = "NEDB content-addressed object verification"

    def __init__(self, path, profile):
        import nedb
        from nedb import _native

        self.path = path
        self.profile = profile
        self.version = nedb.__version__
        self.core = _native.NedbCore
        self.durability = (
            f"NEDB flush() per batch ({getattr(_native, 'FSYNC_CONTRACT', 'legacy-unspecified')})" if profile == "durable"
            else "NEDB periodic flushing, explicit flush before reopen"
        )
        self.reopen()

    def reopen(self):
        self.db = self.core.open(str(self.path))

    def close(self):
        self.db = None

    def put(self, coll, doc):
        payload = {k: v for k, v in doc.items() if k != "id"}
        self.db.put(coll, doc["id"], json.dumps(payload, separators=(",", ":")))

    def delete(self, key):
        self.db.delete("appointments", key)

    def commit(self):
        if self.profile == "durable":
            self.sync()

    def sync(self):
        self.db.flush()

    def mark(self):
        return self.db.seq() - 1

    def index(self):
        for field in INDEX_FIELDS:
            self.db.create_index("appointments", field, "ordered")

    def source(self, seq):
        if seq is None:
            return "appointments a"
        return f"appointments AS OF SYSTEM TIME {seq} a"

    def query(self, sql):
        return [json.loads(row) for row in self.db.query(sql)]

    def verify(self):
        return self.db.verify()


class SQLite:
    id_field = "id"
    verification = "SQLite integrity_check (structural)"

    def __init__(self, path, profile):
        self.path = path / "appointments.sqlite3"
        self.profile = profile
        self.version = sqlite3.sqlite_version
        self.durability = "SQLite WAL, synchronous=" + ("FULL" if profile == "durable" else "NORMAL")
        self.seq = 0
        self.reopen()
        self.db.executescript("""
            CREATE TABLE stylists (id TEXT PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE services (id TEXT PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE versions (
                id TEXT, slot INTEGER, station TEXT, stylist TEXT, service TEXT,
                amount INTEGER, start_seq INTEGER, end_seq INTEGER,
                PRIMARY KEY (id, start_seq)
            );
            CREATE UNIQUE INDEX current_appointment ON versions (id) WHERE end_seq IS NULL;
        """)

    def reopen(self):
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=" + ("FULL" if self.profile == "durable" else "NORMAL"))

    def close(self):
        self.db.close()

    def put(self, coll, doc):
        if coll != "appointments":
            self.db.execute(f"INSERT INTO {coll} VALUES (?, ?)", (doc["id"], doc["name"]))
            return
        self.delete(doc["id"])
        self.db.execute(
            "INSERT INTO versions VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
            (doc["id"], *(doc[field] for field in FIELDS), self.seq),
        )

    def delete(self, key):
        self.seq += 1
        self.db.execute("UPDATE versions SET end_seq=? WHERE id=? AND end_seq IS NULL", (self.seq, key))

    def commit(self):
        self.db.commit()

    sync = commit

    def mark(self):
        return self.seq

    def index(self):
        for field in INDEX_FIELDS:
            self.db.execute(f"CREATE INDEX IF NOT EXISTS versions_{field} ON versions ({field}, start_seq)")
        self.db.commit()

    def source(self, seq):
        if seq is None:
            return "(SELECT * FROM versions WHERE end_seq IS NULL) a"
        return f"(SELECT * FROM versions WHERE start_seq <= {seq} AND (end_seq > {seq} OR end_seq IS NULL)) a"

    def query(self, sql):
        return [dict(row) for row in self.db.execute(sql)]

    def verify(self):
        return [row[0] for row in self.db.execute("PRAGMA integrity_check")] == ["ok"]


def summarize(samples_ns):
    total = sum(samples_ns)
    return {
        "ops": len(samples_ns),
        "seconds": total / 1e9,
        "ops_per_s": len(samples_ns) * 1e9 / total if total else 0,
        "p50_us": _pct(samples_ns, 50) / 1000,
        "p95_us": _pct(samples_ns, 95) / 1000,
        "p99_us": _pct(samples_ns, 99) / 1000,
        "latencies_ns": samples_ns,
    }


def measure(fn, *args):
    start = time.perf_counter_ns()
    value = fn(*args)
    return time.perf_counter_ns() - start, value


def file_bytes(path):
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def process_rss():
    try:
        import resource
    except ImportError:
        return None
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw if sys.platform == "darwin" else raw * 1024


def write_batches(engine, rows, batch, write):
    samples = []
    for start in range(0, len(rows), batch):
        def run():
            for item in rows[start:start + batch]:
                write(item)
            engine.commit()
        ns, _ = measure(run)
        samples.append(ns)
    run = summarize(samples)
    run["rows"] = len(rows)
    run["rows_per_s"] = len(rows) / run["seconds"]
    return run


def check(actual, oracle, label):
    if actual != oracle:
        for i, (lrow, rrow) in enumerate(zip(actual, oracle)):
            if lrow != rrow:
                raise BenchFailure(f"{label} row {i}: {lrow!r} != {rrow!r}")
        raise BenchFailure(f"{label}: {len(actual)} rows, expected {len(oracle)}")


def run_workload(args, path, out):
    engine = {"nedb": Native, "sqlite": SQLite}[args.engine](path, args.profile)
    out.update(version=engine.version, durability=engine.durability)
    out["lifecycle"] = lifecycle = {}
    out["writes"] = writes = {}
    out["reads"] = reads = {}
    for coll, entries in (("stylists", STYLISTS), ("services", SERVICES)):
        for key, name in entries.items():
            engine.put(coll, {"id": key, "name": name})
        engine.commit()

    cut_revision = args.versions // 2 - 1
    cutoff = None
    for revision in range(args.versions):
        rows = visible_rows(args.appointments, revision)
        writes[f"revision_{revision}"] = write_batches(
            engine, rows, args.batch, lambda row: engine.put("appointments", row))
        if revision == cut_revision:
            cutoff = engine.mark()
    deleted = [f"appt-{i:08d}" for i in range(0, args.appointments, 13)]
    writes["delete"] = write_batches(engine, deleted, args.batch, engine.delete)
    engine.put("appointments", appointment(args.appointments, args.versions - 1))
    engine.commit()
    lifecycle["flush_ns"], _ = measure(engine.sync)
    lifecycle["close_ns"], _ = measure(engine.close)
    lifecycle["reopen_ns"], _ = measure(engine.reopen)
    if args.indexed:
        lifecycle["index_registration_ns"], _ = measure(engine.index)
    lifecycle["history_cutoff"] = cutoff

    predictions = hashlib.sha256()
    for kind, target, snapshot in (
        ("as_of", cutoff, visible_rows(args.appointments, cut_revision)),
        ("head", None, visible_rows(args.appointments, args.versions - 1, final=True)),
    ):
        for shape in ("equality", "range", "point", "join", "aggregate", "pagination", "scan"):
            label = f"{kind}_{shape}"
            samples = []
            reads[label] = phase = {"latencies_ns": samples, "verdict": "INVALID"}
            repeats = max(3, args.ops // 8) if shape == "scan" else args.ops
            for ordinal in range(repeats + WARMUP_QUERIES + 1):
                index = (13 + 131 * ordinal) % (args.appointments + 1)
                station = f"station-{index % 97:02d}"
                lower = 8 * index
                oracle = expected(shape, snapshot, index, station, lower)
                sql = statements(shape, engine.source(target), engine.id_field, index, station, lower)
                latency, actual = measure(engine.query, sql)
                if ordinal == 0:
                    phase["first_ns"] = latency
                elif ordinal > WARMUP_QUERIES:
                    samples.append(latency)
                try:
                    check(actual, oracle, f"{label}[{ordinal}]")
                except BenchFailure:
                    phase["verdict"] = "FAIL"
                    raise
                predictions.update(json.dumps(actual, sort_keys=True, separators=(",", ":")).encode())
            phase.update(summarize(samples), verdict="PASS")
    out["answer_digest"] = predictions.hexdigest()
    lifecycle["verify_ns"], verified = measure(engine.verify)
    out["integrity"] = {"verdict": "PASS" if verified else "FAIL", "method": engine.verification}
    if not verified:
        raise BenchFailure("verification failed")
    lifecycle["open_store_bytes"] = file_bytes(path)
    engine.close()
    lifecycle["closed_store_bytes"] = file_bytes(path)
    out["peak_process_rss_bytes"] = process_rss()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", required=True, choices=("nedb", "sqlite"))
    parser.add_argument("--commit", required=True, help="Engine build identifier for provenance")
    parser.add_argument("--profile", required=True, choices=("durable", "relaxed"))
    parser.add_argument("--indexed", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--appointments", type=int, default=2500)
    parser.add_argument("--versions", type=int, default=2)
    parser.add_argument("--batch", type=int, default=250)
    parser.add_argument("--ops", type=int, default=64)
    parser.add_argument("--json", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.versions < 2 or min(args.appointments, args.batch, args.ops) < 1:
        parser.error("at least two version rounds and positive appointments, batch, and ops are required")
    out = {
        "meta": {k: v for k, v in vars(args).items() if k != "json"},
        "runner": platform.platform(),
        "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "hydration": os.environ.get("NITRO_NEDB_HYDRATION"),
        "packed_store": os.environ.get("NEDB_DAG_V3"),
        "flush_interval": os.environ.get("NEDB_FLUSH_MS"),
    }
    try:
        with tempfile.TemporaryDirectory(prefix="nedb-temporal-bench-") as directory:
            run_workload(args, Path(directory), out)
        out["verdict"] = "PASS"
    except BenchFailure as exc:
        out.update(verdict="FAIL", reason=str(exc))
    except Exception as exc:
        out.update(verdict="INVALID", reason=f"{type(exc).__name__}: {exc}")
    args.json.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(f"{args.engine} {args.commit} {args.profile} {args.appointments}x{args.versions} "
          f"indexed={args.indexed}: {out['verdict']} {out.get('reason', '')}", file=sys.stderr)
    return 0 if out["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
