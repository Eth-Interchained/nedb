#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Cross-engine user-result parity for numeric AS OF and storage lifecycle.

Run with the native extension installed:
    python tests/test_temporal_differential.py -v
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch

from nedb import NEDB, PreconditionFailed, _native, __has_native__, sql_exec


COLL = "appointments"
QUERY = "FROM appointments AS OF {} WHERE stylist = 'dawn' ORDER BY _id"
STORAGE_ENV = {
    "NEDB_FLUSH_MS": "off",
    "NEDB_DAG_V3": "false",
    "NITRO_NEDB_HYDRATION": "false",
}


def user_row(row):
    # Sequences and hashes belong to the individual engine's storage format.
    return {key: value for key, value in row.items() if key not in {"_seq", "_hash"}}


class StorePair:
    def __init__(self, root):
        self.py_path = root / "reference"
        self.rust_path = root / "native"
        self.reference = None
        self.native = None

    def open(self):
        self.reference = NEDB(str(self.py_path), portal_reads=False)
        self.native = _native.NedbCore.open(str(self.rust_path))

    def close(self):
        if self.reference is not None:
            self.reference.close()
            self.reference = None
        if self.native is not None:
            self.native.flush()
            self.native = None

    @property
    def cutoffs(self):
        return self.reference.seq, self.native.seq() - 1

    def index(self):
        for field in ("stylist", "fee"):
            self.reference.create_index(COLL, field, "eq")
            self.native.create_index(COLL, field, "eq")

    def put(self, key, doc):
        self.reference.put(COLL, key, doc)
        self.native.put(COLL, key, json.dumps(doc))

    def delete(self, key):
        self.reference.delete(COLL, key)
        self.native.delete(COLL, key)

    def rows(self, template, cutoffs, sql=False):
        py_seq, rust_seq = cutoffs
        query = template.format(py_seq)
        py_rows = sql_exec(self.reference, query) if sql else self.reference.query(query)
        rust_rows = map(json.loads, self.native.query(template.format(rust_seq)))
        return [user_row(row) for row in py_rows], [user_row(row) for row in rust_rows]


class TemporalDifferential(unittest.TestCase):
    def setUp(self):
        self.assertTrue(__has_native__, "differential gate requires a compiled Rust binding")
        env = patch.dict(os.environ, STORAGE_ENV)
        env.start()
        self.addCleanup(env.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pair = StorePair(Path(temp.name))
        self.addCleanup(self.pair.close)
        self.pair.open()

    def assert_rows(self, template, cutoffs, want, *, sql=False):
        py_rows, rust_rows = self.pair.rows(template, cutoffs, sql)
        self.assertEqual(py_rows, want, ("Python", template, cutoffs))
        self.assertEqual(rust_rows, want, ("Rust", template, cutoffs))

    def test_randomized_versions_and_durable_reopen(self):
        pair = self.pair
        rng = random.Random(0x5E0D)
        rows = {}
        history = []

        def commit(key, doc):
            if doc is None:
                pair.delete(key)
                del rows[key]
            else:
                pair.put(key, doc)
                rows[key] = {"_id": key, "_coll": COLL, **doc}
            history.append((pair.cutoffs, dict(rows)))

        keys = [f"appt-{i:02}" for i in range(12)]
        for key in keys:
            commit(key, {"stylist": rng.choice(("dawn", "eva")), "fee": rng.randrange(10, 100)})
        # Build both indexes with preexisting versions, then mutate underneath.
        pair.index()
        self.assert_rows(QUERY, pair.cutoffs, [
            rows[key] for key in keys if rows[key]["stylist"] == "dawn"
        ])
        deleted = set()
        for step in range(96):
            key = rng.choice(keys)
            if step % 5 == 0 and key in rows and key not in deleted:
                deleted.add(key)
                commit(key, None)
            else:
                commit(key, {"stylist": rng.choice(("dawn", "eva")), "fee": rng.randrange(10, 100)})

        nql_range = ("FROM appointments AS OF {} WHERE fee BETWEEN 30 AND 79 "
                     "ORDER BY fee DESC, _id LIMIT 4 OFFSET 1")
        sql_lookup = ("SELECT _id, fee FROM appointments AS OF SYSTEM TIME {} "
                      "WHERE stylist = 'dawn' ORDER BY _id LIMIT 3")
        aggregate = "FROM appointments AS OF {} WHERE stylist = 'dawn' COUNT"
        for reopened in (False, True):
            if reopened:
                py_head = pair.reference.head
                rust_head = pair.native.head()
                pair.close()
                pair.open()
                pair.index()
                self.assertEqual(pair.reference.head, py_head)
                self.assertEqual(pair.native.head(), rust_head)
            for cutoffs, snapshot in history:
                ordered = [snapshot[key] for key in sorted(snapshot)]
                paid = [row for row in ordered if row["stylist"] == "dawn"]
                top = sorted(
                    (row for row in ordered if 30 <= row["fee"] <= 79),
                    key=lambda row: (-row["fee"], row["_id"]),
                )[1:5]
                self.assert_rows(QUERY, cutoffs, paid)
                self.assert_rows(nql_range, cutoffs, top)
                self.assert_rows(sql_lookup, cutoffs, [
                    {"_id": row["_id"], "fee": row["fee"]} for row in paid[:3]
                ], sql=True)
                self.assert_rows(aggregate, cutoffs, [{"count": len(paid), "value": len(paid)}])
            self.assertTrue(pair.reference.verify())
            self.assertTrue(pair.reference.verify_determinism())
            self.assertTrue(pair.native.verify())

    def test_repeated_delete_recreate_retains_all_eras(self):
        pair = self.pair
        pair.index()
        history = []
        for fee in (25, 50, 75):
            if fee != 25:
                pair.delete("appt")
                history.append((pair.cutoffs, []))
            pair.put("appt", {"stylist": "dawn", "fee": fee})
            history.append((pair.cutoffs, [{"_id": "appt", "_coll": COLL, "stylist": "dawn", "fee": fee}]))
        for reopened in (False, True):
            if reopened:
                pair.close()
                pair.open()
                pair.index()
            for cutoffs, want in history:
                self.assert_rows(QUERY, cutoffs, want)
                py_seq, rust_seq = cutoffs
                reference = pair.reference.get(COLL, "appt", py_seq)
                native = pair.native.get(COLL, "appt", rust_seq)
                self.assertEqual(user_row(reference) if reference else None, next(iter(want), None))
                self.assertEqual(user_row(json.loads(native)) if native else None, next(iter(want), None))
            self.assertTrue(pair.reference.verify())
            self.assertTrue(pair.native.verify())

    def test_grouped_historical_join_uses_the_same_rows_in_both_engines(self):
        pair = self.pair

        def put(coll, key, doc):
            pair.reference.put(coll, key, doc)
            pair.native.put(coll, key, json.dumps(doc))

        def both(aggregate, cutoff, want, dimension=None):
            for index, marker in enumerate(cutoff):
                dim_at = "" if dimension is None else f"AS OF {dimension[index]}"
                sql = (f"SELECT s.area AS area, {aggregate} AS amount FROM visits AS OF SYSTEM TIME "
                       f"{marker} v JOIN seats {dim_at} s ON s._id = v.seat "
                       "WHERE v.kind = 'cut' GROUP BY s.area")
                actual = sql_exec(pair.reference, sql) if index == 0 else list(map(json.loads, pair.native.query(sql)))
                self.assertEqual(actual, want)

        put("seats", "one", {"area": "south"})
        put("seats", "two", {})
        dims = pair.cutoffs
        put("visits", "b", {"seat": "one", "kind": "cut", "fee": "12.5"})
        put("visits", "a", {"seat": "two", "kind": "cut", "fee": None})
        first = pair.cutoffs
        put("visits", "c", {"seat": "one", "kind": "cut", "fee": 3.5})
        second = pair.cutoffs
        put("seats", "one", {"area": "east"})
        want = [{"area": None, "amount": None}, {"area": "east", "amount": 12.5}]
        both("SUM(v.fee)", first, want)
        pair.reference.delete("visits", "c")
        pair.native.delete("visits", "c")
        put("visits", "c", {"seat": "two", "kind": "other", "fee": 200})
        for reopened in (False, True):
            if reopened:
                pair.close()
                pair.open()
            both("SUM(v.fee)", first, want)
            both("AVG(v.fee)", second, [{"area": None, "amount": None}, {"area":"south", "amount":8}], dims)
            both("COUNT(*)", second, [{"area": None, "amount": 1}, {"area":"east", "amount":2}])
            self.assertTrue(pair.reference.verify())
            self.assertTrue(pair.native.verify())

    def test_reference_checkpoint_reopen_keeps_pre_checkpoint_cutoffs(self):
        pair = self.pair
        old = {"_id": "appt", "_coll": COLL, "stylist": "dawn", "fee": 15}
        pair.put("appt", {"stylist": "dawn", "fee": 15})
        before = pair.cutoffs
        pair.put("appt", {"stylist": "eva", "fee": 30})
        pair.index()
        pair.reference.checkpoint()
        pair.put("appt", {"stylist": "dawn", "fee": 45})
        pair.close()
        pair.open()
        pair.index()
        self.assert_rows(QUERY, before, [old])
        self.assertTrue(pair.reference.verify())
        self.assertTrue(pair.reference.verify_determinism())
        self.assertTrue(pair.native.verify())

    def test_pinned_historical_results_under_concurrent_writes(self):
        pair = self.pair
        pair.put("appt", {"stylist": "dawn", "fee": 15})
        cutoffs = pair.cutoffs
        pair.index()
        want = [{"_id": "appt", "_coll": COLL, "stylist": "dawn", "fee": 15}]
        self.assert_rows(QUERY, cutoffs, want)
        start = Barrier(3, timeout=5)

        def write():
            start.wait()
            for i in range(30):
                pair.put("appt", {"stylist": "eva", "fee": i})
                pair.put(f"new-{i}", {"stylist": "dawn", "fee": i})

        def read():
            start.wait()
            for _ in range(50):
                self.assert_rows(QUERY, cutoffs, want)

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(action) for action in (write, read, read)]
            for future in futures:
                future.result(timeout=20)
        self.assert_rows(QUERY, cutoffs, want)
        self.assertTrue(pair.reference.verify())
        self.assertTrue(pair.native.verify())

    def test_reference_transaction_preconditions_preserve_history(self):
        db = self.pair.reference
        db.create_index(COLL, "stylist", "eq")
        first = db.put(COLL, "appt", {"stylist": "dawn", "fee": 15})
        cutoff, head = db.seq, db.head
        write = {"op": "put", "coll": COLL, "id": "new", "doc": {"stylist": "eva", "fee": 70}}
        update = {"op": "put", "coll": COLL, "id": "appt", "doc": {"stylist": "eva", "fee": 35}}
        with self.assertRaises(PreconditionFailed):
            db.tx([write, {**update, "if_seq": cutoff + 1}])
        self.assertIsNone(db.get(COLL, "new"))
        self.assertEqual(db.head, head)
        db.tx([write, {**update, "if_seq": first["_seq"]}])
        self.assertEqual(db.query(QUERY.format(cutoff)), [first])
        self.assertEqual(db.query(QUERY.format(db.seq)), [])
        self.assertTrue(db.verify())
        self.assertTrue(db.verify_determinism())

    def test_verifiers_detect_altered_historical_records(self):
        pair = self.pair
        pair.put("appt", {"stylist": "dawn", "fee": 15})
        cutoffs = pair.cutoffs
        digest = json.loads(pair.native.get(COLL, "appt"))["_hash"]
        pair.put("appt", {"stylist": "eva", "fee": 30})
        pair.index()
        self.assert_rows(QUERY, cutoffs, [{
            "_id": "appt", "_coll": COLL, "stylist": "dawn", "fee": 15,
        }])
        self.assertTrue(pair.native.verify())
        self.assertTrue(pair.reference.verify())

        # Alter a synthetic superseded record on each durable store. Flush
        # and close first so only the intentional corruption reaches disk.
        pair.close()
        rust_object = pair.rust_path / "objects" / digest[:2] / digest[2:]
        contents = rust_object.read_bytes()
        self.assertIn(b'"fee":15', contents)
        rust_object.write_bytes(contents.replace(b'"fee":15', b'"fee":16', 1))
        aof = pair.py_path / "log.aof"
        ops = [json.loads(line) for line in aof.read_text().splitlines()]
        [historical] = [op for op in ops if op["seq"] == cutoffs[0]]
        self.assertEqual(historical["payload"]["doc"]["fee"], 15)
        historical["payload"]["doc"]["fee"] = 16
        aof.write_text("".join(json.dumps(op) + "\n" for op in ops))
        pair.open()
        self.assertFalse(pair.native.verify())
        self.assertFalse(pair.reference.verify())


if __name__ == "__main__":
    unittest.main()
