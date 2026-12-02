#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""
In-core CSV ingest (upcycling S1): the nedb-writer's mapping
discipline through `nedb.ingest_csv_text`, semantically identical
to the Rust core's `ingest` module. Covers every mapping type,
deterministic ids (id column and key-derived), chunked batch
commits, and idempotent re-runs.

Run: python3 tests/test_ingest.py
"""
import sys

sys.path.append("python")

from nedb import NEDB, ingest_csv_text, IngestError

PASS = 0
FAIL = 0


def check(name, cond):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ok  {name}")
    else:
        FAIL += 1
        print(f"FAIL  {name}")


MAPPING = """
table = "bookings_appointment"

[[columns]]
csv = "id"
column = "id"
type = "id"

[[columns]]
csv = "client_name"
column = "client_name"
type = "text"

[[columns]]
csv = "price"
column = "price"
type = "decimal"

[[columns]]
csv = "visits"
column = "visits"
type = "int"

[[columns]]
csv = "discount"
column = "discount"
type = "int"
nullable = true

[[columns]]
csv = "member"
column = "member"
type = "bool"

[[columns]]
csv = "starts"
column = "starts"
type = "timestamp"

[[columns]]
csv = "payload"
column = "payload"
type = "json"

[[columns]]
csv = "note"
column = "note"
type = "text"
nullable = true
"""

CSV = (
    "id,client_name,price,visits,discount,member,starts,payload,note\n"
    '1500000000001,Ada Lovelace,45.50,3,,true,2027-01-07T12:00:00+00:00,'
    '"{""source"": ""phorest""}",\n'
    "1500000000002,Grace Hopper,160,1,5,0,2027-01-08 09:30:00,{},walk-in\n"
)


def test_types():
    db = NEDB()
    summary = ingest_csv_text(db, CSV, MAPPING)
    check("summary", summary == {"table": "bookings_appointment", "rows": 2})
    ada = db.get("bookings_appointment", "1500000000001")
    check("id int", ada["id"] == 1500000000001)
    check("text", ada["client_name"] == "Ada Lovelace")
    check("decimal is float", ada["price"] == 45.5)
    check("int", ada["visits"] == 3)
    check("bool true", ada["member"] is True)
    check("timestamp isoformat", ada["starts"] == "2027-01-07T12:00:00+00:00")
    check("json stored verbatim", ada["payload"] == '{"source": "phorest"}')
    check("empty nullable int is None", ada["discount"] is None)
    check("empty text is empty string", ada["note"] == "")
    grace = db.get("bookings_appointment", "1500000000002")
    check("nullable int value", grace["discount"] == 5)
    check("bool false from 0", grace["member"] is False)
    check("naive ts as UTC", grace["starts"] == "2027-01-08T09:30:00+00:00")
    return db


def test_idempotent(db):
    before = db.get("bookings_appointment", "1500000000001")
    summary = ingest_csv_text(db, CSV, MAPPING)
    after = db.get("bookings_appointment", "1500000000001")
    check("rerun rows", summary["rows"] == 2)
    strip = lambda d: {k: v for k, v in d.items() if not k.startswith("_")}
    check("rerun same doc", strip(before) == strip(after))


def test_keys_and_chunking():
    db = NEDB()
    mapping = """
table = "checkout_saleitem"

[[columns]]
csv = "sale_id"
column = "sale_id"
type = "int"
key = true

[[columns]]
csv = "line"
column = "line"
type = "int"
key = true

[[columns]]
csv = "amount"
column = "amount"
type = "decimal"
"""
    csv_text = "sale_id,line,amount\n10,1,85.00\n10,2,20.50\n11,1,45.00\n"
    summary = ingest_csv_text(db, csv_text, mapping, batch=2)
    check("chunked rows", summary["rows"] == 3)
    check("key-derived id", db.get("checkout_saleitem", "10:2")["amount"] == 20.5)


def test_refusals():
    db = NEDB()
    no_key = ('table = "t"\n[[columns]]\ncsv = "a"\ncolumn = "a"\n'
              'type = "text"\n')
    try:
        ingest_csv_text(db, "a\nx\n", no_key)
        check("no id/key refused", False)
    except IngestError:
        check("no id/key refused", True)
    bad_int = ('table = "t"\n[[columns]]\ncsv = "id"\ncolumn = "id"\n'
               'type = "id"\n')
    try:
        ingest_csv_text(db, "id\nnotanint\n", bad_int)
        check("bad int refused", False)
    except IngestError as e:
        check("bad int refused", "csv line 2" in str(e))
    missing = ('table = "t"\n[[columns]]\ncsv = "id"\ncolumn = "id"\n'
               'type = "id"\n[[columns]]\ncsv = "nope"\ncolumn = "nope"\n'
               'type = "text"\n')
    try:
        ingest_csv_text(db, "id\n1\n", missing)
        check("missing csv column refused", False)
    except IngestError:
        check("missing csv column refused", True)


db = test_types()
test_idempotent(db)
test_keys_and_chunking()
test_refusals()

print(f"\nIngest: {PASS} passed, {FAIL} failed {'✅' if not FAIL else '❌'}")
sys.exit(1 if FAIL else 0)
