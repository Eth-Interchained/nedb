"""Dump raw stored documents from an embedded NEDB db dir."""
import json
import sys

from nedb._native import NedbCore

path = sys.argv[1]
core = NedbCore.open(path)
print("SEQ", core.seq())
print("HEAD", core.head())
try:
    colls = core.nesql("FROM _nedb.collections")
    print("COLLECTIONS_RAW", colls)
except Exception as e:
    print("collections err", e)

for table in ("saloncore_salon", "checkout_sale", "checkout_saleitem", "checkout_payment"):
    print("=== ", table)
    try:
        rows = core.nesql(f'FROM "{table}"')
        for r in rows:
            print("NQL:", r)
    except Exception as e:
        print("nql err", e)
    try:
        rows = core.nesql(f'SELECT * FROM "{table}"')
        for r in rows:
            print("SQL:", r)
    except Exception as e:
        print("sql err", e)
print("VERIFY", core.verify())
