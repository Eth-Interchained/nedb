"""Read a NEDB database back through OpenSalon's embedded backend
and report what Django sees, plus engine-level checksums.

Modes:
  counts     Sale / SaleItem / Payment counts and the settled
             total computed with the models' own arithmetic
             (sum of every sale's .total), printed as JSON.
  checksum   Per-table logical checksum: every live document via
             the raw core's SQL scan, engine metadata (_hash,
             _seq) excluded, rows sorted by id, sha256 of the
             canonical JSON. Identical contents => identical
             checksum, regardless of write order or writer.
  verify     The engine's own verify() over the hash chain.

Run with the embedded env pointed at the database:
  OPENSALON_NEDB_EMBEDDED=1 NEDB_DATA_DIR=<dir> POSTGRES_DB=<name> \
    python tools/check_db.py counts|checksum <table...> | verify
"""
import hashlib
import json
import os
import sys
from decimal import Decimal

MODE = sys.argv[1] if len(sys.argv) > 1 else "counts"

if MODE == "verify" or MODE == "checksum":
    from nedb._native import NedbCore

    root = os.environ["NEDB_DATA_DIR"]
    name = os.environ["POSTGRES_DB"]
    core = NedbCore.open(os.path.join(root, name))
    if MODE == "verify":
        print("VERIFY", core.verify())
        print("SEQ", core.seq())
        sys.exit(0)
    result = {}
    for table in sys.argv[2:]:
        rows = []
        for raw in core.nesql(f'SELECT * FROM "{table}"'):
            doc = json.loads(raw)
            doc.pop("_hash", None)
            doc.pop("_seq", None)
            rows.append(doc)
        rows.sort(key=lambda d: str(d.get("_id")))
        canon = json.dumps(rows, sort_keys=True, separators=(",", ":"))
        result[table] = {
            "count": len(rows),
            "sha256": hashlib.sha256(canon.encode()).hexdigest(),
        }
    print(json.dumps(result, indent=2, sort_keys=True))
    sys.exit(0)

import django

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "opensalon.settings")
django.setup()

from checkout.models import Payment, Sale, SaleItem  # noqa: E402

if os.environ.get("CHECK_FAST_TOTAL"):
    # The models' own arithmetic (Sale.total = sum of item line
    # totals less the sale discount), computed over ORM-read
    # values in chunks. The per-sale .total loop over 13k sales
    # with prefetching is pathologically slow through the embedded
    # cursor on a small VM; this reads the same rows through the
    # same ORM and applies the same arithmetic in bulk.
    total = Decimal("0")
    for qty, price, disc in (
        SaleItem.objects.order_by("id")
        .values_list("quantity", "unit_price", "discount_amount")
        .iterator(chunk_size=5000)
    ):
        total += qty * price - (disc or Decimal("0"))
    for (disc,) in (
        Sale.objects.order_by("id")
        .values_list("discount_amount")
        .iterator(chunk_size=5000)
    ):
        total -= disc or Decimal("0")
    print(json.dumps({
        "sales": Sale.objects.count(),
        "items": SaleItem.objects.count(),
        "payments": Payment.objects.count(),
        "settled_total": str(total),
    }, indent=2, sort_keys=True))
    sys.exit(0)

total = Decimal("0")
sales = (
    Sale.objects.prefetch_related("items").order_by("id")
)
count = 0
for sale in sales.iterator(chunk_size=2000):
    total += sale.total
    count += 1
print(json.dumps({
    "sales": count,
    "items": SaleItem.objects.count(),
    "payments": Payment.objects.count(),
    "settled_total": str(total),
}, indent=2, sort_keys=True))
