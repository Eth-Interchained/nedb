"""Plan a Phorest transactions export into three flat CSVs for nedb-writer.

This is the planning half of OpenSalon's
``checkout.import_transactions_csv`` with the database writes
removed: it groups the export's line rows into transactions,
applies the importer's exact semantics (void rows dropped,
non-revenue lines excluded, refund lines folded to their settled
net, tender split mirrored verbatim, clients / services /
products matched by the export's own ids) and writes one CSV per
target table — checkout_sale, checkout_saleitem, checkout_payment
— with every column the Django models carry, including explicit
integer primary keys.

Ids are deterministic: ``--id-base`` plus a counter assigned in
transaction-id-sorted order (sale, then its items in file order,
then its payments). The same input therefore always plans the
same rows with the same ids, which is what makes a nedb-writer run
idempotent without reading the target database's sales at all.
(The base defaults to 1600000000000 — September 2020 in the
backend's millisecond id space, before any OpenSalon ORM id can
exist; ORM ids are allocated from the wall clock at write time.)

Run it the way the import commands run — inside the OpenSalon
checkout, embedded NEDB env pointed at the target database — so
the client / service / product books it resolves against are the
target's own:

    OPENSALON_NEDB_EMBEDDED=1 NEDB_DATA_DIR=<dir> POSTGRES_DB=<name> \
      python manage.py shell < /dev/null  # (or exec via runscript)
    python tools/plan_transactions.py --csv transactions-*.csv \
        --out-dir planned --salon-name "Mint On The Avenue"

It also writes ``expected.json``: the counts and the settled
total the emitted rows must reproduce when Django reads them
back, computed with the models' own arithmetic.
"""
import argparse
import csv
import io
import json
import os
import sys
from collections import defaultdict
from datetime import datetime, time, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# This file is executed with the OpenSalon checkout as the Django
# project (manage.py runscript style or a plain script after
# django.setup()); make both work.
if "django" not in sys.modules:
    import django

    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "opensalon.settings")
    django.setup()

from catalog.models import Product  # noqa: E402
from checkout.models import Payment, SaleItem  # noqa: E402
from clients.models import Client  # noqa: E402
from saloncore.models import Salon, Service  # noqa: E402

REVENUE_KINDS = {
    "SERVICE": SaleItem.Kind.SERVICE,
    "SPECIAL_OFFER_ITEM": SaleItem.Kind.SERVICE,
    "PRODUCT": SaleItem.Kind.PRODUCT,
}


def _decimal(value):
    try:
        return Decimal((value or "").strip() or "0")
    except (InvalidOperation, AttributeError):
        return Decimal("0")


def _line_values(row):
    """Verbatim copy of the importer's refund fold."""
    quantity = int(_decimal(row.get("quantity")))
    unit_price = _decimal(row.get("unit_price"))
    discount = _decimal(row.get("discount_amount"))
    if quantity <= 0:
        quantity = abs(quantity) or 1
        unit_price = (
            _decimal(row.get("net_total_amount")) / quantity
        ).quantize(Decimal("0.01"))
        discount = Decimal("0")
    return quantity, unit_price, discount


def _transaction_when(row, tz):
    day = datetime.strptime(row["purchased_date"].strip(), "%Y-%m-%d").date()
    raw_time = (row.get("purchase_time") or "").strip()
    wall = time(0, 0)
    for fmt in ("%H:%M:%S.%f", "%H:%M:%S"):
        try:
            wall = datetime.strptime(raw_time, fmt).time()
            break
        except ValueError:
            continue
    return datetime.combine(day, wall, tzinfo=tz)


def _tender_parts(first_row, sale_total):
    names = (first_row.get("payment_type_names") or "").split(";")
    amounts = (first_row.get("payment_type_amounts") or "").split(";")
    parts = []
    for name, amount in zip(names, amounts):
        name = name.strip()
        if not name or not amount.strip():
            continue
        parts.append((
            Payment.Method.CASH
            if name.lower() == "cash" else Payment.Method.EXTERNAL,
            _decimal(amount),
        ))
    if not parts:
        parts = [(Payment.Method.EXTERNAL, sale_total)]
    return parts


def money(d):
    return format(d, "f")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True, help="transactions CSV file")
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--salon-name", default=None)
    parser.add_argument("--salon-id", type=int, default=None)
    parser.add_argument("--id-base", type=int, default=1_600_000_000_000)
    args = parser.parse_args()

    if args.salon_id is not None:
        salon = Salon.objects.get(pk=args.salon_id)
    elif args.salon_name:
        salon = Salon.objects.get(name=args.salon_name)
    else:
        salons = list(Salon.objects.order_by("pk"))
        if len(salons) != 1:
            raise SystemExit(f"expected exactly one salon, found {len(salons)}")
        salon = salons[0]
    try:
        tz = ZoneInfo(salon.timezone or "UTC")
    except (ZoneInfoNotFoundError, ValueError):
        tz = ZoneInfo("UTC")

    clients = {
        c.external_id: c.pk
        for c in Client.objects.filter(salon=salon).exclude(external_id="")
    }
    services = {
        s.external_id: s.pk
        for s in Service.objects.filter(
            category__salon=salon
        ).exclude(external_id="")
    }
    products = {
        p.external_id: p.pk
        for p in Product.objects.filter(salon=salon).exclude(external_id="")
    }

    raw = Path(args.csv).read_bytes()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
    rows = list(csv.DictReader(io.StringIO(text)))

    transactions = {}
    for row in rows:
        txn_id = (row.get("transaction_id") or "").strip()
        if not txn_id:
            continue
        transactions.setdefault(txn_id, []).append(row)

    stats = defaultdict(int)
    stats["rows_read"] = len(rows)
    next_id = args.id_base

    def alloc():
        nonlocal next_id
        next_id += 1
        return next_id

    sales, items, payments = [], [], []
    expected_total = Decimal("0")
    for txn_id in sorted(transactions):
        txn_rows = transactions[txn_id]
        stats["transactions"] += 1
        live = [r for r in txn_rows if (r.get("void") or "").strip() != "1"]
        stats["void_rows"] += len(txn_rows) - len(live)
        if not live:
            stats["skipped_void"] += 1
            continue
        revenue = [
            r for r in live
            if (r.get("item_type") or "").strip() in REVENUE_KINDS
        ]
        stats["excluded_lines"] += len(live) - len(revenue)
        if not revenue:
            stats["skipped_nonrevenue"] += 1
            continue
        first = live[0]
        is_refund = (first.get("purchase_type") or "").strip() == "REFUND"
        client_pk = clients.get((first.get("client_id") or "").strip())
        if client_pk is None:
            stats["clients_unmatched"] += 1
        when_utc = _transaction_when(first, tz).astimezone(timezone.utc)
        when_iso = when_utc.isoformat()

        sale_id = alloc()
        sale_items = []
        sale_total = Decimal("0")
        for row in revenue:
            kind = REVENUE_KINDS[(row.get("item_type") or "").strip()]
            quantity, unit_price, discount = _line_values(row)
            sale_total += quantity * unit_price - discount
            sale_items.append({
                "id": alloc(),
                "sale_id": sale_id,
                "kind": kind,
                "service_id": (
                    services.get((row.get("service_id") or "").strip())
                    if kind == SaleItem.Kind.SERVICE else None
                ),
                "product_id": (
                    products.get((row.get("product_id") or "").strip())
                    if kind == SaleItem.Kind.PRODUCT else None
                ),
                "description": (row.get("description") or "").strip()[:200],
                "quantity": quantity,
                "unit_price": money(unit_price),
                "discount_amount": money(discount),
            })
        sales.append({
            "id": sale_id,
            "salon_id": salon.pk,
            "client_id": client_pk,
            "status": "completed",
            "discount_amount": "0.00",
            "created_at": when_iso,
            "completed_at": when_iso,
            "voided_at": "",
            "void_reason": "",
        })
        items.extend(sale_items)
        for method, amount in _tender_parts(first, sale_total):
            payments.append({
                "id": alloc(),
                "sale_id": sale_id,
                "method": method,
                "amount": money(amount),
                "status": "refunded" if is_refund else "completed",
                "provider_reference": txn_id,
                # The ORM stamps payments with the import moment;
                # the plan stamps the sale's own moment instead so
                # the emitted documents are fully deterministic
                # and a re-emit is byte-identical.
                "created_at": when_iso,
                "updated_at": when_iso,
            })
        stats["sales_created"] += 1
        stats["items_created"] += len(sale_items)
        if is_refund:
            stats["refund_sales"] += 1
        expected_total += sale_total
    stats["payments_created"] = len(payments)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    def dump(name, rows_out, fields):
        with open(out / name, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields)
            writer.writeheader()
            for r in rows_out:
                writer.writerow({
                    k: ("" if r.get(k) is None else r.get(k)) for k in fields
                })

    dump("sales.csv", sales, [
        "id", "salon_id", "client_id", "status", "discount_amount",
        "created_at", "completed_at", "voided_at", "void_reason",
    ])
    dump("saleitems.csv", items, [
        "id", "sale_id", "kind", "service_id", "product_id",
        "description", "quantity", "unit_price", "discount_amount",
    ])
    dump("payments.csv", payments, [
        "id", "sale_id", "method", "amount", "status",
        "provider_reference", "created_at", "updated_at",
    ])
    expected = {
        "salon_id": salon.pk,
        "salon_name": salon.name,
        "sales": len(sales),
        "items": len(items),
        "payments": len(payments),
        "expected_total": money(expected_total),
        "stats": {
            k: (money(v) if isinstance(v, Decimal) else v)
            for k, v in sorted(stats.items())
        },
    }
    (out / "expected.json").write_text(json.dumps(expected, indent=2) + "\n")
    print("PLAN_SUMMARY " + json.dumps(expected["stats"], sort_keys=True))
    print(f"PLANNED sales={len(sales)} items={len(items)} "
          f"payments={len(payments)} total={money(expected_total)}")


if __name__ == "__main__":
    main()
