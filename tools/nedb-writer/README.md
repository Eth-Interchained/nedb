# nedb-writer

A tiny Rust utility that emits NEDB databases from structured data
(CSV) by writing through the NEDB Rust core itself
(`nedb-engine` 16.19.0, `Db::put_batch`). The databases it writes
read back through nedb-engine and OpenSalon's embedded backend
exactly as if the engine had written them — because the engine
did: same document shape, same `_id` scheme, same hash chain,
`verify()` green.

It exists because the Django ORM import path writes one row at a
time (~2 transactions/sec for the transactions importer on the
pilot workstation). nedb-writer writes the real Mint transactions
history — 54,977 documents — in ~132 seconds on a small shared
VM (~105 transactions/sec, roughly 50×; see the build report for
the full proof set).

## Usage

```
nedb-writer --db-dir <dir> --db <name> --table <table> \
          --csv <file> --mapping <mapping.toml> [--batch N]
```

- `--db-dir` + `--db`: the database lives at `<db-dir>/<db>`,
  the embedded backend's `NEDB_DATA_DIR/<POSTGRES_DB>` layout.
  The target database must already exist as a migrated OpenSalon
  database (tables registered by `manage.py migrate`), and no
  other process may hold it open — NEDB embedded is one writer
  at a time.
- `--table`: target collection/table (or `table = "..."` in the
  mapping).
- `--mapping`: TOML declaring, per CSV column, the document field
  and type. One table per invocation.

Progress prints to stderr as batches land; the final line is
`EMIT_SUMMARY table=... rows=... seconds=... rows_per_sec=...`.

## Mapping format

```toml
table = "checkout_sale"

[[columns]]
csv = "id"          # source CSV header
column = "id"       # document field
type = "id"         # id | int | decimal | text | bool | timestamp | json

[[columns]]
csv = "client_id"
column = "client_id"
type = "int"
nullable = true     # empty cell -> NULL (default for non-text types)
```

Types store exactly what OpenSalon's backend stores
(`opensalon/backends/nedb/`):

- `id`: integer primary key in the backend's millisecond id
  space; the document `_id` is the integer's string form
  (identity.py). Also written as a numeric `id` field.
- `int`: JSON integer.
- `decimal`: JSON number — money stays exact (the engine itself
  stores decimals as JSON numbers; the backend's read converter
  restores `Decimal` from the shortest-round-trip form).
- `text`: string, verbatim; an empty cell is the empty string
  (Django blank), not NULL, unless `empty_as_null = true`.
- `bool`: JSON true/false (accepts true/false/1/0/t/f).
- `timestamp`: parsed as ISO 8601, normalized to UTC, stored in
  Python `isoformat()` shape (`2023-01-28T22:17:01+00:00`,
  6-digit fraction only when non-zero) — the shape the backend
  stores and compares lexically.
- `json`: validated JSON text stored *as the string itself*,
  which is how the backend stores JSONField values (jsonfield.py).

## Idempotency

The emitter never reads the target database to decide what to
write. Idempotency comes from deterministic document ids: an
`id` column, or — for tables without one — one or more
`key = true` columns whose values join into the `_id`. Same
input → same ids → same document contents → re-running rewrites
identical documents; live counts and contents are unchanged
(the hash chain still grows — every NEDB write is a new sealed
version — and `verify()` still passes).

## The transactions flow (worked example)

`tools/plan_transactions.py` is the planning half of OpenSalon's
`import_transactions_csv` with the writes removed: it applies
the importer's exact semantics (void rows dropped, non-revenue
lines excluded, refund lines folded to their settled net, tender
split mirrored, clients/services/products matched by the
export's own ids) and writes three flat CSVs with deterministic
ids (base 1600000000000 + counter in transaction-id order —
September 2020 in the backend's millisecond space, before any
ORM-allocated id can exist). Then:

```
nedb-writer --db-dir <NEDB_DATA_DIR> --db <name> --csv planned/sales.csv     --mapping mappings/checkout_sale.toml
nedb-writer --db-dir <NEDB_DATA_DIR> --db <name> --csv planned/saleitems.csv --mapping mappings/checkout_saleitem.toml
nedb-writer --db-dir <NEDB_DATA_DIR> --db <name> --csv planned/payments.csv  --mapping mappings/checkout_payment.toml
```

`tools/check_db.py` reads a database back through the embedded
backend (ORM counts + settled total, per-table logical
checksums, engine `verify()`).

## Build

```
cargo build --release   # target/release/nedb-writer
```

Pinned to `nedb-engine = "=16.19.0"` (crates.io), matching the
nedb-engine on the Mint workstation.
