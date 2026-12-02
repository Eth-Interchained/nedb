//! In-core CSV ingest (upcycling S1): the nedb-writer's mapping
//! discipline through `Db::ingest_csv` / `Db::ingest_csv_text`.
//! Covers every mapping type, deterministic ids (id column and
//! key-derived), chunked batch commits, and idempotent re-runs.

use nedb_engine::db::Db;
use serde_json::{json, Value};

const MAPPING: &str = r#"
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
"#;

const CSV: &str = "id,client_name,price,visits,discount,member,starts,payload,note\n\
1500000000001,Ada Lovelace,45.50,3,,true,2027-01-07T12:00:00+00:00,\"{\"\"source\"\": \"\"phorest\"\"}\",\n\
1500000000002,Grace Hopper,160,1,5,0,2027-01-08 09:30:00,{},walk-in\n";

fn doc(db: &Db, coll: &str, id: &str) -> Value {
    db.get(coll, id).expect("doc present").data
}

#[test]
fn ingest_maps_every_type_and_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    let summary = db.ingest_csv_text(CSV, MAPPING, None, 0).unwrap();
    assert_eq!(summary.table, "bookings_appointment");
    assert_eq!(summary.rows, 2);
    assert_eq!(db.list("bookings_appointment").len(), 2);

    let ada = doc(&db, "bookings_appointment", "1500000000001");
    assert_eq!(ada["id"], json!(1500000000001_i64));
    assert_eq!(ada["client_name"], json!("Ada Lovelace"));
    assert_eq!(ada["price"], json!(45.5));
    assert_eq!(ada["visits"], json!(3));
    assert_eq!(ada["member"], json!(true));
    // RFC3339 input is stored in Python-isoformat shape.
    assert_eq!(ada["starts"], json!("2027-01-07T12:00:00+00:00"));
    // JSON columns validate, then store the text verbatim.
    assert_eq!(ada["payload"], json!("{\"source\": \"phorest\"}"));
    // Empty nullable int cell is NULL.
    assert_eq!(ada["discount"], Value::Null);
    // Empty text cell is the empty string even when nullable —
    // the writer's rule (nullable governs non-text types).
    assert_eq!(ada["note"], json!(""));

    let grace = doc(&db, "bookings_appointment", "1500000000002");
    assert_eq!(grace["discount"], json!(5));
    assert_eq!(grace["member"], json!(false));
    // Naive timestamps are taken as UTC.
    assert_eq!(grace["starts"], json!("2027-01-08T09:30:00+00:00"));
    assert_eq!(grace["note"], json!("walk-in"));
}

#[test]
fn rerun_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    db.ingest_csv_text(CSV, MAPPING, None, 0).unwrap();
    let before: Vec<Value> = db
        .list("bookings_appointment")
        .iter()
        .map(|n| n.data.clone())
        .collect();
    let summary = db.ingest_csv_text(CSV, MAPPING, None, 0).unwrap();
    assert_eq!(summary.rows, 2);
    assert_eq!(db.list("bookings_appointment").len(), 2);
    let after: Vec<Value> = db
        .list("bookings_appointment")
        .iter()
        .map(|n| n.data.clone())
        .collect();
    assert_eq!(before, after);
}

#[test]
fn key_columns_derive_the_id_and_chunking_commits_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    let mapping = r#"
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
"#;
    let csv = "sale_id,line,amount\n10,1,85.00\n10,2,20.50\n11,1,45.00\n";
    // batch = 2 forces two put_batch commits plus the final flush.
    let summary = db.ingest_csv_text(csv, mapping, None, 2).unwrap();
    assert_eq!(summary.rows, 3);
    assert_eq!(db.list("checkout_saleitem").len(), 3);
    assert_eq!(
        doc(&db, "checkout_saleitem", "10:2")["amount"],
        json!(20.5)
    );
}

#[test]
fn ingest_refuses_undetermined_or_bad_input() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    // No id column and no key columns: writes could not be idempotent.
    let no_key = "table = \"t\"\n[[columns]]\ncsv = \"a\"\ncolumn = \"a\"\ntype = \"text\"\n";
    assert!(db.ingest_csv_text("a\nx\n", no_key, None, 0).is_err());
    // A bad int on line 2 is refused and names the line.
    let bad_int = "table = \"t\"\n[[columns]]\ncsv = \"id\"\ncolumn = \"id\"\ntype = \"id\"\n";
    let err = db
        .ingest_csv_text("id\nnotanint\n", bad_int, None, 0)
        .unwrap_err();
    assert!(err.to_string().contains("csv line 2"), "{err}");
    // A mapping column the CSV does not carry is refused up front.
    let missing = "table = \"t\"\n[[columns]]\ncsv = \"id\"\ncolumn = \"id\"\ntype = \"id\"\n[[columns]]\ncsv = \"nope\"\ncolumn = \"nope\"\ntype = \"text\"\n";
    assert!(db.ingest_csv_text("id\n1\n", missing, None, 0).is_err());
}
