// SPDX-License-Identifier: BUSL-1.1
use nedb_engine::{db::Db, pgwire::execute_sql};
use serde_json::json;
use std::sync::Arc;

#[test]
fn historical_point_lookup_survives_delete_and_recreate() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), None).unwrap());
    let first = db.put("docs", "x", json!({"v": 1}), vec![], None, None).unwrap();
    db.delete("docs", "x").unwrap();
    let gap = db.put("docs", "other", json!({"v": 7}), vec![], None, None).unwrap();
    let last = db.put("docs", "x", json!({"v": 2}), vec![], None, None).unwrap();
    for (seq, expected) in [(first.seq, vec![json!({"v": 1})]), (gap.seq, vec![]),
                            (last.seq, vec![json!({"v": 2})])] {
        let sql = format!("SELECT v FROM docs AS OF SYSTEM TIME {seq} WHERE _id = 'x'");
        assert_eq!(execute_sql(&db, &sql, false).unwrap().rows, expected);
    }
}

#[test]
fn indexed_join_matches_full_scan_with_duplicates_and_coercions() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), None).unwrap());
    for key in ["order-a", "1", "t", "{a}"] {
        db.put("orders", key, json!({}), vec![], None, None).unwrap();
    }
    for (id, key) in [("a", json!("order-a")), ("b", json!("order-a")),
                      ("c", json!(1)), ("d", json!(true)), ("e", json!(["a"]))] {
        db.put("items", id, json!({"fk": key, "product": "sku"}), vec![], None, None).unwrap();
    }
    db.put("products", "sku", json!({"title": "part"}), vec![], None, None).unwrap();
    let run = |key| {
        let sql = format!("SELECT i._id, p.title FROM orders o JOIN items i ON o._id = i.fk \
            JOIN products p ON p._id = i.product WHERE o._id = '{key}' ORDER BY i._id");
        execute_sql(&db, &sql, false).unwrap().rows
    };
    let keys = ["order-a", "1", "t", "{a}"];
    let full = keys.map(run);
    assert_eq!(full.each_ref().map(|rows| rows.len()), [2, 1, 1, 1]);
    db.create_sorted_index("items", "fk");
    assert_eq!(keys.map(run), full);
}
