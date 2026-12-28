// SPDX-License-Identifier: BUSL-1.1

use nedb_engine::{nql, pgwire::execute_sql, Db};
use serde_json::{json, Value};
use std::sync::Arc;

fn put(db: &Db, id: &str, value: Value) -> u64 {
    db.put("visits", id, value, vec![], None, None).unwrap().seq
}

fn query(db: &Db, seq: u64, predicate: &str) -> Vec<Value> {
    nql::execute(
        db,
        &format!("FROM visits AS OF {seq} WHERE {predicate} ORDER BY _id"),
    )
    .unwrap()
}

#[test]
fn equality_range_and_missing_values_match_scan_across_reopen() {
    let path = tempfile::tempdir().unwrap();
    let db = Db::open(path.path(), None).unwrap();
    put(&db, "a", json!({"v": -0.0}));
    put(&db, "b", json!({"v": 0}));
    put(&db, "c", json!({"v": null}));
    let first_cutoff = put(&db, "d", json!({}));
    db.delete("visits", "b").unwrap();
    let later_cutoff = put(&db, "a", json!({"v": 5}));
    let recreated_cutoff = put(&db, "b", json!({"v": 6}));

    let predicates = [
        "v = 0",
        "v = NULL",
        "v IN (0, 5)",
        "v >= 0 AND v < 6",
        "v BETWEEN 7 AND 2",
        "v = 6 OR v = NULL",
    ];
    let cutoffs = [first_cutoff, later_cutoff, recreated_cutoff];
    let rows_for_cutoffs = |db: &Db| cutoffs.map(|seq| predicates.map(|p| query(db, seq, p)));
    let scan = rows_for_cutoffs(&db);
    assert_eq!(scan[0][0].len(), 2);
    assert_eq!(scan[0][1].len(), 2);
    assert_eq!(scan[2][3].len(), 1);
    assert!(scan[2][4].is_empty());

    db.create_sorted_index("visits", "v");
    assert_eq!(rows_for_cutoffs(&db), scan);
    db.try_flush_all().unwrap();
    let head = db.head();
    drop(db);

    let db = Db::open(path.path(), None).unwrap();
    db.create_sorted_index("visits", "v");
    assert_eq!(rows_for_cutoffs(&db), scan);
    assert_eq!(db.head(), head);
    assert!(db.verify().1.is_empty());
}

#[test]
fn built_postings_follow_batch_publication_and_concurrent_writes() {
    let db = Arc::new(Db::in_memory());
    put(&db, "first", json!({"group": "needed", "mirror": "needed"}));
    db.create_sorted_index("visits", "group");
    assert_eq!(query(&db, 1 << 50, "group = 'needed'").len(), 1);
    let old_seq = db.seq.load(std::sync::atomic::Ordering::Acquire) - 1;
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let db = &db;
            scope.spawn(move || {
                for batch in 0..8 {
                    let ops = (0..4).map(|i| (
                        "visits".into(),
                        format!("{worker}-{batch}-{i}"),
                        json!({"group": "needed", "mirror": "needed"}),
                        Vec::new(),
                        None,
                        None,
                    )).collect();
                    db.put_batch(ops).unwrap();
                    assert_eq!(query(db, old_seq, "group = 'needed'").len(), 1);
                }
            });
        }
    });
    let index = query(&db, 1 << 50, "group = 'needed'");
    assert_eq!(index.len(), 129);
    assert_eq!(index, query(&db, 1 << 50, "mirror = 'needed'"));
    assert!(db.verify().1.is_empty());
}

#[test]
fn historical_right_join_probes_use_the_cutoff() {
    let db = Arc::new(Db::in_memory());
    put(&db, "appointment", json!({}));
    let cut = db.put("tickets", "old", json!({"visit": "appointment"}), vec![], None, None).unwrap().seq;
    db.delete("tickets", "old").unwrap();
    db.put("tickets", "new", json!({"visit": "appointment"}), vec![], None, None).unwrap();
    let sql = format!(
        "SELECT t._id FROM visits v JOIN tickets AS OF SYSTEM TIME {cut} t \
         ON t.visit = v._id WHERE v._id = 'appointment'"
    );
    let scan = execute_sql(&db, &sql, false).unwrap().rows;
    assert_eq!(scan, vec![json!({"_id": "old"})]);
    db.create_sorted_index("tickets", "visit");
    assert_eq!(execute_sql(&db, &sql, false).unwrap().rows, scan);
}
