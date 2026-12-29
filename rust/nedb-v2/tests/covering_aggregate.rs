// SPDX-License-Identifier: BUSL-1.1
use nedb_engine::{pgwire::execute_sql, Db};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc};

fn put(db: &Db, coll: &str, id: &str, data: Value) -> u64 {
    db.put(coll, id, data, vec![], None, None).unwrap().seq
}
fn rows(db: &Arc<Db>, sql: &str) -> Vec<Value> {
    execute_sql(db, sql, true).unwrap().rows
}
fn query(at: u64, dim: &str, aggregate: &str) -> String {
    format!("SELECT r.area AS district, {aggregate} AS amount FROM tickets AS OF {at} t \
             INNER JOIN rooms {dim} r ON t.room = r._id WHERE t.state = 'open' GROUP BY r.area")
}
fn parity(db: &Arc<Db>, sql: &str) -> Vec<Value> {
    let actual = rows(db, sql);
    assert_eq!(actual, rows(db, &format!("{sql} HAVING COUNT(*) >= 0")));
    actual
}

#[test]
fn grouped_projection_tracks_both_inputs_at_independent_cutoffs_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), None).unwrap());
    put(&db, "rooms", "r1", json!({"area":"north"}));
    let dims = put(&db, "rooms", "r2", json!({"area":null}));
    put(&db, "tickets", "b", json!({"state":"open","room":"r1","fee":"12.5"}));
    put(&db, "tickets", "a", json!({"state":"open","room":"r2","fee":null}));
    let first = put(&db, "tickets", "c", json!({"state":"closed","room":"r1","fee":42}));
    let sql = query(first, "", "SUM(t.fee)");
    assert_eq!(parity(&db,&sql), vec![json!({"district":null,"amount":null}),json!({"district":"north","amount":12.5})]);
    assert!(format!("{:?}",rows(&db,&format!("EXPLAIN {sql}"))).contains("Covering group aggregate"));
    let next = put(&db, "tickets", "c", json!({"state":"open","room":"r1","fee":2}));
    put(&db, "rooms", "r1", json!({"area":"south"}));
    assert_eq!(parity(&db, &sql)[1], json!({"district":"south","amount":12.5}));
    assert_eq!(parity(&db, &query(next,&format!("AS OF {dims}"),"AVG(t.fee)"))[1],
               json!({"district":"north","amount":7.25}));
    db.delete("tickets","b").unwrap();
    let deleted = db.seq.load(Ordering::Acquire)-1;
    let recreated = put(&db, "tickets","b",json!({"state":"open","room":"r1","fee":3}));
    db.delete("rooms","r1").unwrap();
    let restored = put(&db, "rooms","r1",json!({"area":"west"}));
    db.delete("tickets","b").unwrap();
    let second_gap = db.seq.load(Ordering::Acquire)-1;
    put(&db,"tickets","b",json!({"state":"open","room":"r1","fee":8}));
    let check = |db: &Arc<Db>| {
        for seq in [first,next,deleted,recreated,restored,second_gap] {
            for aggregate in ["SUM(t.fee)","AVG(t.fee)","COUNT(*)"] {
                parity(db, &query(seq,"",aggregate));
                parity(db, &query(seq,&format!("AS OF {dims}"),aggregate));
            }
        }
        assert_eq!(parity(db, &query(deleted,"","COUNT(*)"))[1]["amount"],1);
        assert_eq!(parity(db, &query(recreated,"","COUNT(*)"))[1]["amount"],2);
        assert_eq!(parity(db,&query(first,"","SUM(t.fee)"))[1]["amount"],12.5);
        assert_eq!(parity(db,&query(second_gap,"","SUM(t.fee)"))[1]["amount"],2);
        assert!(db.verify().1.is_empty());
    };
    check(&db);
    db.flush_all();
    drop(db);
    check(&Arc::new(Db::open(dir.path(), None).unwrap()));
}

#[test]
fn a_lapped_journal_rebuilds_and_dynamic_keys_defer_to_sql() {
    let db=Arc::new(Db::in_memory());
    put(&db,"rooms","7",json!({"area":"x"}));
    let seq=put(&db,"tickets","x",json!({"state":"open","room":"7","fee":1}));
    let sql=query(seq,"","SUM(t.fee)");
    assert_eq!(parity(&db,&sql)[0]["amount"],1);
    for i in 0..270 {
        put(&db,"tickets","x",json!({"state":"open","room":"7","fee":i}));
    }
    let latest=put(&db,"tickets","z",json!({"state":"open","room":7,"fee":2}));
    assert_eq!(parity(&db,&sql)[0]["amount"],1);
    let mixed=query(latest,"","SUM(t.fee)");
    assert_eq!(parity(&db,&mixed)[0]["amount"],271);
    assert!(!format!("{:?}",rows(&db,&format!("EXPLAIN {mixed}"))).contains("Covering group aggregate"));
}

#[test]
fn verified_corruption_invalidates_a_warm_projection() {
    let dir=tempfile::tempdir().unwrap();
    let db=Arc::new(Db::open(dir.path(),None).unwrap());
    put(&db,"rooms","d",json!({"area":"a"}));
    let seq=put(&db,"tickets","f",json!({"room":"d","state":"open","fee":1}));
    let sql=query(seq,"","SUM(t.fee)");
    assert_eq!(parity(&db,&sql)[0]["amount"],1);
    let hash=db.get("tickets","f").unwrap().hash;
    // Corrupt the object's stored bytes wherever the substrate put them:
    // a loose object file on the v2 substrate, or inside a segment file
    // on v3 (the default). Either way the stored content no longer
    // matches its hash, which is what this test exercises.
    let loose = dir.path().join("objects").join(&hash[..2]).join(&hash[2..]);
    if loose.exists() {
        std::fs::write(&loose, b"tampered").unwrap();
    } else {
        let seg_dir = dir.path().join("objects").join("segments");
        let mut corrupted = false;
        for entry in std::fs::read_dir(&seg_dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().map_or(false, |e| e == "dat") {
                let mut bytes = std::fs::read(&path).unwrap();
                // The f node's own record — not the collections-registry
                // node that also names the relation.
                let marker = b"\"id\":\"f\",\"coll\":\"tickets\"";
                if let Some(pos) = bytes.windows(marker.len()).position(|w| w == marker) {
                    bytes[pos..pos + 8].copy_from_slice(b"tampered");
                    std::fs::write(&path, bytes).unwrap();
                    corrupted = true;
                    break;
                }
            }
        }
        assert!(corrupted, "the tickets object must be findable in a segment file");
    }
    assert!(db.verify().1.contains(&hash));
    assert!(rows(&db,&sql).is_empty());
}

#[test]
fn parallel_build_preserves_order_and_all_version_cutoffs() {
    let root = tempfile::tempdir().unwrap();
    let db = Db::open(root.path(), None).unwrap();
    for i in 0..80 {
        put(&db, "rooms", &format!("r{i}"), json!({"area":format!("zone{}",i%5)}));
    }
    for i in 0..320 {
        put(&db,"tickets",&format!("f{i}"),json!({"state":"open","room":format!("r{}",i%80),"fee":i}));
    }
    let first = db.seq.load(Ordering::Acquire)-1;
    for i in (0..320).step_by(7) { db.delete("tickets",&format!("f{i}")).unwrap(); }
    let second = db.seq.load(Ordering::Acquire)-1;
    db.flush_all();
    drop(db);
    let mut reference = None;
    for workers in [1,4] {
        let db = Arc::new(Db::open(root.path(),None).unwrap());
        let pool=rayon::ThreadPoolBuilder::new().num_threads(workers).build().unwrap();
        let actual=pool.install(|| {
            [first,second].map(|seq| {
                let sql=query(seq,"","SUM(t.fee)");
                let result=parity(&db,&sql);
                assert!(format!("{:?}",rows(&db,&format!("EXPLAIN {sql}"))).contains("Covering group aggregate"));
                result
            })
        });
        if let Some(prior)=reference.replace(actual.clone()) { assert_eq!(actual,prior); }
        assert!(db.verify().1.is_empty());
    }
}

#[test]
fn large_fact_relations_share_one_bounded_allowance() {
    let db = Arc::new(Db::in_memory());
    put(&db, "rooms", "r", json!({"area":"a"}));
    let long_state = "z".repeat(5_000);
    for table in ["tickets", "other_tickets"] {
        for i in 0..1_024 {
            let state = if i == 0 { "open" } else { &long_state };
            put(&db, table, &format!("f{i}"), json!({"state":state,"room":"r","fee":1}));
        }
    }
    let cutoff = db.seq.load(Ordering::Acquire) - 1;
    let first = query(cutoff, "", "SUM(t.fee)");
    let second = first.replace("FROM tickets ", "FROM other_tickets ");
    for (sql, covered) in [(&first, true), (&second, false), (&first, true)] {
        assert_eq!(parity(&db, sql), vec![json!({"district":"a", "amount":1})]);
        let explanation = format!("{:?}", rows(&db, &format!("EXPLAIN {sql}")));
        assert_eq!(explanation.contains("Covering group aggregate"), covered);
    }
}
