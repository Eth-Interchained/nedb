// SPDX-License-Identifier: BUSL-1.1

use nedb_engine::{nql, Db};
use serde_json::json;
use std::sync::Barrier;

#[test]
fn historical_index_keeps_fixed_snapshot_during_concurrent_updates() {
    let db = Db::in_memory();
    for i in 0..32 {
        db.put(
            "appointments",
            &format!("visit-{i:02}"),
            json!({"stylist": "dawn", "minute": i, "revision": 0}),
            vec![],
            None,
            None,
        )
        .unwrap();
    }
    db.create_sorted_index("appointments", "stylist");
    let at = db.seq.load(std::sync::atomic::Ordering::Acquire) - 1;
    let historical = format!(
        "FROM appointments AS OF {at} WHERE stylist = \"dawn\" ORDER BY minute LIMIT 5 OFFSET 3"
    );
    let round = Barrier::new(3);

    let snapshots = std::thread::scope(|scope| {
        let mut writers = Vec::new();
        for writer in 0..2 {
            let db = &db;
            let round = &round;
            writers.push(scope.spawn(move || {
                let mut writes = Vec::new();
                for revision in 1..=8 {
                    round.wait();
                    for i in (writer..32).step_by(2) {
                        writes.push(db.put(
                            "appointments",
                            &format!("visit-{i:02}"),
                            json!({"stylist": "eva", "minute": i, "revision": revision}),
                            vec![],
                            None,
                            None,
                        ));
                    }
                    round.wait();
                }
                writes
            }));
        }

        // Preserve failure evidence until every thread has left the barriers.
        // Asserting inside a round could strand every other participant.
        let mut snapshots = Vec::new();
        for _ in 1..=8 {
            round.wait();
            let rows = nql::execute(&db, &historical);
            round.wait();
            let live = db.get("appointments", "visit-03");
            snapshots.push((rows, live));
        }
        for writer in writers {
            assert!(writer.join().unwrap().iter().all(Result::is_ok));
        }
        snapshots
    });

    for ((rows, live), revision) in snapshots.into_iter().zip(1..=8) {
        let rows = rows.unwrap();
        assert_eq!(rows.len(), 5);
        for (row, i) in rows.iter().zip(3..8) {
            assert_eq!(row["_id"], format!("visit-{i:02}"));
            assert_eq!(row["revision"], 0);
        }
        assert_eq!(live.unwrap().data["revision"], revision);
    }

    let (count, invalid) = db.verify();
    assert!(count >= 32 * 9);
    assert!(invalid.is_empty());
}
