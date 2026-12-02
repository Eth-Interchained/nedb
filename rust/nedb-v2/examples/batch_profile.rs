// SPDX-License-Identifier: BUSL-1.1
//! S3 profile: wall time of ONE large `put_batch` per scenario.
//! A: fresh docs, no sorted index (in-memory store)
//! B: fresh docs, sorted index live (tail-loop index inserts)
//! C: overwrite batch, sorted index live (old-object reads + removals + inserts)
//! D: fresh docs, disk-backed loose-object store (realistic I/O mix)
use nedb_engine::Db;
use serde_json::json;
use std::time::Instant;

type Op = (String, String, serde_json::Value, Vec<String>, Option<String>, Option<String>);

fn ops(range: std::ops::Range<usize>, bump: usize) -> Vec<Op> {
    range
        .map(|i| {
            (
                "docs".to_string(),
                format!("doc-{:07}", i),
                json!({ "v": (i + bump) as i64, "name": format!("doc-{}", i) }),
                Vec::new(),
                None,
                None,
            )
        })
        .collect()
}

fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000);

    // A — fresh, no index, in-memory
    let db = Db::in_memory();
    let t = Instant::now();
    db.put_batch(ops(0..n, 0)).expect("batch A");
    println!("A fresh/noidx/mem     n={}  {:8.1} ms", n, t.elapsed().as_secs_f64() * 1e3);

    // B — fresh, sorted index live, in-memory
    let db = Db::in_memory();
    db.create_sorted_index("docs", "v");
    let t = Instant::now();
    db.put_batch(ops(0..n, 0)).expect("batch B");
    println!("B fresh/idx/mem       n={}  {:8.1} ms", n, t.elapsed().as_secs_f64() * 1e3);

    // C — overwrite, sorted index live, in-memory
    let t = Instant::now();
    db.put_batch(ops(0..n, 1_000_000)).expect("batch C");
    println!("C overwrite/idx/mem   n={}  {:8.1} ms", n, t.elapsed().as_secs_f64() * 1e3);

    // D — fresh, no index, disk-backed scratch store
    let dir = std::env::temp_dir().join(format!("nedb-s3-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Db::open(&dir, None).expect("open disk db");
    let t = Instant::now();
    db.put_batch(ops(0..n, 0)).expect("batch D");
    println!("D fresh/noidx/disk    n={}  {:8.1} ms", n, t.elapsed().as_secs_f64() * 1e3);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
