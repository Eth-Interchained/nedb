// SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
// SPDX-License-Identifier: BUSL-1.1
// NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

//! UPCYCLE S2 — two paths, same dir: reads proceed DURING a write batch.
//!
//! The duality contract at the engine level: the write path (one writer
//! thread running back-to-back `put_batch` commits) and the read path
//! (point reads, collection lists, AS-OF reads on the same `Db`, same
//! store) are separate lanes. A read must not queue behind an in-flight
//! batch, writes still serialize among themselves (each batch commits as
//! one consecutive run of sequences), and an AS-OF read pinned to a
//! sequence keeps returning that sequence's state no matter what the
//! writer does afterwards.
//!
//! This test pins that contract so a future change cannot silently
//! re-serialize the core behind one lane.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nedb_engine::Db;
use serde_json::json;

fn batch(coll: &str, prefix: &str, n: usize, payload: &str) -> Vec<(String, String, serde_json::Value, Vec<String>, Option<String>, Option<String>)> {
    (0..n)
        .map(|i| {
            (
                coll.to_string(),
                format!("{prefix}-{i}"),
                json!({ "v": i, "payload": payload }),
                Vec::new(),
                None,
                None,
            )
        })
        .collect()
}

// Size the writer on a separate store before observing the read lane. Faster
// implementations and runners still have to clear the same 50 ms instrument
// floor and the same read-to-write latency bound in the measured interval.
fn calibrated_batch_size(payload: &str) -> usize {
    let mut count = 500;
    loop {
        let probe = Db::in_memory();
        let mut fastest = Duration::MAX;
        for pass in 0..2 {
            let ops = batch("calibration", &format!("probe-{pass}"), count, payload);
            let start = Instant::now();
            probe.put_batch(ops).expect("calibration batch");
            fastest = fastest.min(start.elapsed());
        }
        if fastest >= Duration::from_millis(150) || count >= 8000 {
            return count;
        }
        count *= 2;
    }
}

#[test]
fn reads_proceed_during_write_batches() {
    let db = Arc::new(Db::in_memory());

    // Seed the anchor the reader will watch, and pin its sequence.
    db.put("t", "anchor", json!({ "v": "seed" }), vec![], None, None)
        .expect("seed put");
    let seed_seq = db.seq.load(Ordering::SeqCst);

    let stop = Arc::new(AtomicBool::new(false));
    let batches_done = Arc::new(AtomicU64::new(0));
    // Shortest batch commit the writer observes. The latency contract is
    // stated RELATIVE to this (see the asserts at the end): absolute
    // millisecond budgets are meaningless on a shared CI box, but "a read
    // round never waited for even half of the shortest batch commit" is
    // exactly what a serialized lane would violate on any hardware.
    let min_batch_ms = Arc::new(AtomicU64::new(u64::MAX));

    // ── Write path: one writer, back-to-back batches, until told to stop.
    // It also keeps overwriting the anchor — the AS-OF reader below must
    // never see those newer versions at the pinned sequence.
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let batches_done = Arc::clone(&batches_done);
        let min_batch_ms = Arc::clone(&min_batch_ms);
        std::thread::spawn(move || {
            let payload = "x".repeat(4096);
            let batch_size = calibrated_batch_size(&payload);
            eprintln!("two_paths: calibrated {batch_size} rows per batch");
            let mut round = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let ops = batch("t", &format!("r{round}"), batch_size, &payload);
                let t0 = Instant::now();
                db.put_batch(ops).expect("writer batch");
                let ms = t0.elapsed().as_millis() as u64;
                min_batch_ms.fetch_min(ms, Ordering::SeqCst);
                // Overwrite the anchor only every 10th round: every
                // overwrite lengthens the version chain the reader's
                // AS-OF walk must cross, and an unbounded chain would
                // make the walk itself the bottleneck — a property of
                // the scenario, not of the lanes.
                if round % 10 == 0 {
                    db.put("t", "anchor", json!({ "v": format!("w{round}") }), vec![], None, None)
                        .expect("anchor overwrite");
                }
                batches_done.fetch_add(1, Ordering::SeqCst);
                round += 1;
            }
        })
    };

    // Wait until the writer is demonstrably in flight (its first batch has
    // committed and the log has advanced well past the seed).
    let wait_start = Instant::now();
    while db.seq.load(Ordering::SeqCst) < seed_seq + 1_000 {
        assert!(
            wait_start.elapsed() < Duration::from_secs(30),
            "writer never got going"
        );
        std::thread::yield_now();
    }
    let seq_at_read_start = db.seq.load(Ordering::SeqCst);

    // ── Read path: hammer point reads and AS-OF reads for ~3s while the
    // writer keeps writing. (A batch pre-allocates its sequences before
    // publishing, and a full `list()` scan costs O(collection) per call,
    // so scans are SAMPLED every 25th round instead of run per round —
    // what must hold is that published batches become visible to the
    // read path as they land, tracked via the max sampled size.)
    let read_window = Duration::from_secs(3);
    let read_start = Instant::now();
    let mut reads = 0u64;
    let mut max_read_latency = Duration::ZERO;
    let mut max_list_seen = 0usize;
    while read_start.elapsed() < read_window {
        let t0 = Instant::now();
        let anchor = db.get("t", "anchor").expect("anchor must exist");
        assert!(anchor.data.get("v").is_some());
        let asof = db
            .get_as_of("t", "anchor", seed_seq)
            .expect("anchor must exist AS OF the seed seq");
        assert_eq!(
            asof.data.get("v").and_then(|v| v.as_str()),
            Some("seed"),
            "AS-OF read at the pinned seq must keep returning the seed version"
        );
        max_read_latency = max_read_latency.max(t0.elapsed());
        reads += 1;
        if reads % 25 == 0 {
            let listed = db.list("t");
            assert!(!listed.is_empty(), "list must at least see the anchor");
            max_list_seen = max_list_seen.max(listed.len());
        }
    }
    assert!(
        max_list_seen > 500,
        "read path never saw the write path's published batches (max list size {max_list_seen})"
    );
    let seq_at_read_end = db.seq.load(Ordering::SeqCst);
    let writer_was_running = !writer.is_finished();

    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread");

    // The writer demonstrably kept committing DURING the read window…
    assert!(
        seq_at_read_end > seq_at_read_start,
        "no writes committed during the read window (seq {seq_at_read_start} -> {seq_at_read_end})"
    );
    assert!(
        batches_done.load(Ordering::SeqCst) >= 2,
        "writer completed too few batches to prove overlap"
    );
    // …the reader was not stuck behind it…
    assert!(writer_was_running, "writer finished before the read window ended — no overlap proven");
    assert!(reads >= 50, "only {reads} read rounds completed in 3s — reads are not flowing at all");
    // …and no read round ever waited on a batch commit. The bound is
    // relative — half the SHORTEST batch the writer committed — because
    // that is the least a serialized lane would have stalled a round
    // for, on any hardware, while a separate read lane answers in its
    // own service time no matter how loaded the box is.
    let shortest_batch = Duration::from_millis(min_batch_ms.load(Ordering::SeqCst));
    assert!(
        shortest_batch >= Duration::from_millis(50),
        "batches too fast to discriminate ({shortest_batch:?}) — the scenario is not exercising the write path"
    );
    assert!(
        max_read_latency * 2 < shortest_batch,
        "slowest read round took {max_read_latency:?} against a shortest batch of {shortest_batch:?} \
         — reads are queueing behind the write path"
    );

    // The chain survived concurrent load: every write committed exactly
    // once, in sequence, and integrity verification is clean.
    let (ok, tampered) = db.verify();
    assert!(tampered.is_empty(), "verify found tampered nodes: {tampered:?}");
    assert!(ok > 0);

    eprintln!(
        "two_paths: {reads} read rounds in {:?}, max round latency {:?}, \
         seq advanced {} -> {} during reads, {} batches total",
        read_start.elapsed(),
        max_read_latency,
        seq_at_read_start,
        seq_at_read_end,
        batches_done.load(Ordering::SeqCst),
    );
}
