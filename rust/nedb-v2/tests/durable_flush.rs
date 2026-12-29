// SPDX-License-Identifier: BUSL-1.1
use nedb_engine::Db;
use serde_json::json;
use std::{fs, sync::Arc};

/// This file's subject is the loose-object durability protocol: the tests
/// below rename and replace loose object files to simulate sync failures,
/// and the PendingFiles/MANIFEST gating they exercise exists only on the
/// v2 substrate. Pin the whole file to it (the env default is now v3).
/// The Once guarantees the variable is set before any test in this
/// process opens a database, whichever test runs first.
fn loose_substrate() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| std::env::set_var("NEDB_DAG_V3", "0"));
}

#[test]
fn a_failed_object_sync_keeps_the_old_manifest_and_retry_publishes_the_write() {
    loose_substrate();
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    let first = db.put("docs", "x", json!({"v":1}), vec![], None, None).unwrap();
    db.try_flush_all().unwrap();
    let manifest = dir.path().join("MANIFEST");
    let before = fs::read(&manifest).unwrap();
    let second = db.put("docs", "x", json!({"v":2}), vec![], None, None).unwrap();
    let hash = &second.hash;
    let path = dir.path().join("objects").join(&hash[..2]).join(&hash[2..]);
    let unavailable = path.with_extension("withheld");
    fs::rename(&path, &unavailable).unwrap();
    assert!(db.try_flush_all().is_err());
    assert_eq!(fs::read(&manifest).unwrap(), before);
    fs::rename(unavailable, path).unwrap();
    db.try_flush_all().unwrap();
    assert_ne!(fs::read(&manifest).unwrap(), before);
    drop(db);
    let db = Db::open(dir.path(), None).unwrap();
    assert_eq!(db.get("docs","x").unwrap().hash, second.hash);
    assert_eq!(db.get_as_of("docs","x",first.seq).unwrap().hash, first.hash);
    assert!(db.verify().1.is_empty());
}

#[test]
fn concurrent_explicit_flushes_reopen_every_acknowledged_version() {
    loose_substrate();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(),None).unwrap());
    let versions = std::thread::scope(|s| {
        let handles: Vec<_> = (0..4).map(|writer| {
            let db = Arc::clone(&db);
            s.spawn(move || {
                let id = format!("visit.{writer}");
                let mut saved = vec![];
                for rev in 0..6 {
                    let v = db.put("visits",&id,json!({"rev":rev}),vec![],None,None).unwrap();
                    db.try_flush_all().unwrap();
                    saved.push(v);
                }
                saved
            })
        }).collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect::<Vec<_>>()
    });
    drop(db);
    let reopened = Db::open(dir.path(),None).unwrap();
    for v in versions {
        assert_eq!(reopened.get_as_of("visits",&v.id,v.seq).unwrap().hash,v.hash);
    }
    assert!(reopened.verify().1.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn an_openable_object_that_rejects_fsync_prevents_manifest_publication() {
    use std::os::unix::fs::symlink;

    loose_substrate();
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), None).unwrap();
    let put = |value| db.put("visits", "x", json!({"v": value}), vec![], None, None).unwrap();
    put(1);
    db.try_flush_all().unwrap();
    let manifest = dir.path().join("MANIFEST");
    let durable_manifest = fs::read(&manifest).unwrap();

    let row = put(2);
    let object = dir.path().join("objects").join(&row.hash[..2]).join(&row.hash[2..]);
    let backup = object.with_extension("withheld");
    fs::rename(&object, &backup).unwrap();
    // Linux opens this device for writing and returns EINVAL from fsync.
    // Opening the contents alone would acknowledge the new MANIFEST.
    symlink("/dev/null", &object).unwrap();
    let error = db.try_flush_all().unwrap_err();
    assert_eq!(
        error.root_cause().downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(fs::read(&manifest).unwrap(), durable_manifest);

    fs::remove_file(&object).unwrap();
    fs::rename(backup, object).unwrap();
    db.try_flush_all().unwrap();
    drop(db);
    let reopened = Db::open(dir.path(), None).unwrap();
    assert_eq!(reopened.get("visits", "x").unwrap().hash, row.hash);
    assert!(reopened.verify().1.is_empty());
}
