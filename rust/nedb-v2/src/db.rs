// SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
// SPDX-License-Identifier: BUSL-1.1
// NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

//! Main DAG database — coordinates ObjectStore, IdIndex, SortedIndexes, GraphStore.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use anyhow::{Context, Result};
use dashmap::DashMap;
use serde_json::Value;
use parking_lot::RwLock;

use crate::store::{Dek, Node, ObjectStore};
use crate::index::{IdIndex, OrderedValue, SortedIndexes};
use crate::graph::GraphStore;
use crate::hydration_checkpoint::{self, Checkpoint};
use crate::migrate;

// ── A note on where diagnostics go ───────────────────────────────────────
//
// Every startup and repair message in this crate goes to STDERR, without
// exception. `nedb-engine` is a LIBRARY, and a library that writes to stdout
// is corrupting somebody else's output — it just does not find out until a
// caller needs stdout to mean something.
//
// It found out. `nesql --json status` emitted:
//
//     [nedbd] cold start — background scan will start after heap allocation
//     { "ok": true, ... }
//
// which is not JSON, so every machine consumer of that command was broken by
// a progress note. The prints were already SPLIT between the two streams
// before this — some `println!`, some `eprintln!`, a few lines apart — which
// is the tell that it was never a decision in the first place.
//
// The daemon's own banner stays on stdout. `nedbd` is an application and its
// stdout belongs to it; `Db::open` is a function anybody may call.

/// MANIFEST: cached {seq, head} written atomically after every write.
/// On startup, if MANIFEST exists and no sorted indexes need rebuilding,
/// startup is O(1) — just read this one file instead of scanning all objects.
#[derive(serde::Serialize, serde::Deserialize)]
struct Manifest {
    seq:  u64,
    head: String,
    /// Object hash of the highest-seq node at flush time. Lets `tip()` resolve the
    /// last write O(1) on a warm boot — before any scan repopulates the in-memory
    /// seq index. `#[serde(default)]` so pre-2.5.43 MANIFESTs (no field) still parse.
    #[serde(default)]
    tip_hash: String,
    /// Per-collection tip: `coll -> object hash of the highest-seq node in that
    /// collection`. Lets `tip_collection()` resolve O(1) on a warm boot, same
    /// contract as `tip_hash` for the global head. `#[serde(default)]` so
    /// pre-this-field MANIFESTs still parse (empty map — self-heals on next write
    /// or cold scan).
    #[serde(default)]
    coll_tips: std::collections::HashMap<String, String>,
}

struct HydrationService {
    dek: Option<Dek>,
    checkpoint_version: parking_lot::Mutex<Option<(u64, String)>>,
    started: AtomicBool,
    requested: AtomicBool,
    foreground_scans: AtomicU64,
    worker: std::sync::OnceLock<std::thread::Thread>,
}

/// Default cap for `since()` when the caller passes `limit == 0`. Bounds the
/// engine primitive itself so a stale/offline consumer can never force an
/// unbounded materialization — the safety lives in the core, not the HTTP layer.
pub const DEFAULT_SINCE_LIMIT: usize = 10_000;

/// One page of the changefeed returned by `since()`. The replication contract:
/// apply `nodes` in ascending seq order, advance your cursor to `to_seq`, and keep
/// paging while `has_more` is true; then attach to the live `subscribe` edge.
/// `head_seq` tells the consumer how far the log currently extends (how far behind
/// it is).
#[derive(Debug, Clone, serde::Serialize)]
pub struct SinceBatch {
    /// Writes in (`from_seq`, `to_seq`], ascending by seq.
    pub nodes:    Vec<Node>,
    /// The exclusive cursor this page started from (echoes the request).
    pub from_seq: u64,
    /// Seq of the last node in this page — the consumer's next cursor.
    pub to_seq:   u64,
    /// Current head seq of the log (latest committed write).
    pub head_seq: u64,
    /// True when more writes remain past `to_seq` (the page hit `limit`).
    pub has_more: bool,
}

/// Replication readiness snapshot. `scan_complete` is the correctness gate: until
/// the cold-scan finishes rebuilding the seq index, an old cursor passed to
/// `since()` can return a PARTIAL page and look (wrongly) like "caught up". A
/// correctness-critical consumer MUST wait for `scan_complete == true` before
/// trusting historical catch-up. `indexed_seq_min/max` report the currently
/// resolvable seq range; `tip_seq` is the log head.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ScanStatus {
    /// Cold-scan finished — historical seqs fully resolvable; catch-up is safe.
    pub scan_complete:   bool,
    /// Head seq of the log (latest committed write).
    pub tip_seq:         u64,
    /// Lowest seq currently in the seq index (0 if empty).
    pub indexed_seq_min: u64,
    /// Highest seq currently in the seq index.
    pub indexed_seq_max: u64,
    /// Number of seqs currently resolvable via the index.
    pub indexed_count:   usize,
    /// True when the seq index actually covers the log — i.e. `since()` can
    /// resolve historical seqs. DISTINCT from `scan_complete`: a warm boot is
    /// "startup complete" in O(1) precisely because it SKIPS the scan, so
    /// `scan_complete` is true while this is false and `since()` resolves
    /// nothing. Replication consumers must gate on this field, not on
    /// `scan_complete`; call `rebuild_id_index()`/`repair()` to populate it.
    pub seq_index_ready: bool,
}

pub struct Db {
    commit_gate: parking_lot::RwLock<()>,
    pub(crate) projections: crate::covering::Projections,
    grave_writes: [parking_lot::Mutex<()>; 32],
    pub objects:        ObjectStore,
    pub id_index:       IdIndex,
    /// Parsed live objects by their immutable content hashes. History and
    /// integrity operations continue to use the authoritative object store.
    hydrated_live:      Option<DashMap<String, Node>>,
    hydration_service:  Option<HydrationService>,
    /// Batch BLAKE2b verify backend resolved at open (upcycling S5):
    /// CPU by default, GPU when detected and requested. Resolution is
    /// total — opening a Db can never fail because of it.
    verify_backend:     crate::verify::VerifyBackendHandle,
    /// Deleted id → its tombstone hash. The GRAVEYARD.
    ///
    /// `id_index` answers "what is the current version of this key?", so a
    /// delete has to remove the entry from it or the row would stay visible.
    /// But that made a deleted document's whole HISTORY unreachable: `AS OF`
    /// enumerates ids from `id_index`, so the id was never considered at any
    /// sequence — even one long before the delete. Nothing was lost on disk
    /// (the tombstone node keeps a `prev` link to the full version chain); it
    /// was simply unreferenced.
    ///
    /// That contradicted the central promise: a `DELETE` is a tombstone, not
    /// an erasure. So the pointer is not dropped, it is MOVED here — the id
    /// leaves the land of the living and stays addressable in history.
    ///
    /// It is a second `IdIndex` rather than a new namespace inside the first
    /// because every operation needed — set, get, list, remove, WAL buffering,
    /// sharded on-disk layout — already exists and is already tested. A
    /// deliberately boring choice.
    pub del_index:      IdIndex,
    pub sorted_indexes: SortedIndexes,
    pub graph:          GraphStore,
    pub root:           PathBuf,
    /// Advisory exclusive lock on the data directory (`LOCK` file), held for
    /// the Db's lifetime. One process owns a durable store at a time — a
    /// second opener gets a loud refusal instead of silent split-brain (two
    /// engines with independent in-memory state on one dir: cross-process
    /// writes invisible, CAS races — the 2026-07-20 aias multi-worker session
    /// bug, caught live). Released automatically on drop AND on any process
    /// death including SIGKILL, because the flock dies with the fd. `None`
    /// for in-memory databases and under NEDB_SHARED_OPEN=1 (operator
    /// override for tooling that accepts the risk).
    _dir_lock:          Option<std::fs::File>,
    /// Dirty flag — set true when head changes, cleared after manifest flush.
    /// Decouples flush_manifest from the hot write path so concurrent writes
    /// don't serialise on 2× file I/O per PUT.
    manifest_dirty:     Arc<AtomicBool>,
    /// Serializes MANIFEST flushes. The tmp path is a single fixed file
    /// (MANIFEST.tmp), so two concurrent flushers — the background ticker
    /// and any flush_all caller — could rename the tmp out from under
    /// each other: the loser's rename failed ENOENT and its flush was
    /// dropped (seen live at Vision's boot, 2026-11-12, indexers all
    /// writing at once). One flusher at a time; the write is tiny.
    manifest_flush_lock: std::sync::Mutex<()>,
    pub seq:            AtomicU64,
    /// Cached Merkle head — updated incrementally on every write (O(1)).
    head:               RwLock<String>,
    /// `(seq, object hash)` of the most recent write (highest seq). Mirrors `head`
    /// but holds the tip's content hash, so `tip()` can resolve the last node O(1)
    /// on a warm boot when the in-memory `seq_index` is still cold. The seq rides
    /// along so concurrent writers can settle the tip by HIGHEST SEQ rather than
    /// arrival order (a slow older put must never clobber a newer tip). Only the
    /// hash is persisted in MANIFEST — format unchanged.
    tip_hash:           RwLock<(u64, String)>,
    /// Per-collection tip: `coll -> (seq, object hash)` of the highest-seq node in
    /// that collection. Kept current on every write (`update_head`, seq-guarded),
    /// restored from MANIFEST on warm boot, rebuilt by the cold scan — so
    /// `tip_collection()` is O(1) and durable across restarts in every startup
    /// regime, by construction.
    coll_tip_hash:      Arc<DashMap<String, (u64, String)>>,
    /// True once startup is fully ready (MANIFEST loaded or cold scan complete).
    /// Warm starts set this true before returning from open().
    /// Cold starts set this true in the background thread when scan completes.
    /// Writes are held with 503 until this is true; reads always proceed.
    pub startup_ready:  Arc<AtomicBool>,
    /// Seq → hash lookup for v1 compatibility. Populated by put(), put_batch(),
    /// and the cold-scan background pass. Only covers nodes from the current
    /// process session + cold-scan; older seqs not in this map cannot be resolved.
    seq_index:          Arc<DashMap<u64, String>>,
    /// Write-time → seq, sorted ascending, for wall-clock `AS OF SYSTEM TIME`
    /// resolution. Populated alongside `seq_index` (same put/cold-scan paths),
    /// so it carries the same session-scoped coverage and the same
    /// `seq_index_ready` gate. A `Vec` of `(ts, seq)` pairs rather than a map:
    /// the ONLY query it answers is "last seq at or before T", which is one
    /// binary search over a sorted array — a map would need a full key scan.
    ts_index:           Arc<std::sync::RwLock<Vec<(f64, u64)>>>,
    /// Collections already known to be registered, so the common case — every
    /// write after a collection's first — costs one lock-free map hit instead of
    /// an index lookup.
    ///
    /// A CACHE, never the answer. `collections()` reads the registry in the DAG.
    /// A stale or empty cache can only cause a redundant registry check, never a
    /// wrong namespace, which is the asymmetry that makes it safe to keep it
    /// this simple.
    known_collections:  Arc<DashMap<String, ()>>,
}

impl Db {
    /// Create a pure in-memory database — no disk I/O, no migration, instant startup.
    /// Perfect for tests, hot-cache layers, and ephemeral sessions.
    /// All data is lost when the Db is dropped.
    pub fn in_memory() -> Self {
        Self {
            objects:        ObjectStore::in_memory(),
            id_index:       IdIndex::in_memory(),
            hydrated_live:  None,
            hydration_service: None,
            verify_backend: crate::verify::select_verify_backend(
                crate::verify::VerifyPreference::from_env()),
            del_index:      IdIndex::in_memory(),
            sorted_indexes: SortedIndexes::new(),
            graph:          GraphStore::in_memory(),
            root:           std::path::PathBuf::from(":memory:"),
            _dir_lock:      None,
            projections: Default::default(),
            commit_gate: Default::default(),
            grave_writes: Default::default(),
            seq:            AtomicU64::new(0),
            head:           RwLock::new(String::new()),
            tip_hash:       RwLock::new((0, String::new())),
            coll_tip_hash:  Arc::new(DashMap::new()),
            startup_ready:  Arc::new(AtomicBool::new(true)),  // always ready
            manifest_dirty: Arc::new(AtomicBool::new(false)),
            manifest_flush_lock: std::sync::Mutex::new(()),
            seq_index:      Arc::new(DashMap::new()),
            ts_index:       Arc::new(std::sync::RwLock::new(Vec::new())),
            known_collections: Arc::new(DashMap::new()),
        }
    }

    /// Acquire the exclusive advisory lock on a durable data directory.
    /// Refuses (with the holder's pid when known) rather than allowing a
    /// second live engine on the same files. NEDB_SHARED_OPEN=1 skips the
    /// guard entirely — for tooling that knowingly accepts split-brain risk.
    ///
    /// On wasm32 there is no other process to guard against (and the wasm
    /// API is in-memory-only, which takes no lock) — fs2 has no wasm target,
    /// so this is a no-op there. Native behavior is unchanged.
    #[cfg(not(target_arch = "wasm32"))]
    fn acquire_dir_lock(db_root: &Path) -> Result<Option<std::fs::File>> {
        if std::env::var("NEDB_SHARED_OPEN").map(|v| v.trim() == "1").unwrap_or(false) {
            return Ok(None);
        }
        use fs2::FileExt as _;
        use std::io::Write as _;
        let lock_path = db_root.join("LOCK");
        let lock_file = std::fs::OpenOptions::new()
            .create(true).read(true).write(true).open(&lock_path)?;
        if lock_file.try_lock_exclusive().is_err() {
            let holder = std::fs::read_to_string(&lock_path).unwrap_or_default();
            let holder = holder.trim();
            anyhow::bail!(
                "data directory {:?} is locked by another process{} — refusing a \
                 split-brain open: a second engine on the same files cannot see this \
                 process's writes (invisible sessions, CAS races). Stop the other \
                 process, or set NEDB_SHARED_OPEN=1 only if you accept that risk.",
                db_root,
                if holder.is_empty() { String::new() } else { format!(" (pid {holder})") }
            );
        }
        // Best-effort: record our pid for the next contender's error message.
        let _ = lock_file.set_len(0);
        let _ = writeln!(&lock_file, "{}", std::process::id());
        let _ = lock_file.sync_all();
        Ok(Some(lock_file))
    }

    /// wasm32 twin of `acquire_dir_lock` (see above): no-op, no lock.
    #[cfg(target_arch = "wasm32")]
    fn acquire_dir_lock(_db_root: &Path) -> Result<Option<std::fs::File>> {
        Ok(None)
    }

    /// Open (or create) a database. Runs v1→v2 migration automatically if log.aof is present.
    pub fn open(db_root: &Path, dek: Option<Dek>) -> Result<Self> {
        let db = Self::open_configured(db_root, dek)?;
        if db.hydration_service.is_some() && !db.id_index.is_hydrated() {
            db.run_hydration_pass(|| false, true)?;
        }
        Ok(db)
    }

    /// Open a long-lived native store. A checkpoint-backed open lets requests
    /// use the store while the service hydrates the live ID index.
    pub fn open_managed(db_root: &Path, dek: Option<Dek>) -> Result<Arc<Self>> {
        let db = Arc::new(Self::open_configured(db_root, dek)?);
        Self::start_hydration_service(&db);
        Ok(db)
    }

    fn open_configured(db_root: &Path, dek: Option<Dek>) -> Result<Self> {
        // Nitro hydration is DEFAULT ON since the speed-flag-defaults
        // release. Explicit opt-out: `NITRO_NEDB_HYDRATION=false`
        // (or 0/off/no) → the pre-hydration open path.
        let hydrate = match std::env::var("NITRO_NEDB_HYDRATION") {
            Err(_) => true,
            Ok(value) => {
                let value = value.trim();
                !(value == "0" || value.eq_ignore_ascii_case("false")
                    || value.eq_ignore_ascii_case("off")
                    || value.eq_ignore_ascii_case("no"))
            }
        };
        Self::open_with_hydration(db_root, dek, hydrate)
    }

    fn open_with_hydration(db_root: &Path, dek: Option<Dek>, hydrate: bool) -> Result<Self> {
        Self::open_with_hydration_substrate(db_root, dek, hydrate, None)
    }

    /// `open_with_hydration` with the object substrate chosen explicitly
    /// (`Some(true)` = v3 segments, `Some(false)` = v2 loose objects)
    /// instead of from `NEDB_DAG_V3`. Crate-internal: the seam unit tests
    /// use to pin a substrate per store — the env var is process-global,
    /// so a threaded test run cannot set it safely.
    pub(crate) fn open_with_hydration_substrate(
        db_root: &Path,
        dek: Option<Dek>,
        hydrate: bool,
        use_segments: Option<bool>,
    ) -> Result<Self> {
        crate::durability::create_database_dir(db_root)?;

        // Split-brain guard FIRST — refuse before touching any store state.
        let dir_lock = Self::acquire_dir_lock(db_root)?;

        let objects        = match use_segments {
            Some(b) => ObjectStore::new_with_substrate(db_root, dek.clone(), b)?,
            None => ObjectStore::new(db_root, dek.clone())?,
        };
        let id_index       = IdIndex::new(db_root)?;
        // The graveyard lives under its own root so it shares no path with the
        // live index and cannot be confused with it by any existing reader.
        let del_index      = IdIndex::new(&db_root.join("graveyard"))?;
        let sorted_indexes = SortedIndexes::new();
        let graph          = GraphStore::new(db_root)?;

        let mut db = Self {
            objects,
            id_index,
            hydrated_live: None,
            hydration_service: None,
            verify_backend: crate::verify::select_verify_backend(
                crate::verify::VerifyPreference::from_env()),
            del_index,
            sorted_indexes,
            graph,
            root: db_root.to_path_buf(),
            _dir_lock: dir_lock,
            projections: Default::default(),
            commit_gate: Default::default(),
            grave_writes: Default::default(),
            seq:  AtomicU64::new(0),
            head: RwLock::new(String::new()),
            tip_hash: RwLock::new((0, String::new())),
            coll_tip_hash: Arc::new(DashMap::new()),
            startup_ready:  Arc::new(AtomicBool::new(false)),
            manifest_dirty: Arc::new(AtomicBool::new(false)),
            manifest_flush_lock: std::sync::Mutex::new(()),
            seq_index:      Arc::new(DashMap::new()),
            ts_index:       Arc::new(std::sync::RwLock::new(Vec::new())),
            known_collections: Arc::new(DashMap::new()),
        };

        // Auto-migrate v1 → v2 if needed (pass DEK so encrypted AOFs convert correctly)
        migrate::migrate_if_needed(
            db_root,
            &db.objects,
            &db.id_index,
            &db.sorted_indexes,
            &db.graph,
            dek.as_ref(),
        )?;

        // Fast startup: load seq+head from MANIFEST if no sorted indexes need rebuilding.
        // Falls back to full object scan only when necessary (first open, or post-migration).
        db.startup_rebuild()?;

        if hydrate && db._dir_lock.is_some() {
            let live = DashMap::new();
            let checkpoint = match hydration_checkpoint::load(&db.root, dek.as_ref()) {
                Ok(checkpoint) => checkpoint,
                Err(err) => {
                    eprintln!("nedb: ignoring live hydration checkpoint: {err}");
                    None
                }
            };
            let checkpoint_version = if let Some(checkpoint) = checkpoint {
                // A checkpoint is only a hash cache. Point reads still look up
                // the current ID through the canonical index and can only see
                // a cached object if its immutable hash is still requested.
                eprintln!("nedb: loaded {} live hydration checkpoint objects", checkpoint.nodes.len());
                for node in checkpoint.nodes {
                    live.insert(node.hash.clone(), node);
                }
                db.id_index.prepare_background_hydration();
                Some((checkpoint.seq, checkpoint.head))
            } else {
                db.id_index.hydrate(|| false, |coll, id, hash| {
                    let node = db.read_hydrated_object(coll, id, hash)?;
                    live.insert(hash.to_owned(), node);
                    Ok(())
                })?;
                None
            };
            db.hydrated_live = Some(live);
            db.hydration_service = Some(HydrationService {
                dek,
                checkpoint_version: parking_lot::Mutex::new(checkpoint_version),
                started: AtomicBool::new(false),
                requested: AtomicBool::new(false),
                foreground_scans: AtomicU64::new(0),
                worker: std::sync::OnceLock::new(),
            });
            if db.id_index.is_hydrated() {
                if let Err(err) = db.refresh_hydration_checkpoint() {
                    eprintln!("nedb: could not save live hydration checkpoint: {err}");
                }
            }
        }

        Ok(db)
    }

    fn read_hydrated_object(&self, coll: &str, id: &str, hash: &str) -> Result<Node> {
        let node = self.objects.read(hash)?;
        anyhow::ensure!(node.coll == coll && node.id == id,
            "invalid pointer for live id {coll}/{id} while hydrating");
        Ok(node)
    }

    /// Start the worker once after an owned binding or server publishes its Db.
    /// Checkpoint opens return without walking the ID leaves. Until their
    /// snapshot is published, requests resolve IDs through the normal index.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn start_hydration_service(db: &Arc<Self>) {
        let Some(service) = &db.hydration_service else { return };
        if service.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(db);
        std::thread::spawn(move || {
            use std::time::{Duration, Instant};
            if let Some(db) = weak.upgrade() {
                if let Some(service) = &db.hydration_service {
                    let _ = service.worker.set(std::thread::current());
                }
            }
            let mut refresh_after = Instant::now() + Duration::from_secs(7);
            while let Some(db) = weak.upgrade() {
                let refresh = Instant::now() >= refresh_after;
                if let Err(err) = db.run_hydration_pass(|| Arc::strong_count(&db) == 1, refresh) {
                    eprintln!("nedb: live hydration service: {err}");
                }
                if refresh {
                    refresh_after = Instant::now() + Duration::from_secs(7);
                }
                drop(db);
                std::thread::park_timeout(Duration::from_secs(1));
            }
        });
    }

    #[cfg(target_arch = "wasm32")]
    pub fn start_hydration_service(_db: &Arc<Self>) {}

    /// Queue an asynchronous checkpoint write even if the head is unchanged.
    /// Multiple requests before a write starts coalesce into that write.
    pub fn request_hydration_checkpoint(&self) -> bool {
        let Some(service) = &self.hydration_service else { return false };
        if !service.started.load(Ordering::Acquire) {
            return false;
        }
        service.requested.store(true, Ordering::Release);
        if let Some(worker) = service.worker.get() {
            worker.unpark();
        }
        true
    }

    fn run_hydration_pass(&self, cancelled: impl Fn() -> bool + Sync, refresh: bool) -> Result<()> {
        let mut published_now = false;
        let mut refresh_coverage = false;
        if !self.id_index.is_hydrated() {
            let Some(live) = &self.hydrated_live else { return Ok(()) };
            // Loads now run in parallel (see IdIndex::hydrate), so the
            // progress counter is atomic; the yield cadence is unchanged.
            let checked = AtomicUsize::new(0);
            let service = self.hydration_service.as_ref().expect("checkpoint service");
            let yield_to_reads = || {
                while self.id_index.pointers_ready() && service.foreground_scans.load(Ordering::Acquire) != 0 {
                    if cancelled() { return true; }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                cancelled()
            };
            let loaded_missing = AtomicBool::new(false);
            let hydrated = self.id_index.hydrate(yield_to_reads, |coll, id, hash| {
                let node = match self.read_hydrated_object(coll, id, hash) {
                    Ok(node) => node,
                    Err(error) => {
                        // Verification is of the canonical object, including
                        // any cached copy that served a read before this pass.
                        live.remove(hash);
                        loaded_missing.store(true, Ordering::Relaxed);
                        hydration_checkpoint::invalidate(&self.root);
                        return Err(error);
                    }
                };
                if live.insert(hash.to_owned(), node).is_none() {
                    loaded_missing.store(true, Ordering::Relaxed);
                }
                if checked.fetch_add(1, Ordering::Relaxed) % 128 == 0 {
                    std::thread::yield_now();
                }
                Ok(())
            });
            let coverage_changed = loaded_missing.load(Ordering::Relaxed);
            if coverage_changed {
                // Remember changes if cancellation or an invalid canonical
                // object prevented this pass from completing.
                *service.checkpoint_version.lock() = None;
            }
            published_now = hydrated?;
            if !published_now {
                return Ok(());
            }
            let mut removed_stale = false;
            live.retain(|hash, node| {
                let keep = self.id_index.get(&node.coll, &node.id).as_ref() == Some(hash);
                removed_stale |= !keep;
                keep
            });
            refresh_coverage = removed_stale || coverage_changed;
            if removed_stale {
                *service.checkpoint_version.lock() = None;
            }
            eprintln!("nedb: live ID hydration ready ({} cached objects)", live.len());
        }
        if !cancelled() {
            let Some(service) = &self.hydration_service else { return Ok(()) };
            let requested = service.requested.swap(false, Ordering::AcqRel);
            let forced = requested || refresh_coverage;
            if forced || published_now || refresh {
                let written = self.try_refresh_hydration_checkpoint(forced);
                if forced && !matches!(written, Ok(true)) {
                    service.requested.store(true, Ordering::Release);
                }
                written?;
            }
        }
        Ok(())
    }

    /// Refresh a disposable hash cache after changes. It is safe for the
    /// snapshot to lag a write: no saved ID mapping is loaded on restart.
    pub fn refresh_hydration_checkpoint(&self) -> Result<()> {
        self.try_refresh_hydration_checkpoint(false).map(|_| ())
    }

    fn try_refresh_hydration_checkpoint(&self, force: bool) -> Result<bool> {
        let Some(service) = &self.hydration_service else { return Ok(false) };
        if !self.id_index.is_hydrated() {
            return Ok(false);
        }
        let mut checkpoint_version = service.checkpoint_version.lock();
        let version = (self.seq.load(Ordering::Acquire), self.head());
        if !force && checkpoint_version.as_ref() == Some(&version) {
            return Ok(false);
        }
        let hashes = self.id_index.live_hashes_snapshot().unwrap_or_default();
        let nodes = hashes.iter().map(|hash| self.read_live(hash)).collect::<Option<Vec<_>>>();
        if self.seq.load(Ordering::Acquire) != version.0 || self.head() != version.1 {
            return Ok(false);
        }
        let nodes = nodes.ok_or_else(|| anyhow::anyhow!("live object unavailable while refreshing hydration checkpoint"))?;
        let checkpoint = Checkpoint { seq: version.0, head: version.1.clone(), nodes };
        hydration_checkpoint::write(&self.root, service.dek.as_ref(), &checkpoint)?;
        if force || checkpoint_version.is_none() {
            eprintln!("nedb: saved live hydration checkpoint ({} objects, next seq {})",
                checkpoint.nodes.len(), checkpoint.seq);
        }
        *checkpoint_version = Some(version);
        Ok(true)
    }

    /// Smart startup:
    /// - Warm (MANIFEST exists): O(1) load → startup_ready = true immediately.
    /// - Cold (no MANIFEST): start server immediately, run scan in background thread.
    ///   Writes return 503 until scan completes; reads always proceed.
    fn startup_rebuild(&mut self) -> Result<()> {
        let manifest_path = self.root.join("MANIFEST");
        let needs_index_rebuild = !self.sorted_indexes.is_empty();

        // Warm path: MANIFEST + no sorted indexes to rebuild → instant start
        if manifest_path.exists() && !needs_index_rebuild {
            if let Some(m) = fs::read_to_string(&manifest_path)
                .ok()
                .and_then(|s| serde_json::from_str::<Manifest>(&s).ok())
            {
                // Self-heal: MANIFEST with an empty or short head is corrupt/stale.
                // Fall through to cold scan so the head is rebuilt correctly from objects.
                if m.head.len() < 8 {
                    eprintln!("  [nedbd] MANIFEST head invalid (len={}), self-healing via cold scan", m.head.len());
                } else {
                    // Pre-2.5.43 MANIFEST (no persisted tip): warm-boot ANYWAY.
                    //
                    // The old policy forced a full cold scan "once to upgrade" —
                    // on multi-million-object embedded stores (itcd -dagv3:
                    // 1.7M+ objects per database) that scan is hours of random
                    // reads on seek-bound media, it races the host's own boot
                    // I/O, and if the process exits before it completes the
                    // NEXT boot pays it again — a permanent boot tax for
                    // exactly the deployments that can least afford it. And it
                    // buys nothing that can't heal lazily: seq + head in the
                    // old MANIFEST are perfectly valid, and flush_manifest
                    // writes tip_hash + coll_tips from live state, so the very
                    // first write + flush after boot upgrades the MANIFEST
                    // organically. Until then tip()/tip_collection() simply
                    // return None on this boot — exactly their documented
                    // behavior for an unresolvable tip — and every other read
                    // and write path is unaffected.
                    if m.tip_hash.is_empty() {
                        eprintln!("  [nedbd] MANIFEST predates durable tip() — warm boot; tip()/tip_collection() heal on first flush (no forced scan)");
                    }
                    self.seq.store(m.seq, Ordering::SeqCst); // m.seq is already the next-to-assign counter
                    *self.head.write() = m.head.clone();
                    // The tip's seq is the last ASSIGNED seq (m.seq is next-to-assign).
                    *self.tip_hash.write() = (m.seq.saturating_sub(1), m.tip_hash.clone());
                    for (coll, hash) in &m.coll_tips {
                        // Per-coll seqs aren't persisted (MANIFEST format unchanged);
                        // seed 0 — every future write has seq >= m.seq > 0 and wins,
                        // and nothing older than the persisted tip can ever arrive
                        // because the seq counter resumes at m.seq.
                        self.coll_tip_hash.insert(coll.clone(), (0, hash.clone()));
                    }
                    self.startup_ready.store(true, Ordering::SeqCst);
                    eprintln!("  [nedbd] warm start — seq={} head={}... tip={}...",
                        m.seq, &m.head[..8],
                        if m.tip_hash.is_empty() { "(pre-2.5.43, heals on flush)" }
                        else { &m.tip_hash[..8.min(m.tip_hash.len())] });
                    return Ok(());
                }
            } else {
                eprintln!("  [nedbd] MANIFEST corrupt or missing, falling back to cold scan");
            }
        }

        // Cold path: mark as not ready, return immediately.
        // The actual background scan is started by Db::start_cold_scan(arc)
        // which is called from Manager::open_all() AFTER Arc::new(db) — when
        // the Db is heap-allocated and its field addresses are permanently stable.
        // Capturing field addresses here would cause UB: Db moves on return.
        eprintln!("  [nedbd] cold start — background scan will start after heap allocation");
        Ok(())
    }

    /// Call this from Manager::open_all() after Arc::new(db).
    /// Spawns the cold scan background thread with stable heap addresses.
    /// No-op if startup is already complete (warm start).
    pub fn start_cold_scan(self_arc: Arc<Self>) {
        if self_arc.startup_ready.load(Ordering::SeqCst) {
            return; // warm start — already ready
        }
        // Fast path: if the database is empty (new or just created), skip the
        // background thread entirely. No objects to scan = instant startup.
        if self_arc.objects.all_hashes().next().is_none() {
            self_arc.startup_ready.store(true, Ordering::SeqCst);
            return;
        }
        eprintln!("  [nedbd] cold start — background scan starting, server accepting reads now");
        std::thread::spawn(move || {
            let db = self_arc;
            cold_scan_background_arc(db);
        });
    }

    /// Rebuild the id index from the object store, synchronously.
    ///
    /// Every object carries its own `coll`, `id` and `seq`, so the id index is
    /// fully derivable: for each (coll, id) the highest seq wins. Use this to
    /// recover a database whose id-index WAL never reached disk — the objects
    /// are intact and verify, but `list()`/`get()` return nothing.
    ///
    /// Idempotent, and safe on a healthy store (it rewrites the same winners).
    /// Returns the number of entries written. Flushes before returning.
    pub fn rebuild_id_index(&self) -> Result<usize> {
        let hashes: Vec<String> = self.objects.all_hashes().collect();
        let mut nodes: Vec<Node> = Vec::with_capacity(hashes.len());
        for h in &hashes {
            if let Ok(node) = self.objects.read(h) {
                self.seq_index.insert(node.seq, node.hash.clone());
                nodes.push(node);
            }
        }
        let written = rebuild_id_index_from_nodes(self, &nodes);

        // The wall-clock index rides the same repair: it is derivable from
        // the same objects, and a store repaired for `since()` should answer
        // wall-clock `AS OF` too — not half of its history contract.
        {
            let mut pairs: Vec<(f64, u64)> = nodes.iter().map(|n| (n.ts, n.seq)).collect();
            pairs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then(a.1.cmp(&b.1)));
            if let Ok(mut idx) = self.ts_index.write() {
                *idx = pairs;
            }
        }

        // Per-collection tips, so tip_collection() resolves after a repair.
        let mut coll_max: std::collections::HashMap<String, (u64, String)> =
            std::collections::HashMap::new();
        for node in &nodes {
            coll_max
                .entry(node.coll.clone())
                .and_modify(|cur| {
                    if node.seq > cur.0 {
                        *cur = (node.seq, node.hash.clone());
                    }
                })
                .or_insert((node.seq, node.hash.clone()));
        }
        for (coll, (seq, hash)) in coll_max {
            self.coll_tip_hash.insert(coll, (seq, hash));
        }

        let max_seq = nodes.iter().map(|n| n.seq).max().unwrap_or(0);
        // Keep the seq counter ahead of everything we just found, so the next
        // write cannot reuse a seq that already exists in the log.
        let next = max_seq + 1;
        if !nodes.is_empty() && self.seq.load(Ordering::SeqCst) < next {
            self.seq.store(next, Ordering::SeqCst);
        }

        // Recompute head + tip through the shared implementation, so a repaired
        // database reopens WARM with a valid MANIFEST instead of coming back up
        // cold with an empty head (which reads as corruption to the next boot).
        if !nodes.is_empty() {
            recompute_head_and_tip(self, hashes, max_seq);
        }

        self.try_flush_all()?;
        Ok(written)
    }

    /// Full repair: rebuild the seq index and the id index from objects, even on
    /// a WARM store, then flush.
    ///
    /// [`start_cold_scan`] deliberately no-ops when startup is already complete,
    /// which meant the documented repair path ("idempotent — a no-op on a warm
    /// store, a full self-heal on a stale MANIFEST") could never repair a
    /// database that had a valid MANIFEST and a damaged id index. This is the
    /// forcing entry point; `start_cold_scan` keeps its O(1) warm-boot contract.
    pub fn repair(&self) -> Result<usize> {
        self.rebuild_id_index()
    }

    /// Write a document. Returns the new node with its content hash set.
    ///
    /// Refuses an unusable or engine-owned collection name, and registers the
    /// collection if this is its first write — so that "this collection exists"
    /// becomes a durable fact at the moment it becomes true, rather than an
    /// inference drawn later from whatever the storage layer happens to have
    /// lying around.
    pub fn put(
        &self,
        coll: &str,
        id: &str,
        data: Value,
        caused_by: Vec<String>,
        valid_from: Option<String>,
        valid_to:   Option<String>,
    ) -> Result<Node> {
        crate::namespace::validate_writable(coll)?;
        self.ensure_collection(coll)?;
        self.put_unchecked(coll, id, data, caused_by, valid_from, valid_to)
    }

    /// The write itself, with no namespace policy applied.
    ///
    /// Exists so the engine can write its own reserved records through exactly
    /// the same path user data takes — same object store, same version chain,
    /// same Merkle head. A registry that was written by a side channel would be
    /// a registry `verify()` does not cover.
    pub(crate) fn put_unchecked(
        &self,
        coll: &str,
        id: &str,
        data: Value,
        caused_by: Vec<String>,
        valid_from: Option<String>,
        valid_to:   Option<String>,
    ) -> Result<Node> {
        let _publication = self.commit_gate.read();
        let seq  = self.seq.fetch_add(1, Ordering::SeqCst);
        let prev = self.id_index.get(coll, id);

        // Remove old node from sorted indexes (it's being superseded).
        // Skip the old-object disk read entirely when no sorted index exists —
        // the read (open + BLAKE2b verify + optional AES-GCM decrypt + JSON
        // parse) was pure waste in the common unindexed case, ~2x read
        // amplification on every update (the itcd chainstate shape).
        if !self.sorted_indexes.is_empty() {
            if let Some(old_hash) = &prev {
                if let Ok(old_node) = self.objects.read(old_hash) {
                    if let Value::Object(ref obj) = old_node.data {
                        for (field, value) in obj {
                            self.sorted_indexes.remove(coll, field, value, old_hash);
                        }
                    }
                }
            }
        }

        let mut node = Node {
            id:         id.to_string(),
            coll:       coll.to_string(),
            seq,
            data:       data.clone(),
            prev,
            caused_by:  caused_by.clone(),
            ts:         now(),
            valid_from,
            valid_to,
            hash:       String::new(),
        };

        // Write to object store (atomic, content-addressed)
        let hash = self.objects.write(&mut node)?;
        self.seq_index.insert(seq, hash.clone());
        self.ts_index_push(node.ts, seq);

        // Update id index (atomic file)
        self.publish_live(&node)?;

        // Update sorted indexes
        if let Value::Object(ref obj) = data {
            for (field, value) in obj {
                if self.sorted_indexes.has(coll, field) {
                    self.sorted_indexes.insert(coll, field, value, &hash);
                }
            }
        }

        // Write causal graph edges
        for cause in &caused_by {
            self.graph.add_edge(&hash, "caused_by", cause)?;
            self.graph.add_edge(cause, "caused_by_rev", &hash)?;
        }

        // Update running Merkle head: O(1) chain, no full recompute.
        // new_head = BLAKE2b(prev_head || seq_bytes || new_object_hash)
        self.update_head(coll, seq, &hash);

        Ok(node)
    }

    // ── Collection registry ───────────────────────────────────────────────
    //
    // See `crate::namespace` for why a collection's existence has to be a
    // recorded event rather than an inference from storage.

    /// Record that a collection exists, if that is not already recorded.
    ///
    /// Idempotent, and cheap after the first write to a given collection: a
    /// `DashMap` hit. On a miss it consults the registry itself before writing,
    /// so reopening a database does not re-register everything in it.
    pub(crate) fn ensure_collection(&self, coll: &str) -> Result<()> {
        // Fast path: already known, no locking at all. This is every write
        // after a collection's first.
        if self.known_collections.contains_key(coll) {
            return Ok(());
        }

        // Slow path, taken once per collection per process. The entry lock is
        // held across the registry write ON PURPOSE: registration has to be
        // exactly-once, and a check-then-write without it is a race that N
        // concurrent first-writers all win.
        //
        // That race was not hypothetical. Four threads writing into a fresh
        // collection each saw it as unregistered and each appended a registry
        // record — harmless to the ANSWER (same id, the version chain just
        // grows) but four seqs and four nodes spent on one fact, and on a
        // wide parallel ingest it would be one per writer. A concurrency test
        // asserting exact sequence counts is what caught it.
        //
        // Holding a shard lock across I/O is safe here because nothing in the
        // write path touches `known_collections`, so there is no path back
        // into this map to deadlock against.
        use dashmap::mapref::entry::Entry;
        match self.known_collections.entry(coll.to_string()) {
            Entry::Occupied(_) => Ok(()),
            Entry::Vacant(slot) => {
                if let Some(rec) = self.get(crate::namespace::COLLECTIONS, coll) {
                    // Registered in a previous process. Revive it if it was
                    // dropped and is being written to again — a write is an
                    // unambiguous assertion that the caller means for this
                    // collection to exist.
                    if rec.data.get("dropped").and_then(|v| v.as_bool()).unwrap_or(false) {
                        self.write_collection_record(coll, false)?;
                    }
                } else {
                    self.write_collection_record(coll, false)?;
                }
                slot.insert(());
                Ok(())
            }
        }
    }

    /// Append a registry record. Creation and drop are the same shape, because
    /// they are the same kind of event: an assertion, at a sequence, about
    /// whether a name is currently live. The `prev` chain makes the history of
    /// that name walkable by exactly the machinery that walks every other
    /// document's history.
    fn write_collection_record(&self, coll: &str, dropped: bool) -> Result<()> {
        let seq = self.seq.load(Ordering::SeqCst);
        self.put_unchecked(
            crate::namespace::COLLECTIONS,
            coll,
            serde_json::json!({ "name": coll, "dropped": dropped, "at_seq": seq }),
            vec![], None, None,
        )?;
        Ok(())
    }

    /// Every collection that currently exists.
    ///
    /// THE authoritative answer, and the one a state root must commit to.
    /// Invariant across storage backends and independent of flush timing,
    /// because it reads recorded events rather than directory entries.
    ///
    /// An empty-but-created collection is present here. That is the whole
    /// point: a database where `orders` was created and then emptied is not the
    /// same database as one where `orders` never existed, and a root that
    /// cannot tell them apart is not committing to the namespace.
    pub fn collections(&self) -> Vec<String> {
        let mut live: Vec<String> = self.id_index
            .list_ids(crate::namespace::COLLECTIONS)
            .into_iter()
            .filter(|name| {
                self.get(crate::namespace::COLLECTIONS, name)
                    .map(|rec| !rec.data.get("dropped")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false))
                    .unwrap_or(false)
            })
            .collect();
        live.sort();
        live
    }

    /// Which collections existed as of a sequence. The namespace is versioned
    /// for free, because the registry is ordinary documents in the DAG.
    pub fn collections_as_of(&self, target_seq: u64) -> Vec<String> {
        let mut live: Vec<String> = self
            .list_ids_including_deleted(crate::namespace::COLLECTIONS)
            .into_iter()
            .filter(|name| {
                self.get_as_of(crate::namespace::COLLECTIONS, name, target_seq)
                    .map(|rec| !rec.data.get("dropped")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false))
                    .unwrap_or(false)
            })
            .collect();
        live.sort();
        live
    }

    /// Drop a collection: record that the name is no longer live.
    ///
    /// A TOMBSTONE, not an erasure — the same contract `delete` already has for
    /// documents. The registry keeps the name, marked dropped, so `AS OF`
    /// before the drop still reports the collection as having existed, and a
    /// later root can distinguish "dropped" from "never created".
    ///
    /// Documents are left where they are. Reclaiming them is `compact`'s job
    /// and an operator's explicit decision; quietly destroying history behind a
    /// namespace operation is exactly the behaviour the engine refuses to have.
    ///
    /// Returns false when the collection was not live to begin with.
    pub fn drop_collection(&self, coll: &str) -> Result<bool> {
        crate::namespace::validate_writable(coll)?;
        let live = self.get(crate::namespace::COLLECTIONS, coll)
            .map(|rec| !rec.data.get("dropped")
                .and_then(|v| v.as_bool())
                .unwrap_or(false))
            .unwrap_or(false);
        if !live {
            return Ok(false);
        }
        self.write_collection_record(coll, true)?;
        self.known_collections.remove(coll);
        Ok(true)
    }

    // ── State roots ───────────────────────────────────────────────────────
    //
    // See `crate::root` for the format and for why the leaves are logical
    // content rather than object hashes.

    /// Every live document, as the material a root is computed from.
    fn live_records(&self) -> Vec<Node> {
        let mut out = Vec::new();
        for coll in self.collections() {
            for id in self.id_index.list_ids(&coll) {
                if let Some(n) = self.get(&coll, &id) {
                    out.push(n);
                }
            }
        }
        out
    }

    /// The database's current state root.
    ///
    /// A stateless recomputation over live state, not a maintained tree. That
    /// is a deliberate v1 choice: an incrementally-updated Merkle tree is a
    /// second source of truth that can silently drift from the first, and the
    /// cost of being wrong about a root is much higher than the cost of
    /// recomputing one.
    pub fn state_root(&self) -> std::result::Result<crate::root::StateRoot, String> {
        let colls = self.collections();
        let nodes = self.live_records();
        let refs: Vec<crate::root::RecordRef<'_>> = nodes.iter()
            .map(|n| crate::root::RecordRef {
                coll: &n.coll,
                id: &n.id,
                data: &n.data,
                valid_from: n.valid_from.as_deref(),
                valid_to: n.valid_to.as_deref(),
            })
            .collect();
        crate::root::compute(&colls, &refs)
    }

    /// The state root as of a sequence.
    ///
    /// Reuses the same enumeration `AS OF` queries already use — live ids plus
    /// the graveyard — so a historical root sees exactly what a historical
    /// query would see. Anything else would be a root for a state no query can
    /// return.
    ///
    /// `None` when the material is gone: `compact` prunes superseded versions,
    /// and a root over history that has been discarded cannot be recomputed.
    /// Reported as unavailable rather than approximated.
    pub fn state_root_as_of(&self, target_seq: u64)
        -> std::result::Result<crate::root::StateRoot, String>
    {
        let colls = self.collections_as_of(target_seq);
        let mut nodes = Vec::new();
        for coll in &colls {
            for id in self.list_ids_including_deleted(coll) {
                if let Some(n) = self.get_as_of(coll, &id, target_seq) {
                    nodes.push(n);
                }
            }
        }
        let refs: Vec<crate::root::RecordRef<'_>> = nodes.iter()
            .map(|n| crate::root::RecordRef {
                coll: &n.coll,
                id: &n.id,
                data: &n.data,
                valid_from: n.valid_from.as_deref(),
                valid_to: n.valid_to.as_deref(),
            })
            .collect();
        crate::root::compute(&colls, &refs)
    }

    // ── Persisted root records ────────────────────────────────────────────

    /// Persist the state root as of a sequence.
    ///
    /// Creation and BACKFILL are the same operation with different arguments,
    /// and they are deliberately not the same COMMAND: `at_seq` at the tip is
    /// O(live state), while `at_seq` in the past is O(live state) plus a
    /// version-chain walk per document. Hiding the second behind something
    /// that looks like the first is how an operator discovers the cost by
    /// waiting.
    pub fn create_root_at(&self, at_seq: u64) -> Result<crate::root::RootRecord> {
        let computed = self.state_root_as_of(at_seq)
            .map_err(|e| anyhow::anyhow!("compute root at seq {}: {}", at_seq, e))?;
        let rec = crate::root::RootRecord { at_seq, root: computed };
        let data = serde_json::to_value(&rec)?;
        self.put_unchecked(
            crate::namespace::ROOTS,
            &crate::namespace::seq_id(at_seq),
            data, vec![], None, None,
        )?;
        Ok(rec)
    }

    /// Persist the state root at the current tip.
    pub fn create_root(&self) -> Result<crate::root::RootRecord> {
        // The tip is the last ASSIGNED seq, so one below the next one out.
        let tip = self.seq.load(Ordering::SeqCst).saturating_sub(1);
        self.create_root_at(tip)
    }

    /// A persisted root record, if one was taken at this sequence.
    pub fn get_root(&self, at_seq: u64) -> Option<crate::root::RootRecord> {
        let n = self.get(crate::namespace::ROOTS, &crate::namespace::seq_id(at_seq))?;
        serde_json::from_value(n.data).ok()
    }

    /// Every persisted root, oldest first.
    pub fn list_roots(&self) -> Vec<crate::root::RootRecord> {
        self.id_index
            .list_ids(crate::namespace::ROOTS)
            .into_iter()
            .filter_map(|id| self.get(crate::namespace::ROOTS, &id))
            .filter_map(|n| serde_json::from_value::<crate::root::RootRecord>(n.data).ok())
            .collect()
    }

    /// Check a persisted root against a fresh recomputation.
    ///
    /// Two INDEPENDENT facts, reported independently:
    ///
    ///   - the record exists and is well-formed
    ///   - the history needed to recompute it is still here
    ///
    /// A persisted root may outlive the material that produced it — `compact`
    /// discards superseded versions, and after that a historical root is a
    /// perfectly valid record of something no longer reconstructable. Folding
    /// that into PASS would claim a verification that did not happen, and
    /// folding it into FAIL would report tampering that did not occur. So it
    /// is neither.
    pub fn verify_root(&self, at_seq: u64) -> crate::root::RootVerification {
        let record = match self.get_root(at_seq) {
            None => return crate::root::RootVerification {
                at_seq,
                record: crate::root::RecordStatus::Missing,
                recomputation: crate::root::Recomputation::NotAttempted,
                recomputed: None,
            },
            Some(r) => r,
        };
        if record.root.version != "state_root_v1" {
            return crate::root::RootVerification {
                at_seq,
                record: crate::root::RecordStatus::UnknownVersion(record.root.version.clone()),
                recomputation: crate::root::Recomputation::NotAttempted,
                recomputed: None,
            };
        }
        // The floor is the oldest sequence still reconstructable. Below it the
        // material is gone and a mismatch would say nothing about integrity.
        if at_seq < self.history_floor() {
            return crate::root::RootVerification {
                at_seq,
                record: crate::root::RecordStatus::Valid,
                recomputation: crate::root::Recomputation::Unavailable(crate::root::UnavailableReason::HistoryPruned),
                recomputed: None,
            };
        }
        match self.state_root_as_of(at_seq) {
            Err(e) => crate::root::RootVerification {
                at_seq,
                record: crate::root::RecordStatus::Valid,
                recomputation: crate::root::Recomputation::Unavailable(crate::root::UnavailableReason::Other(e)),
                recomputed: None,
            },
            Ok(fresh) => {
                let agrees = fresh.state_root == record.root.state_root;
                crate::root::RootVerification {
                    at_seq,
                    record: crate::root::RecordStatus::Valid,
                    recomputation: if agrees {
                        crate::root::Recomputation::Matches
                    } else {
                        crate::root::Recomputation::Differs
                    },
                    recomputed: Some(fresh),
                }
            }
        }
    }

    /// The oldest sequence whose state can still be reconstructed.
    ///
    /// 0 until something prunes. `compact` records where it cut, because after
    /// it runs the engine cannot otherwise tell "this sequence had no writes"
    /// from "this sequence's writes were discarded" — and those two answers
    /// differ by whether a failed verification means anything.
    pub fn history_floor(&self) -> u64 {
        self.get(crate::namespace::META, "history_floor")
            .and_then(|n| n.data.get("floor").and_then(|v| v.as_u64()))
            .unwrap_or(0)
    }

    /// Declare where reconstructable history begins.
    ///
    /// Public because pruning is not only something `compact` does: an
    /// operator who restores from a trimmed backup, or ships a database with
    /// its early segments removed, has pruned history that the engine has no
    /// way to notice. Without a way to say so, every historical root in that
    /// database would fail verification as if it had been tampered with.
    ///
    /// MONOTONIC. The floor may rise and may never fall, because lowering it
    /// asserts that history exists which demonstrably does not — and the first
    /// thing that assertion does is turn an honest "unavailable" into a
    /// confident, wrong "mismatch".
    pub fn set_history_floor(&self, floor: u64) -> Result<()> {
        let current = self.history_floor();
        if floor < current {
            anyhow::bail!(
                "refusing to lower the history floor from {} to {}: the floor records \
                 what was DISCARDED, and material does not come back. Lowering it would \
                 make the engine attempt recomputations it cannot perform and report the \
                 failures as mismatches.",
                current, floor
            );
        }
        if floor == current {
            return Ok(());
        }
        self.write_history_floor(floor)
    }

    fn write_history_floor(&self, floor: u64) -> Result<()> {
        self.put_unchecked(
            crate::namespace::META, "history_floor",
            serde_json::json!({"floor": floor}),
            vec![], None, None,
        )?;
        Ok(())
    }

    /// Batch put: write N documents in parallel, preserving monotonic seq ordering.
    /// Pre-allocates N seq numbers atomically, then parallelises prev resolution,
    /// object writes (hash + serialize + store), id-index updates, and the
    /// seq-index/causal-graph tail via Rayon. Sorted-index inserts are grouped
    /// per (coll, field) to keep bucket order identical to sequential inserts,
    /// and the Merkle head is extended once for the whole batch under a single
    /// lock (see `update_head_batch`). Each op is independent — safe to
    /// parallelise. Returns nodes in input order with assigned seq numbers.
    pub fn put_batch(
        &self,
        ops: Vec<(String, String, Value, Vec<String>, Option<String>, Option<String>)>,
        // (coll, id, data, caused_by, valid_from, valid_to)
    ) -> Result<Vec<Node>> {
#[cfg(not(target_arch = "wasm32"))]
        use rayon::prelude::*;
        #[cfg(target_arch = "wasm32")]
        use crate::rayon_compat::prelude::*;

        if ops.is_empty() { return Ok(vec![]); }

        // Validate and register EVERY collection before allocating a single
        // seq. A batch that is going to be refused must be refused before it
        // has written anything, and registration consumes seqs of its own — so
        // it cannot happen inside the block that assumes N consecutive ones.
        for (coll, ..) in ops.iter() {
            crate::namespace::validate_writable(coll)?;
        }
        for coll in ops.iter()
            .map(|(c, ..)| c.as_str())
            .collect::<std::collections::BTreeSet<_>>()
        {
            self.ensure_collection(coll)?;
        }

        let _publication = self.commit_gate.read();
        let n = ops.len() as u64;

        // Pre-allocate N consecutive seq numbers — preserves ordering under concurrency
        let base_seq = self.seq.fetch_add(n, Ordering::SeqCst);
        let ts = now();

        // Build nodes with assigned seq numbers. Assembly is moves only;
        // the per-op lookups happen in the parallel pass below.
        let index_live = !self.sorted_indexes.is_empty();
        let mut nodes: Vec<Node> = ops.into_iter().enumerate().map(|(i, (coll, id, data, caused_by, valid_from, valid_to))| {
            Node {
                id, coll, seq: base_seq + i as u64,
                data, prev: None, caused_by,
                ts, valid_from, valid_to,
                hash: String::new(),
            }
        }).collect();

        // Parallel prev resolution. Publishing has not started, so every
        // op reads the same pre-batch id-index state the old sequential
        // build read, and resolves the identical `prev`. Parity with
        // put(): drop the superseded version's values from any sorted
        // indexes, so top-k never returns stale hashes after a batch
        // update. Only pay the old-object read when an index exists.
        // The id-index, object store and sorted indexes are all
        // DashMap-backed, and removing a given hash is idempotent, so
        // duplicate ids in one batch remove exactly the entries the
        // sequential build removed.
        nodes.par_iter_mut().for_each(|node| {
            node.prev = self.id_index.get(&node.coll, &node.id);
            if index_live {
                if let Some(old_hash) = &node.prev {
                    if let Ok(old_node) = self.objects.read(old_hash) {
                        if let Value::Object(ref obj) = old_node.data {
                            for (field, value) in obj {
                                self.sorted_indexes.remove(&node.coll, field, value, old_hash);
                            }
                        }
                    }
                }
            }
        });

        // Parallel object writes (content-addressed, idempotent, safe to parallelise)
        let write_errors: Vec<anyhow::Error> = nodes.par_iter_mut()
            .filter_map(|node| self.objects.write(node).err())
            .collect();
        if let Some(e) = write_errors.into_iter().next() { return Err(e); }

        // Parallel id-index updates
        let index_errors: Vec<anyhow::Error> = nodes.par_iter()
            .filter_map(|node| self.publish_live(node).err())
            .collect();
        if let Some(e) = index_errors.into_iter().next() { return Err(e); }

        // seq_index + causal graph in parallel: both are DashMap-backed
        // and keyed independently per node, so insertion order among
        // nodes is unobservable.
        nodes.par_iter().for_each(|node| {
            self.seq_index.insert(node.seq, node.hash.clone());
            for cause in &node.caused_by {
                self.graph.add_edge(&node.hash, "caused_by", cause).ok();
                self.graph.add_edge(cause, "caused_by_rev", &node.hash).ok();
            }
        });

        // Sorted-index inserts, grouped by (coll, field): one index lock
        // per group with entries pushed in batch input order, so bucket
        // order (ORDER BY tie order) is identical to the old per-node
        // sequential inserts — without a lock and two key clones per
        // document. The indexed (coll, field) set is resolved once per
        // batch instead of once per document.
        if index_live {
            let mut pairs: std::collections::HashSet<(&str, &str)> =
                std::collections::HashSet::new();
            for node in &nodes {
                if let Value::Object(ref obj) = node.data {
                    for field in obj.keys() {
                        pairs.insert((node.coll.as_str(), field.as_str()));
                    }
                }
            }
            pairs.retain(|(coll, field)| self.sorted_indexes.has(coll, field));
            if !pairs.is_empty() {
                let mut groups: std::collections::HashMap<(&str, &str), Vec<(&Value, &str)>> =
                    std::collections::HashMap::new();
                for node in &nodes {
                    if let Value::Object(ref obj) = node.data {
                        for (field, value) in obj {
                            let pair = (node.coll.as_str(), field.as_str());
                            if pairs.contains(&pair) {
                                groups
                                    .entry(pair)
                                    .or_default()
                                    .push((value, node.hash.as_str()));
                            }
                        }
                    }
                }
                for ((coll, field), entries) in &groups {
                    self.sorted_indexes.insert_batch(coll, field, entries);
                }
            }
        }

        // One Merkle head extension for the whole batch (chain all
        // hashes under a single lock — see update_head_batch).
        self.update_head_batch(&nodes);

        Ok(nodes)
    }

    /// Extend the Merkle head with a whole batch of writes, in seq
    /// order, under ONE head lock. `put_batch` uses this instead of
    /// calling `update_head` per node: the chained hashes follow the
    /// identical recurrence in the identical order, so the resulting
    /// head and tips equal the per-node sequence of calls whenever no
    /// other writer interleaves — and under concurrency the chain
    /// remains arrival-ordered per `update_head`'s contract, with the
    /// batch arriving as one contiguous run. That is what "the batch
    /// commits as one step" means for the chain: its contribution is
    /// never interleaved with another writer's.
    ///
    /// Tip pointers settle by highest seq (the `update_head` rule):
    /// within a seq-ascending batch only the last node can settle the
    /// global tip, and only each collection's last node can settle
    /// that collection's tip, so settling from those nodes alone
    /// yields the identical final tips.
    fn update_head_batch(&self, nodes: &[Node]) {
        use blake2::{Blake2b512, Digest};
        if nodes.is_empty() {
            return;
        }
        {
            let mut head = self.head.write();
            for node in nodes {
                let mut h = Blake2b512::new();
                h.update(head.as_bytes());
                h.update(node.seq.to_le_bytes());
                h.update(node.hash.as_bytes());
                *head = hex::encode(&h.finalize()[..32]);
            }
        }
        let last = &nodes[nodes.len() - 1];
        {
            let mut tip = self.tip_hash.write();
            if last.seq >= tip.0 {
                *tip = (last.seq, last.hash.clone());
            }
        }
        let mut last_by_coll: std::collections::HashMap<&str, &Node> =
            std::collections::HashMap::new();
        for node in nodes {
            last_by_coll.insert(node.coll.as_str(), node);
        }
        for (coll, node) in last_by_coll {
            self.coll_tip_hash
                .entry(coll.to_string())
                .and_modify(|t| {
                    if node.seq >= t.0 {
                        *t = (node.seq, node.hash.clone());
                    }
                })
                .or_insert_with(|| (node.seq, node.hash.clone()));
        }
        // Mark dirty — background ticker will flush to MANIFEST (no I/O on write path)
        self.manifest_dirty.store(true, Ordering::Release);
    }

    /// Update the running Merkle head with a new write. O(1); no file I/O — the
    /// background ticker flushes MANIFEST.
    ///
    /// Concurrency contract (this function is reached by parallel `put()`s —
    /// the server runs puts on blocking threads):
    /// - The head chain is extended under ONE write lock held across the whole
    ///   read-modify-write. The old read-then-write shape let two concurrent
    ///   writers both read the same prev head; one contribution was silently
    ///   dropped from the chain — a corrupted tamper-evidence primitive. The
    ///   chain is arrival-ordered under concurrency (a seq-ordered canonical
    ///   head is tracked as follow-up work); what this lock guarantees is that
    ///   EVERY write is committed into the chain exactly once.
    /// - Tip pointers settle by HIGHEST SEQ, not arrival order: concurrent
    ///   puts can reach here out of seq order, and "last call wins" could
    ///   persist a stale tip into MANIFEST for the next warm boot.
    fn update_head(&self, coll: &str, seq: u64, new_hash: &str) {
        use blake2::{Blake2b512, Digest};
        {
            let mut head = self.head.write();
            let mut h = Blake2b512::new();
            h.update(head.as_bytes());
            h.update(seq.to_le_bytes());
            h.update(new_hash.as_bytes());
            *head = hex::encode(&h.finalize()[..32]);
        }
        {
            let mut tip = self.tip_hash.write();
            if seq >= tip.0 {
                *tip = (seq, new_hash.to_string());
            }
        }
        self.coll_tip_hash
            .entry(coll.to_string())
            .and_modify(|t| {
                if seq >= t.0 {
                    *t = (seq, new_hash.to_string());
                }
            })
            .or_insert_with(|| (seq, new_hash.to_string()));
        // Mark dirty — background ticker will flush to MANIFEST (no I/O on write path)
        self.manifest_dirty.store(true, Ordering::Release);
    }

    /// Flush both the id-index WAL and MANIFEST, REPORTING failure.
    ///
    /// This is the durability boundary: until it returns `Ok(())`, writes that
    /// `put()` acknowledged may not be on disk. Callers that must not lose data
    /// — anything about to take a destructive or externally-visible action on
    /// the strength of a persisted record — should use this, not [`flush_all`].
    ///
    /// A successful return covers all preceding writes. Object bytes and
    /// graph markers precede graveyard and live pointers. The MANIFEST is last.
    /// Failed prerequisites remain retryable and cannot advance the MANIFEST.
    pub fn try_flush_all(&self) -> Result<()> {
        if self.root == Path::new(":memory:") { return Ok(()); }
        let _barrier = self.commit_gate.write();
        crate::durability::run(|| -> Result<()> {
            #[cfg(not(target_arch = "wasm32"))]
            let (objects, graph) = rayon::join(|| self.objects.sync(), || self.graph.sync());
            #[cfg(target_arch = "wasm32")]
            let (objects, graph) = (self.objects.sync(), self.graph.sync());
            objects.context("object sync failed")?;
            graph.context("graph sync failed")?;
            self.del_index.try_flush_write_buf().context("graveyard WAL flush failed")?;
            self.id_index.try_flush_write_buf().context("id-index WAL flush failed")?;
            self.write_manifest().context("MANIFEST flush failed")?;
            self.manifest_dirty.store(false, Ordering::Release);
            Ok(())
        })
    }

    /// Flush both the id-index WAL and MANIFEST. Used on graceful shutdown.
    ///
    /// Errors are logged, not returned — kept for back-compat and for the
    /// ticker/`Drop` paths that have nowhere to propagate. Prefer
    /// [`try_flush_all`] whenever the outcome matters.
    pub fn flush_all(&self) {
        if let Err(e) = self.try_flush_all() {
            eprintln!("nedb: flush_all failed: {}", e);
        }
    }

    /// Compact the v3 packed object store: keep the CURRENT version of every
    /// document (from the id-index) and reclaim everything else. No-op unless
    /// running with the v3 segment substrate (`--dag-v3` / NEDB_DAG_V3).
    ///
    /// This is a PRUNING operation: superseded/historical object versions are
    /// dropped, so AS OF / TRACE over pruned versions is discarded — that is
    /// what reclaims the space. Flushes first so all data is durable on disk
    /// before the old segments are deleted.
    /// Reclaim space by rewriting the segments with only CURRENT versions.
    ///
    /// # This discards history. On purpose.
    ///
    /// The live set is each document's current-version hash and nothing else,
    /// so compaction drops every superseded version and every tombstone. After
    /// it runs, `AS OF` can no longer reach a prior value and `TRACE` can no
    /// longer walk to a pruned ancestor — the rows simply become unavailable
    /// rather than wrong, and `verify()` stays clean because what remains is
    /// still internally consistent.
    ///
    /// That is worth stating loudly, because NEDB's headline property is that
    /// history is permanent and never garbage-collected — and it is, right up
    /// until an operator calls THIS. Nothing calls it automatically: it is not
    /// on the HTTP surface, not in the CLI, and not on any timer. It exists for
    /// the operator who has decided, explicitly, to trade the audit trail for
    /// disk space.
    ///
    /// A graveyard entry whose tombstone was pruned is left pointing at an
    /// object that no longer exists. `get_as_of` degrades to `None` there
    /// rather than failing, so a compacted store answers "not available at that
    /// sequence" instead of erroring or inventing a value.
    ///
    /// # Live branches veto it
    ///
    /// A branch promises a future three-way merge, and a three-way merge needs
    /// the BASE side: the parent state as of the branch's fork point. This
    /// prunes every superseded version down to the tip, which is exactly the
    /// material that base is made of. Running it under a live branch would
    /// produce "branch exists, merge ancestry gone" — a branch that can never
    /// be reconciled and does not find that out until someone tries.
    ///
    /// Because compaction here is all-or-nothing to the tip, there is no honest
    /// partial answer ("prune down to the pin" is a different algorithm, not a
    /// parameter). So the answer is REFUSAL, naming the branches and what they
    /// pin. There is deliberately no force flag: a bypass would be reached for
    /// exactly when it does the damage, and a silent bypass is the thing this
    /// interlock exists to design out. The operator's escape hatch is to merge
    /// or abandon the branch — both of which are recorded decisions.
    pub fn compact(&self) -> Result<crate::segment::CompactStats> {
        // Interlock first: before touching anything, ask what history is spoken
        // for. `None` means no live branch, which is the only state in which
        // history may be discarded freely.
        if let Some(pinned) = crate::branch::minimum_pinned_seq(self) {
            anyhow::bail!("{}", crate::branch::compaction_refusal(self, pinned));
        }

        self.flush_all();
        let mut live: std::collections::HashSet<String> = std::collections::HashSet::new();
        for coll in self.id_index.collections() {
            for id in self.id_index.list_ids(&coll) {
                if let Some(h) = self.id_index.get(&coll, &id) {
                    live.insert(h);
                }
            }
        }
        let stats = self.objects.compact(&live)?;

        // Record where history now begins — but ONLY if history was actually
        // discarded.
        //
        // `ObjectStore::compact` is a no-op that returns zeroed stats for the
        // loose-object (v2) and in-memory substrates: it prunes nothing at all
        // unless the v3 segment store is active. Raising the floor
        // unconditionally therefore declared every earlier sequence pruned on
        // a database where nothing had been pruned, and every historical root
        // became permanently unverifiable with reason HISTORY_PRUNED.
        //
        // That is a FALSE ALARM, and a false alarm is the one failure this
        // three-state verification exists to prevent — an operator who cannot
        // trust "unavailable" is back to guessing, which is where PASS/FAIL
        // left them. So the floor moves on evidence: objects were dropped.
        if stats.dropped_objects > 0 {
            let tip = self.seq.load(Ordering::SeqCst).saturating_sub(1);
            self.set_history_floor(tip)?;
        }
        Ok(stats)
    }

    /// Flush MANIFEST to disk if dirty. No-op for in-memory databases.
    pub fn flush_manifest_if_dirty(&self) {
        if self.manifest_dirty.load(Ordering::Acquire) || self.id_index.has_pending_writes()
            || self.del_index.has_pending_writes() {
            self.flush_all();
        }
    }

    /// Atomically persist current seq+head to MANIFEST, reporting failure.
    /// No-op (`Ok`) for in-memory databases.
    ///
    /// A silently failed MANIFEST write is not data loss — the startup
    /// self-heal rescans — but it IS a warm-boot regression and, on a full
    /// disk, the first symptom that persistence is failing. Callers deserve
    /// to know.
    pub fn try_flush_manifest(&self) -> std::io::Result<()> {
        self.try_flush_all().map_err(std::io::Error::other)
    }

    fn write_manifest(&self) -> std::io::Result<()> {
        if self.root == std::path::PathBuf::from(":memory:") { return Ok(()); }
        // One flusher at a time — the tmp path below is a single fixed
        // file, and concurrent flushers rename it out from under each
        // other (ENOENT). Poison-tolerant: a panicked flusher must not
        // wedge every later flush.
        let _flush_guard = self.manifest_flush_lock.lock()
            .unwrap_or_else(|p| p.into_inner());
        let seq  = self.seq.load(Ordering::SeqCst);
        let head = self.head.read().clone();
        let tip_hash = self.tip_hash.read().1.clone();
        let coll_tips: std::collections::HashMap<String, String> = self.coll_tip_hash
            .iter()
            .map(|kv| (kv.key().clone(), kv.value().1.clone()))
            .collect();
        let m = Manifest { seq, head, tip_hash, coll_tips };
        let json = serde_json::to_string(&m)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let path = self.root.join("MANIFEST");
        let tmp  = self.root.join("MANIFEST.tmp");
        // fsync the tmp file BEFORE the rename: rename-without-fsync can
        // leave a zero-length/partial MANIFEST at the final path after
        // power loss (ext4 delayed allocation). The startup self-heal
        // (invalid head -> cold scan) catches that, but a full rescan is
        // exactly the cost MANIFEST exists to avoid. One fsync per flush,
        // and flushes are already off the hot write path (ticker-driven).
        let wrote = crate::durability::write_and_sync(&tmp, json.as_bytes());
        if let Err(e) = wrote {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        fs::rename(&tmp, &path)?;
        crate::durability::sync_directory(&self.root)
    }

    /// Atomically persist current seq+head to MANIFEST. No-op for in-memory databases.
    /// Errors are logged; prefer [`try_flush_manifest`] when the outcome matters.
    pub fn flush_manifest(&self) {
        if let Err(e) = self.try_flush_manifest() {
            eprintln!("nedb: MANIFEST flush failed: {}", e);
        }
    }


    /// Start a background thread that flushes both the id-index WAL and MANIFEST
    /// every `interval_ms` milliseconds.
    /// Call this after Arc::new(db) — the Arc keeps Db alive for the thread's lifetime.
    /// Flush cadence for EMBEDDED durable handles (the napi and pyo3 `open()` paths).
    ///
    /// `nedbd` has always run the manifest ticker at 1 s, so a server flushes the id-index WAL and
    /// MANIFEST every second and a hard kill loses at most a second of acknowledged writes. The
    /// embedded bindings did not start a ticker at all: their WAL was flushed only by the exit hooks
    /// (SIGINT/SIGTERM/atexit) — so an embedded app killed with SIGKILL, OOM-killed, or cut by power
    /// lost EVERY write since open, with no bound. Found by CHALK / Sports-Rater on 2026-09-04
    /// (acknowledged fan writes gone after `kill -9`). Since 2.8.5 the bindings start the ticker on
    /// durable open with this cadence — parity with nedbd.
    ///
    /// `NEDB_FLUSH_MS` overrides: an integer of milliseconds (min 50), or `0` / `off` to disable
    /// (only for hosts that own their own flush cadence). Unset → 1000.
    pub fn embedded_flush_interval_ms() -> Option<u64> {
        match std::env::var("NEDB_FLUSH_MS") {
            Err(_) => Some(1000),
            Ok(v) => {
                let v = v.trim().to_ascii_lowercase();
                if v.is_empty() { return Some(1000); }
                if v == "0" || v == "off" || v == "false" || v == "no" { return None; }
                match v.parse::<u64>() {
                    Ok(ms) => Some(ms.max(50)),
                    Err(_) => { eprintln!("nedb: NEDB_FLUSH_MS={:?} is not a number — using 1000", v); Some(1000) }
                }
            }
        }
    }

    /// Spawn the background flush ticker.
    ///
    /// The ticker holds a **`Weak<Db>`** and exits the first time the upgrade
    /// fails — i.e. as soon as the last real owner drops the database. The
    /// caller must therefore keep its own `Arc` alive for as long as it wants
    /// ticking; every current caller already does (nedbd stores it in its
    /// database map, the napi and pyo3 handles own theirs).
    ///
    /// It used to hold a strong `Arc` inside an unconditional `loop`, which
    /// meant the thread never exited and the `Db` was never dropped. Three
    /// consequences, all of them live since 2.8.5:
    ///
    /// * The exclusive data-dir `LOCK` taken in `Db::open` was never released,
    ///   so reopening the same path **in the same process** failed with
    ///   "locked by another process (pid N)" where N was the caller's own pid.
    /// * Every `open()` leaked a thread and the entire `Db` — indexes, caches,
    ///   segment handles — for the lifetime of the process.
    /// * `Drop for Db` (flush-on-close) could never fire for embedded users,
    ///   exactly as its own doc comment warned: it "only fires once every
    ///   owning handle is gone", and an immortal thread always held one.
    ///
    /// nedbd's `drop_db` was hit by the same thing: removing a database from
    /// the map did not free it, and an orphaned ticker went on fsyncing it.
    ///
    /// The `Arc` is upgraded inside the loop and dropped before the next
    /// sleep, so the ticker never extends the database's life across a tick.
    /// No final flush is needed here — the owner's `Drop` does it.
    pub fn start_manifest_ticker(self_arc: Arc<Self>, interval_ms: u64) {
        let weak = Arc::downgrade(&self_arc);
        // Do not let this function's own argument keep the database alive.
        drop(self_arc);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_millis(interval_ms));
                // Last owner gone: stop ticking and let the thread die.
                let db = match weak.upgrade() {
                    Some(db) => db,
                    None => break,
                };
                db.flush_manifest_if_dirty();
            }
        });
    }

    /// Return the current Merkle head string. O(1) — read from cache.
    pub fn head(&self) -> String {
        self.head.read().clone()
    }

    /// Delete a document — writes a tombstone node and removes the id from the index.
    /// The object history is preserved in the DAG; only the live id pointer is cleared.
    pub fn delete(&self, coll: &str, id: &str) -> Result<bool> {
        let _publication = self.commit_gate.read();
        crate::namespace::validate_writable(coll)?;
        // Each tombstone extends the previously published graveyard head.
        // Concurrent deletes for a key must agree on that publication order.
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (coll, id).hash(&mut hasher);
        let _guard = self.grave_writes[hasher.finish() as usize % self.grave_writes.len()].lock();
        let prev = match self.id_index.get(coll, id) {
            None => return Ok(false),   // already gone
            Some(h) => h,
        };
        let mut data = serde_json::json!({"_deleted": id, "_prev": prev});
        if let Some(prior) = self.del_index.published_pointer(coll, id)? {
            let tomb = self.objects.read(&prior)?;
            anyhow::ensure!(tomb.coll == coll && tomb.data["_deleted"].as_str() == Some(id),
                            "graveyard pointer does not identify this document");
            data["_previous_tombstone"] = Value::String(prior);
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        let mut tombstone = Node {
            id:         format!("_del_{}", id),
            coll:       coll.to_string(),
            seq,
            data,
            prev:       Some(prev.clone()),
            caused_by:  vec![],
            ts:         now(),
            valid_from: None,
            valid_to:   None,
            hash:       String::new(),
        };
        let hash = self.objects.write(&mut tombstone)?;
        self.update_head(coll, seq, &hash);
        // Remove the live id pointer — doc is now invisible to queries and list()
        let removed = self.id_index.remove_with_previous(coll, id)?;
        if let (Some(live), Some(hash)) = (&self.hydrated_live, removed) {
            live.remove(&hash);
        }
        // A sorted index points directly to an immutable object hash. Leaving
        // that hash here would bypass the live id index and return a deleted row.
        if !self.sorted_indexes.is_empty() {
            if let Ok(Node { data: Value::Object(fields), .. }) = self.objects.read(&prev) {
                for (field, value) in &fields {
                    self.sorted_indexes.remove(coll, field, value, &prev);
                }
            }
        }
        // …and MOVE it to the graveyard, so history stays reachable.
        //
        // Removing the live pointer without this made the document's whole
        // version chain unaddressable: `AS OF` walks ids from `id_index`, so a
        // deleted id was skipped at every sequence — including sequences long
        // before the delete, where the row demonstrably existed. Nothing was
        // lost on disk, only unreferenced, which is the worst kind of data
        // loss because `verify()` still counts every object as healthy.
        //
        // The tombstone hash is the entry point: its `prev` links to the last
        // live version, and that chain back to the first write.
        self.del_index.set(coll, id, &hash)?;
        Ok(true)
    }

    /// Get the current version of a document by id.
    pub fn get(&self, coll: &str, id: &str) -> Option<Node> {
        let hash = self.id_index.get(coll, id)?;
        self.read_live(&hash)
    }

    fn read_live(&self, hash: &str) -> Option<Node> {
        self.hydrated_live.as_ref().and_then(|live| live.get(hash).map(|entry| entry.clone()))
            .or_else(|| self.objects.read(hash).ok())
    }

    fn publish_live(&self, node: &Node) -> Result<()> {
        let previous = self.id_index.set_with_previous(&node.coll, &node.id, &node.hash)?;
        if let Some(live) = &self.hydrated_live {
            if let Some(prev) = previous {
                if prev != node.hash {
                    live.remove(&prev);
                }
            }
            live.insert(node.hash.clone(), node.clone());
            // An overlapping write can advance the live id between its index
            // update and this cache publication. Never retain its older object.
            if self.id_index.get(&node.coll, &node.id).as_deref() != Some(&node.hash) {
                live.remove(&node.hash);
            }
        }
        Ok(())
    }

    /// Get a specific version of a document by object hash.
    pub fn get_by_hash(&self, hash: &str) -> Option<Node> {
        self.objects.read(hash).ok()
    }

    /// Get a document AS OF a specific sequence number.
    /// Walks the version chain (prev links) backward until seq <= target.
    ///
    /// Reaches DELETED documents too. A delete moves the id's pointer into the
    /// graveyard rather than dropping it, so the version chain stays walkable
    /// and a row is still readable at a sequence before it was deleted — which
    /// is what "a DELETE is a tombstone, not an erasure" has to mean in
    /// practice. At or after the tombstone's own sequence the document is
    /// correctly absent.
    pub fn get_as_of(&self, coll: &str, id: &str, target_seq: u64) -> Option<Node> {
        // The live chain first: the common case, and the only one for an id
        // that was never deleted.
        if let Some(hash) = self.id_index.get(coll, id) {
            if let Some(node) = self.walk_back_to(&hash, target_seq) {
                return Some(node);
            }
            // Falling through matters for a RE-CREATED id. A `put` after a
            // delete starts a fresh chain with no `prev`, so the live chain
            // cannot reach a sequence from before the delete — but the
            // graveyard still can.
        }
        let mut hash = self.del_index.get(coll, id)?;
        let mut newer = None;
        loop {
            let tomb = self.objects.read(&hash).ok()?;
            if tomb.seq <= target_seq || newer.is_some_and(|seq| tomb.seq >= seq)
                || tomb.coll != coll || tomb.data.get("_deleted")?.as_str()? != id {
                return None;
            }
            if let Some(node) = self.walk_back_to(tomb.prev.as_deref()?, target_seq) {
                return Some(node);
            }
            // Older stores have no prior-publication link. Searching all
            // immutable objects here would also find never-published writes.
            hash = tomb.data.get("_previous_tombstone")?.as_str()?.to_owned();
            newer = Some(tomb.seq);
        }
    }

    /// Walk `prev` links back from `hash` to the newest version at or before
    /// `target_seq`. `None` when the chain starts after it.
    fn walk_back_to(&self, hash: &str, target_seq: u64) -> Option<Node> {
        let mut current = self.objects.read(hash).ok()?;
        loop {
            if current.seq <= target_seq {
                return Some(current);
            }
            let prev_hash = current.prev.as_deref()?;
            current = self.objects.read(prev_hash).ok()?;
        }
    }

    pub(crate) fn historical_candidates(
        &self, coll: &str, field: &str, seq: u64, lookup: crate::temporal::Lookup,
    ) -> Option<Vec<Node>> {
        // Shared-open mode cannot observe writes by the other process.
        if (self._dir_lock.is_none() && self.root != std::path::Path::new(":memory:"))
            || !self.has_sorted_index(coll, field)
        {
            return None;
        }
        let ids = self.objects.temporal.lookup(coll, field, seq, lookup,
            |visit| self.objects.visit_versions(visit))?;
        Some(ids.into_iter().filter_map(|id| self.get_as_of(coll, &id, seq)).collect())
    }

    /// Every id in a collection that AS OF must consider: the live ones, plus
    /// the deleted ones whose history is still addressable.
    ///
    /// Order is stable (sorted, deduplicated) so a historical query answers the
    /// same way run to run.
    pub fn list_ids_including_deleted(&self, coll: &str) -> Vec<String> {
        let mut ids = self.id_index.list_ids(coll);
        ids.extend(self.del_index.list_ids(coll));
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// List all documents in a collection, returning current versions.
    pub fn list(&self, coll: &str) -> Vec<Node> {
        struct ForegroundScan<'a>(&'a AtomicU64);
        impl Drop for ForegroundScan<'_> {
            fn drop(&mut self) { self.0.fetch_sub(1, Ordering::Release); }
        }
        let _scan = self.hydration_service.as_ref().filter(|_| !self.id_index.is_hydrated()).map(|service| {
            service.foreground_scans.fetch_add(1, Ordering::AcqRel);
            ForegroundScan(&service.foreground_scans)
        });
        if let Some(hashes) = self.id_index.hydrated_hashes(coll) {
            return hashes.into_iter().filter_map(|hash| self.read_live(&hash)).collect();
        }
        self.id_index
            .list_ids(coll)
            .into_iter()
            .filter_map(|id| self.get(coll, &id))
            .collect()
    }

    /// Candidate nodes whose `field` falls in the given range, via the sorted
    /// index. `None` when no index covers (coll, field) — the caller must then
    /// fall back to a scan.
    ///
    /// Returns CURRENT versions only (the index drops a superseded hash on
    /// overwrite), so this must not be used to serve an `AS OF` query.
    pub fn range_scan(
        &self,
        coll: &str,
        field: &str,
        low: Option<&Value>,
        high: Option<&Value>,
        low_incl: bool,
        high_incl: bool,
    ) -> Option<Vec<Node>> {
        if !self.sorted_indexes.has(coll, field) {
            return None;
        }
        Some(
            self.sorted_indexes
                .range(coll, field, low, high, low_incl, high_incl)
                .into_iter()
                .filter_map(|h| self.read_live(&h))
                .collect(),
        )
    }

    /// Candidate nodes whose `field` equals any of `values` — the indexed path
    /// for `=` and for `IN (...)`. `None` when no index covers the field.
    pub fn index_lookup(&self, coll: &str, field: &str, values: &[Value]) -> Option<Vec<Node>> {
        if !self.sorted_indexes.has(coll, field) {
            return None;
        }
        // A value may legitimately appear in several arms of an IN list, and a
        // hash must not be returned twice.
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut out = vec![];
        for v in values {
            for h in self.sorted_indexes.exact(coll, field, v) {
                if seen.insert(h.clone()) {
                    if let Some(node) = self.read_live(&h) {
                        out.push(node);
                    }
                }
            }
        }
        Some(out)
    }

    /// How many rows an indexed range covers, without reading any of them.
    /// `None` when no index covers the field.
    pub fn range_cardinality(
        &self,
        coll: &str,
        field: &str,
        low: Option<&Value>,
        high: Option<&Value>,
        low_incl: bool,
        high_incl: bool,
    ) -> Option<usize> {
        if !self.sorted_indexes.has(coll, field) {
            return None;
        }
        Some(self.sorted_indexes.range_len(coll, field, low, high, low_incl, high_incl))
    }

    /// True when a sorted index covers (coll, field).
    pub fn has_sorted_index(&self, coll: &str, field: &str) -> bool {
        self.sorted_indexes.has(coll, field)
    }

    /// ORDER BY field ASC LIMIT n — uses sorted index if available, else falls back to full scan.
    pub fn order_by_asc(&self, coll: &str, field: &str, limit: usize) -> Vec<Node> {
        if self.sorted_indexes.has(coll, field) {
            self.sorted_indexes
                .top_k_asc(coll, field, limit)
                .into_iter()
                .filter_map(|h| self.read_live(&h))
                .collect()
        } else {
            let mut docs = self.list(coll);
            docs.sort_by(|a, b| {
                let av = a.data.get(field).map(OrderedValue::from).unwrap_or(OrderedValue::Null);
                let bv = b.data.get(field).map(OrderedValue::from).unwrap_or(OrderedValue::Null);
                av.cmp(&bv)
            });
            docs.truncate(limit);
            docs
        }
    }

    /// ORDER BY field DESC LIMIT n
    pub fn order_by_desc(&self, coll: &str, field: &str, limit: usize) -> Vec<Node> {
        if self.sorted_indexes.has(coll, field) {
            self.sorted_indexes
                .top_k_desc(coll, field, limit)
                .into_iter()
                .filter_map(|h| self.read_live(&h))
                .collect()
        } else {
            let mut docs = self.list(coll);
            docs.sort_by(|a, b| {
                let av = a.data.get(field).map(OrderedValue::from).unwrap_or(OrderedValue::Null);
                let bv = b.data.get(field).map(OrderedValue::from).unwrap_or(OrderedValue::Null);
                bv.cmp(&av)
            });
            docs.truncate(limit);
            docs
        }
    }

    /// TRACE caused_by — walk causal graph from a node.
    pub fn trace(&self, hash: &str, reverse: bool, limit: usize) -> Vec<Node> {
        self.graph
            .trace(hash, "caused_by", reverse, limit)
            .into_iter()
            .filter_map(|h| self.objects.read(&h).ok())
            .collect()
    }

    /// Verify tamper-evidence of all objects.
    /// The verify-backend resolution for this Db (upcycling S5):
    /// what was requested, what actually runs, and whether an
    /// explicit GPU request fell back to CPU.
    pub fn verify_backend_report(&self) -> &crate::verify::VerifyBackendReport {
        &self.verify_backend.report
    }

    /// Batch-verify object contents against their expected hashes on
    /// the resolved backend. Verdicts are definitional —
    /// `blake2b(content) == expected_hash` per item, in order — on
    /// every backend; this is the seam the parallel hydration verify
    /// stage (S4) composes with.
    pub fn verify_object_batch(&self, items: &[crate::verify::VerifyItem]) -> Vec<bool> {
        self.verify_backend.verify_batch(items)
    }

    pub(crate) fn can_cover(&self) -> bool {
        (self._dir_lock.is_some() || self.root == Path::new(":memory:"))
            && !self.objects.cover_disabled.load(Ordering::Acquire)
    }

    pub fn verify(&self) -> (usize, Vec<String>) {
        self.objects.verify_all()
    }

    /// Create a sorted index for a (coll, field) pair.
    pub fn create_sorted_index(&self, coll: &str, field: &str) {
        self.sorted_indexes.ensure(coll, field);
        // Backfill from existing objects
        for id in self.id_index.list_ids(coll) {
            if let Some(node) = self.get(coll, &id) {
                if let Value::Object(ref obj) = node.data {
                    if let Some(value) = obj.get(field) {
                        self.sorted_indexes.insert(coll, field, value, &node.hash);
                    }
                }
            }
        }
    }

    /// Resolve a sequence number to its content hash (v1 compatibility).
    /// Only covers nodes written in the current process session + cold-scan nodes.
    pub fn get_hash_by_seq(&self, seq: u64) -> Option<String> {
        self.seq_index.get(&seq).map(|r| r.clone())
    }

    // ── wall-clock AS OF resolution ────────────────────────────────────────
    //
    // `AS OF SYSTEM TIME <ts>` (a datetime, not a bare integer) asks "state as
    // known at wall-clock moment T". The log is seq-ordered and ts is monotonic
    // (single-writer sequencer — every put stamps its own `now()`), so the
    // answer is one binary search: the last seq whose write-time is <= T.
    //
    // The index carries the SAME coverage as `seq_index` — this session's
    // writes + whatever the cold scan has indexed so far — and is gated by the
    // SAME `seq_index_ready` flag. On a warm boot (scan skipped) a wall-clock
    // moment that resolves into un-indexed history reports "could not
    // determine" rather than guessing; that is the same honesty `since()` was
    // taught, and the fix is the same: rebuild/repair to index history.

    /// Append one (ts, seq) pair to the wall-clock index. Called from the put
    /// paths; appends only, because the sequencer's timestamps are monotonic.
    /// A caller-supplied out-of-order ts (never produced by the engine) would
    /// corrupt the sort — so the push asserts monotonicity and falls back to a
    /// full re-sort, the cheap path being the common one.
    fn ts_index_push(&self, ts: f64, seq: u64) {
        if let Ok(mut idx) = self.ts_index.write() {
            if idx.last().map(|(last_ts, _)| ts >= *last_ts).unwrap_or(true) {
                idx.push((ts, seq));
            } else {
                idx.push((ts, seq));
                idx.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then(a.1.cmp(&b.1)));
            }
        }
    }

    /// The newest seq whose write-time is at or before `ts` — the seq a
    /// wall-clock `AS OF SYSTEM TIME '<datetime>'` resolves to.
    ///
    /// `None` = "could not determine": either nothing was written at or before
    /// `ts` within indexed history (ts before the store's first write), or the
    /// relevant history is not indexed on this boot. Callers report these
    /// distinctly: `ts_index_ready()` false means repair/rebuild can help;
    /// true with `None` means the moment genuinely precedes indexed history.
    /// (After compaction, a pruned moment is "history no longer available" —
    /// the floor check the caller does against `history_floor()`.)
    pub fn seq_at(&self, ts: f64) -> Option<u64> {
        let idx = self.ts_index.read().ok()?;
        if idx.is_empty() {
            return None;
        }
        // Binary search: rightmost entry with entry.ts <= ts.
        let mut lo = 0usize;
        let mut hi = idx.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if idx[mid].0 <= ts {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            return None; // every indexed write happened after ts
        }
        Some(idx[lo - 1].1)
    }

    /// Whether the wall-clock index covers the store's history (same gate as
    /// the seq index: true once the cold scan has indexed, or nothing needs
    /// indexing). `false` + a failed `seq_at` = "not indexed on this boot".
    pub fn ts_index_ready(&self) -> bool {
        self.scan_status().seq_index_ready
    }

    /// The tip — the most recently written node (highest seq), or `None` if the
    /// database is empty. O(1): `self.seq` is the next-to-assign counter, so the
    /// latest write sits at `seq - 1`; we resolve it through the same
    /// seq_index → object-store path a normal read uses, so the returned Node is
    /// byte-identical to one fetched by id or hash (it carries its own seq, hash,
    /// causal links, and valid-time). This is the cheap "give me the latest write"
    /// primitive — the head of the log, not an aggregate.
    pub fn tip(&self) -> Option<Node> {
        let next = self.seq.load(Ordering::SeqCst);
        if next == 0 {
            return None; // nothing written yet
        }
        // Fast path: resolve the head seq through the in-memory seq index
        // (populated by this session's writes or by the cold scan).
        if let Some(hash) = self.get_hash_by_seq(next - 1) {
            return self.get_by_hash(&hash);
        }
        // Warm-boot fallback: the seq index is still cold (warm start skips the
        // scan), but the tip's object hash was persisted in MANIFEST and restored
        // on open. O(1), no scan — this is what makes tip() survive a restart.
        let th = self.tip_hash.read().1.clone();
        if !th.is_empty() {
            return self.get_by_hash(&th);
        }
        None
    }

    /// The collection-local tip — the most recent write into `coll` (highest seq in
    /// that collection), or `None` if the collection has no writes. O(1): resolves
    /// through `coll_tip_hash`, a dedicated per-collection map kept current on every
    /// write (`update_head`), restored from MANIFEST on warm boot, and rebuilt by the
    /// cold scan — durable across restarts by construction, same contract as `tip()`
    /// for the global head. Conceptually a different index than the global `tip()`
    /// (global head vs collection head), kept as a separate method so each is
    /// explicit — parity with the Python reference's `tip(coll)`. Lets a consumer
    /// resume one chain (e.g. blocks / tx / utxo) without pulling global tip and
    /// filtering.
    pub fn tip_collection(&self, coll: &str) -> Option<Node> {
        let hash = self.coll_tip_hash.get(coll)?.1.clone();
        self.get_by_hash(&hash)
    }

    /// Changefeed page: up to `limit` nodes written AFTER `after_seq` (EXCLUSIVE),
    /// ascending by seq, wrapped in a `SinceBatch` cursor envelope. `after_seq` is
    /// the cursor you last applied (a prior `tip()` seq or `to_seq`). `limit` bounds
    /// the page — `0` means DEFAULT_SINCE_LIMIT, so the engine primitive can never
    /// materialize an unbounded batch even when embedders call it directly (the
    /// safety is here, not only in the HTTP layer). Drain by paging while
    /// `has_more`, advancing your cursor to `to_seq`, then hand off to the live
    /// `subscribe` edge. The append-only log IS the changefeed, so this is an
    /// O(page) walk; unresolved seqs (outside seq_index coverage — see
    /// `scan_status()`) are skipped rather than faked.
    pub fn since(&self, after_seq: u64, limit: usize) -> SinceBatch {
        let next = self.seq.load(Ordering::SeqCst);          // head + 1
        let head_seq = next.saturating_sub(1);
        let cap = if limit == 0 { DEFAULT_SINCE_LIMIT } else { limit };
        let mut nodes: Vec<Node> = Vec::new();
        let mut to_seq = after_seq;
        let mut hit_limit = false;
        let mut s = after_seq.saturating_add(1);
        while s < next {
            if nodes.len() >= cap { hit_limit = true; break; }
            if let Some(hash) = self.get_hash_by_seq(s) {
                if let Some(node) = self.get_by_hash(&hash) {
                    to_seq = node.seq;
                    nodes.push(node);
                }
            }
            s += 1;
        }
        // `has_more` must never say "caught up" while the cursor is behind the
        // log head. Before 2.8.6 this was `hit_limit` alone, so any page whose
        // seqs could not be resolved (the whole range, on a warm boot: the warm
        // path skips the scan, leaving seq_index empty) returned zero nodes with
        // has_more=false — indistinguishable from genuinely up to date. A
        // consumer following the documented drain loop stopped forever, one call
        // in, on a database with every record unread.
        let has_more = hit_limit || to_seq < head_seq;
        SinceBatch { nodes, from_seq: after_seq, to_seq, head_seq, has_more }
    }

    /// Replication readiness — see `ScanStatus`. `scan_complete` gates safe
    /// historical catch-up: a consumer pulling an old cursor right after a cold
    /// start must wait for it, or `since()` may hand back a partial page that looks
    /// like "caught up". Computes the indexed range by scanning the in-memory seq
    /// index (O(index)) — intended for periodic status polls, not the per-write
    /// hot path.
    pub fn scan_status(&self) -> ScanStatus {
        let next = self.seq.load(Ordering::SeqCst);
        let mut min = u64::MAX;
        let mut max = 0u64;
        let mut count = 0usize;
        for kv in self.seq_index.iter() {
            let s = *kv.key();
            if s < min { min = s; }
            if s > max { max = s; }
            count += 1;
        }
        if count == 0 { min = 0; }
        ScanStatus {
            scan_complete:   self.startup_ready.load(Ordering::SeqCst),
            tip_seq:         next.saturating_sub(1),
            indexed_seq_min: min,
            indexed_seq_max: max,
            indexed_count:   count,
            // The seq index covers the log when it resolves as many seqs as the
            // log has entries. On a warm boot it is empty while the log is not.
            seq_index_ready: count > 0 && (count as u64) >= next.saturating_sub(1),
        }
    }

    /// Add an explicit named relation edge between two documents.
    /// Add an explicit named relation between two "coll:id" nodes.
    /// Relations stored as __links__ documents — NQL-queryable, time-travelable,
    /// consistent with the PyO3 binding which uses the same __links__ convention.
    pub fn link(&self, frm: &str, rel: &str, to: &str) -> Result<()> {
        let (frm_coll, frm_id) = frm.split_once(':')
            .ok_or_else(|| anyhow::anyhow!("link frm must be 'coll:id', got: {}", frm))?;
        let (to_coll, to_id) = to.split_once(':')
            .ok_or_else(|| anyhow::anyhow!("link to must be 'coll:id', got: {}", to))?;
        if self.id_index.get(frm_coll, frm_id).is_none() {
            anyhow::bail!("link: frm not found: {}", frm);
        }
        if self.id_index.get(to_coll, to_id).is_none() {
            anyhow::bail!("link: to not found: {}", to);
        }
        let link_id = format!("{}|{}|{}", frm, rel, to);
        let doc = serde_json::json!({"_from": frm, "_rel": rel, "_to": to});
        self.put("__links__", &link_id, doc, vec![], None, None)?;
        Ok(())
    }

    /// Remove a named relation (deletes the __links__ document).
    pub fn unlink(&self, frm: &str, rel: &str, to: &str) -> Result<bool> {
        let link_id = format!("{}|{}|{}", frm, rel, to);
        self.delete("__links__", &link_id)
    }

    /// Get neighbor nodes via a named relation.
    /// Queries __links__ — consistent with the PyO3 binding.
    pub fn neighbors(&self, frm: &str, rel: &str) -> Vec<Node> {
        self.id_index
            .list_ids("__links__")
            .into_iter()
            .filter_map(|id| self.get("__links__", &id))
            .filter(|node| {
                node.data.get("_from").and_then(|v| v.as_str()) == Some(frm)
                    && node.data.get("_rel").and_then(|v| v.as_str()) == Some(rel)
            })
            .filter_map(|node| {
                let to = node.data.get("_to")?.as_str()?;
                let (to_coll, to_id) = to.split_once(':')?;
                self.get(to_coll, to_id)
            })
            .collect()
    }
}

impl Drop for Db {
    /// Flush buffered state when the database is closed so a write-then-drop
    /// sequence is durable without an explicit `flush_all()`.
    ///
    /// `IdIndex::set` only stages updates in the in-memory WAL `write_buf`;
    /// disk persistence happens in `flush_write_buf()`, normally driven by the
    /// manifest ticker. A short-lived `Db` (a library user's `{ let db =
    /// Db::open(p)?; db.put(..)?; }` block, or a test) has no ticker, so without
    /// this its writes would be silently lost on reopen. Flushing on drop
    /// mirrors the flush-on-close contract of other embedded stores (sled,
    /// RocksDB).
    ///
    /// In production this is a harmless safety net, not the primary durability
    /// path: the manifest ticker thread holds an `Arc<Db>` for the process
    /// lifetime, so `Drop` only fires once every owning handle is gone. No-op
    /// for in-memory databases (`flush_all` short-circuits on `:memory:`).
    fn drop(&mut self) {
        self.flush_all();
    }
}

/// Background cold-scan worker. Takes Arc<Db> — safe, Db is on the heap.
fn cold_scan_background_arc(db: Arc<Db>) {
    #[cfg(not(target_arch = "wasm32"))]
    use rayon::prelude::*;
    #[cfg(target_arch = "wasm32")]
    use crate::rayon_compat::prelude::*;

    let objects        = &db.objects;
    let seq_atomic     = &db.seq;
    let sorted_indexes = &db.sorted_indexes;
    let seq_index      = &db.seq_index;
    let ready_flag     = Arc::clone(&db.startup_ready);
    // (ts, seq) pairs gathered by the parallel readers, merged into `ts_index`
    // once — sorted + deduped — after the collect. Rayon workers push to their
    // own vectors; the index itself is built in one pass below.
    let ts_pairs: std::sync::Mutex<Vec<(f64, u64)>> = std::sync::Mutex::new(Vec::new());

    let hashes: Vec<String> = objects.all_hashes().collect();
    let total = hashes.len();

    if total == 0 {
        ready_flag.store(true, Ordering::SeqCst);
        return;
    }

    eprintln!("  [nedbd] background scan — {} objects...", total);
    let t0 = std::time::Instant::now();
    let step = (total / 10).max(1000);

    // Populate the seq index AS objects are read here, not in a second pass
    // afterward: this loop is the slow, disk-I/O-bound phase (verifying and
    // parsing every object), and it can run for minutes on a multi-million
    // object store. `scan_status().indexed_count` reads `seq_index`'s size, so
    // inserting here — not after `.collect()` — is what makes that a real, live
    // progress signal through the phase that actually takes the time, instead
    // of reporting a flat 0 until this whole pass finishes. Safe: DashMap
    // supports concurrent inserts, and every parallel worker here inserts a
    // disjoint key (each object has its own seq).
    let nodes: Vec<Node> = hashes.par_iter()
        .enumerate()
        .filter_map(|(i, h)| {
            if i > 0 && i % step == 0 {
                let pct     = i * 100 / total;
                let elapsed = t0.elapsed().as_secs_f32();
                let rate    = i as f32 / elapsed;
                let eta     = (total - i) as f32 / rate;
                eprint!("\r  [nedbd]   {:>3}%  {:>8} / {:>8}  ({:>8.0}/s  eta {:.0}s)   ",
                    pct, i, total, rate, eta);
            }
            let node = objects.read(h).ok()?;
            seq_index.insert(node.seq, node.hash.clone());
            if let Ok(mut tp) = ts_pairs.lock() { tp.push((node.ts, node.seq)); }
            Some(node)
        })
        .collect();

    eprintln!("\r  [nedbd]   100%  {:>8} / {:>8}  ({:.1}s)                        ",
        total, total, t0.elapsed().as_secs_f32());

    let max_seq = nodes.iter().map(|n| n.seq).max().unwrap_or(0);
    seq_atomic.store(max_seq + 1, Ordering::SeqCst);

    // Merge the gathered (ts, seq) pairs into the sorted wall-clock index.
    if let Ok(mut tp) = ts_pairs.lock() {
        let mut pairs = std::mem::take(&mut *tp);
        pairs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then(a.1.cmp(&b.1)));
        pairs.dedup_by(|a, b| a.1 == b.1 && a.0 == b.0);
        if let Ok(mut idx) = db.ts_index.write() { *idx = pairs; }
    }

    // Per-collection tip: highest-seq node's hash, per coll. `nodes` is NOT
    // seq-ordered here (it comes from an unordered object-hash scan), so this
    // must track the max explicitly — unlike the live write path's "last call
    // wins" (which relies on ascending call order that a scan doesn't have).
    let mut coll_max: std::collections::HashMap<String, (u64, String)> = std::collections::HashMap::new();

    for node in &nodes {
        // seq_index was already populated above, during the read pass.
        coll_max.entry(node.coll.clone())
            .and_modify(|(s, h)| if node.seq > *s { *s = node.seq; *h = node.hash.clone(); })
            .or_insert_with(|| (node.seq, node.hash.clone()));
        if let Value::Object(ref obj) = node.data {
            for (field, value) in obj {
                if sorted_indexes.has(&node.coll, field) {
                    sorted_indexes.insert(&node.coll, field, value, &node.hash);
                }
            }
        }
    }

    for (coll, (seq, hash)) in coll_max {
        db.coll_tip_hash.insert(coll, (seq, hash));
    }

    // Rebuild the id index when it has no collections at all — the lost-WAL
    // case. Until 2.8.6 the cold scan restored seq_index, coll_tips, head and
    // MANIFEST but NEVER the id index, so a database whose id-index WAL never
    // reached disk came back with every object present and verifying while
    // `list()` and `get()` returned nothing — and `nedb-cli repair`, whose whole
    // job is this, reported success without fixing it.
    //
    // Gated on "no collections" so a normal cold boot of a healthy store (itcd:
    // millions of objects) does not pay N extra index writes. A partially lost
    // index is repaired by the explicit `rebuild_id_index()` path.
    if db.id_index.collections().is_empty() && !nodes.is_empty() {
        let restored = rebuild_id_index_from_nodes(&db, &nodes);
        eprintln!("  [nedbd] id index was empty — rebuilt {} entries from objects", restored);
    }

    // Merkle head + tip, through the one shared implementation so the cold scan
    // and the explicit repair path can never drift apart.
    recompute_head_and_tip(&db, hashes, max_seq);

    // Write MANIFEST through the one canonical writer. The hand-rolled write
    // this replaces stored `seq: max_seq` (the last USED seq) — but the warm
    // boot loads `m.seq` as the NEXT-TO-ASSIGN counter, so a restart right
    // after a quiet cold scan handed the next write the tip's seq: a duplicate
    // seq in the log (seq_index overwrite, wrong since() page). flush_manifest
    // reads the live counter (already max_seq + 1) — correct by construction.
    db.flush_manifest();

    // Signal server: writes can now proceed
    ready_flag.store(true, Ordering::SeqCst);
    eprintln!("  [nedbd] background scan complete — seq={} objects={} MANIFEST written", max_seq, total);
}

/// Recompute the Merkle head and the tip hash from the full object-hash set.
///
/// Shared by the cold scan and by `repair()` so the two can never disagree
/// about what the head of a rebuilt database is. `hashes` must be every object
/// hash in the store; `max_seq` the highest seq observed.
fn recompute_head_and_tip(db: &Db, hashes: Vec<String>, max_seq: u64) {
    use blake2::{Blake2b512, Digest};
    let mut sorted_hashes = hashes;
    sorted_hashes.sort();
    let mut h = Blake2b512::new();
    h.update(max_seq.to_le_bytes());
    for hash_str in &sorted_hashes {
        h.update(hash_str.as_bytes());
    }
    *db.head.write() = hex::encode(&h.finalize()[..32]);

    // Tip = the highest-seq object indexed. Persisting its hash lets tip()
    // resolve O(1) on the next warm boot, before any scan repopulates seq_index.
    let tip_hash = db.seq_index.iter()
        .max_by_key(|kv| *kv.key())
        .map(|kv| kv.value().clone())
        .unwrap_or_default();
    *db.tip_hash.write() = (max_seq, tip_hash);
}

/// Reconstruct id-index entries from already-read nodes: for every (coll, id),
/// the winner is the HIGHEST seq, which is exactly what `put()` would have left
/// behind. Returns the number of entries written.
///
/// The id index is fully derivable from the object store because every object
/// carries its own `coll`, `id` and `seq` — so a lost WAL is recoverable, and
/// nothing here invents data.
fn rebuild_id_index_from_nodes(db: &Db, nodes: &[Node]) -> usize {
    let mut winner: std::collections::HashMap<(&str, &str), &Node> =
        std::collections::HashMap::new();
    for node in nodes {
        let key = (node.coll.as_str(), node.id.as_str());
        winner
            .entry(key)
            .and_modify(|cur| {
                if node.seq > cur.seq {
                    *cur = node;
                }
            })
            .or_insert(node);
    }
    let mut written = 0usize;
    for node in winner.into_values() {
        if db.publish_live(node).is_ok() {
            written += 1;
        }
    }
    // Persist immediately: a rebuild that only lands in the WAL would be lost
    // again by the very crash class this recovers from.
    if let Err(e) = db.id_index.try_flush_write_buf() {
        eprintln!("nedb: id-index rebuild flush failed: {}", e);
    }
    written
}

/// Wall-clock seconds since the Unix epoch, stamped on every node as `ts`.
///
/// On wasm32-unknown-unknown `std::time::SystemTime` has no clock to read, so
/// this falls back to a process-local monotonic counter. Ordering (the only
/// property the engine relies on for `ts`) is preserved; absolute values are
/// not wall-clock time. Native builds use the real clock, unchanged.
#[cfg(not(target_arch = "wasm32"))]
fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[cfg(target_arch = "wasm32")]
fn now() -> f64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static TICK: AtomicU64 = AtomicU64::new(1_700_000_000);
    TICK.fetch_add(1, Ordering::SeqCst) as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn hydration_loads_only_live_rows_and_keeps_writes_durable() {
        use serde_json::json;

        let dir = tempdir().unwrap();
        let coll = "hydration_docs";
        let (a_old, a_live, deleted);
        {
            let db = Db::open_with_hydration(dir.path(), None, false).unwrap();
            a_old = db.put(coll, "a", json!({"n": 1}), vec![], None, None).unwrap();
            a_live = db.put(coll, "a", json!({"n": 2}), vec![], None, None).unwrap();
            deleted = db.put(coll, "deleted", json!({"n": 3}), vec![], None, None).unwrap();
            db.delete(coll, "deleted").unwrap();
            db.flush_all();
        }
        {
            let db = Db::open_with_hydration(dir.path(), None, true).unwrap();
            let live = db.hydrated_live.as_ref().unwrap();
            assert!(live.contains_key(&a_live.hash));
            assert!(!live.contains_key(&a_old.hash));
            assert!(!live.contains_key(&deleted.hash));
            assert_eq!(db.id_index.list_ids(coll), vec!["a"]);
            assert_eq!(db.list(coll)[0].hash, a_live.hash);
            assert_eq!(db.get_as_of(coll, "deleted", deleted.seq).unwrap().hash, deleted.hash);

            let a = db.put(coll, "a", json!({"n": 4}), vec![], None, None).unwrap();
            db.put_batch(vec![(coll.into(), "b".into(), json!({"n": 5}), vec![], None, None)])
                .unwrap();
            assert!(live.contains_key(&a.hash));
            assert!(!live.contains_key(&a_live.hash));
            assert_eq!(db.id_index.list_ids(coll), vec!["a", "b"]);
            db.delete(coll, "a").unwrap();
            assert!(!live.contains_key(&a.hash));
            assert_eq!(db.list(coll).iter().map(|node| node.id.as_str()).collect::<Vec<_>>(), vec!["b"]);
            db.flush_all();
        }
        let db = Db::open_with_hydration(dir.path(), None, false).unwrap();
        assert!(db.hydrated_live.is_none());
        assert_eq!(db.list(coll)[0].data, json!({"n": 5}));
        assert_eq!(db.id_index.list_ids(coll), vec!["b"]);
        assert_eq!(db.get_as_of(coll, "a", a_old.seq).unwrap().hash, a_old.hash);
    }

    #[test]
    fn hydration_fails_if_a_live_object_cannot_be_verified() {
        let dir = tempdir().unwrap();
        let hash;
        // Loose substrate, pinned explicitly: this test removes a loose
        // object file on disk (the env default is now the v3 substrate).
        {
            let db = Db::open_with_hydration_substrate(dir.path(), None, false, Some(false)).unwrap();
            hash = db.put("docs", "missing", serde_json::json!({}), vec![], None, None)
                .unwrap().hash;
            db.flush_all();
        }
        std::fs::remove_file(dir.path().join("objects").join(&hash[..2]).join(&hash[2..]))
            .unwrap();
        assert!(Db::open_with_hydration_substrate(dir.path(), None, true, Some(false)).is_err());
    }

    #[test]
    fn hydrated_sql_reads_without_opening_object_or_id_files() {
        let dir = tempdir().unwrap();
        let node;
        // Loose substrate, pinned explicitly: this test hides a loose
        // object file on disk (the env default is now the v3 substrate).
        {
            let db = Db::open_with_hydration_substrate(dir.path(), None, false, Some(false)).unwrap();
            node = db.put("docs", "a", serde_json::json!({"n": 7}), vec![], None, None)
                .unwrap();
            db.flush_all();
        }
        let db = Arc::new(Db::open_with_hydration_substrate(dir.path(), None, true, Some(false)).unwrap());
        let index_path = dir.path().join("indexes/docs/id");
        let object_path = dir.path().join("objects").join(&node.hash[..2]).join(&node.hash[2..]);
        std::fs::rename(&index_path, index_path.with_extension("hidden")).unwrap();
        std::fs::write(&object_path, "corrupt").unwrap();

        assert_eq!(db.id_index.list_ids("docs"), vec!["a"]);
        assert_eq!(db.get("docs", "a").unwrap().hash, node.hash);
        assert_eq!(
            crate::nesql::run(&db, "SELECT n FROM docs WHERE n >= 7").unwrap(),
            vec![serde_json::json!({"n": 7})],
        );
        assert!(db.verify().1.contains(&node.hash));
        assert!(db.get_as_of("docs", "a", node.seq).is_none());
    }

    #[test]
    fn hydration_fails_if_a_live_pointer_is_empty() {
        let dir = tempdir().unwrap();
        {
            let db = Db::open_with_hydration(dir.path(), None, false).unwrap();
            db.id_index.set("docs", "a", "").unwrap();
            db.flush_all();
        }
        let error = Db::open_with_hydration(dir.path(), None, true).err().unwrap();
        assert!(error.to_string().contains("empty live id pointer"));
    }

    #[test]
    fn warm_hydration_reuses_a_complete_checkpoint() {
        let dir = tempdir().unwrap();
        let db = Db::open_with_hydration(dir.path(), None, true).unwrap();
        let node = db.put("docs", "a", serde_json::json!({"n": 7}), vec![], None, None).unwrap();
        db.flush_all();
        db.refresh_hydration_checkpoint().unwrap();
        drop(db);

        // A checkpoint write removes this abandoned temporary file before
        // replacing the frame. Its presence detects an unnecessary rewrite.
        let abandoned = dir.path().join("checkpoints/native-live-v1.tmp");
        std::fs::write(&abandoned, b"abandoned").unwrap();
        let db = Db::open_with_hydration(dir.path(), None, true).unwrap();
        assert!(!db.id_index.is_hydrated());
        db.run_hydration_pass(|| false, true).unwrap();
        assert!(db.id_index.is_hydrated());
        assert_eq!(db.get("docs", "a").unwrap().hash, node.hash);
        assert!(abandoned.is_file());
    }

    #[test]
    fn warm_hydration_refreshes_an_incomplete_checkpoint_at_the_same_tip() {
        let dir = tempdir().unwrap();
        let db = Db::open_with_hydration(dir.path(), None, true).unwrap();
        let node = db.put("docs", "a", serde_json::json!({"n": 7}), vec![], None, None).unwrap();
        db.flush_all();
        db.refresh_hydration_checkpoint().unwrap();
        drop(db);

        let mut checkpoint = hydration_checkpoint::load(dir.path(), None).unwrap().unwrap();
        checkpoint.nodes.retain(|entry| entry.hash != node.hash);
        hydration_checkpoint::write(dir.path(), None, &checkpoint).unwrap();

        let db = Db::open_with_hydration(dir.path(), None, true).unwrap();
        db.run_hydration_pass(|| false, true).unwrap();
        let refreshed = hydration_checkpoint::load(dir.path(), None).unwrap().unwrap();
        assert_eq!(refreshed.seq, checkpoint.seq);
        assert_eq!(refreshed.head, checkpoint.head);
        assert!(refreshed.nodes.iter().any(|entry| entry.hash == node.hash));
    }

    #[test]
    fn warm_hydration_still_verifies_the_canonical_object() {
        let dir = tempdir().unwrap();
        // Loose substrate, pinned explicitly: this test rewrites a loose
        // object file on disk (the env default is now the v3 substrate).
        let db = Db::open_with_hydration_substrate(dir.path(), None, true, Some(false)).unwrap();
        let node = db.put("docs", "a", serde_json::json!({"n": 7}), vec![], None, None).unwrap();
        db.flush_all();
        db.refresh_hydration_checkpoint().unwrap();
        drop(db);

        let object_path = dir.path().join("objects").join(&node.hash[..2]).join(&node.hash[2..]);
        std::fs::write(object_path, b"modified").unwrap();
        let db = Db::open_with_hydration_substrate(dir.path(), None, true, Some(false)).unwrap();
        assert!(db.run_hydration_pass(|| false, true).is_err());
        assert!(!db.id_index.is_hydrated());
        assert!(db.get("docs", "a").is_none());
        assert!(db.verify().1.contains(&node.hash));
        assert!(hydration_checkpoint::load(dir.path(), None).unwrap().is_none());
    }

    #[test]
    fn queued_checkpoint_rewrites_an_unchanged_database() {
        use std::time::{Duration, Instant};

        assert!(!Db::in_memory().request_hydration_checkpoint());
        let dir = tempdir().unwrap();
        let db = Arc::new(Db::open_with_hydration(dir.path(), None, true).unwrap());
        let path = dir.path().join("checkpoints/native-live-v1.bin");
        assert!(path.is_file());
        assert!(!db.request_hydration_checkpoint());
        Db::start_hydration_service(&db);
        std::fs::remove_file(&path).unwrap();
        let head = db.head();
        let seq = db.seq.load(Ordering::Acquire);
        assert!(db.request_hydration_checkpoint());
        assert!(db.request_hydration_checkpoint());

        let deadline = Instant::now() + Duration::from_secs(3);
        while !path.is_file() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let checkpoint = hydration_checkpoint::load(dir.path(), None).unwrap().unwrap();
        assert_eq!(checkpoint.head, head);
        assert_eq!(checkpoint.seq, seq);
        assert!(checkpoint.nodes.is_empty());
    }

    #[test]
    fn put_and_get() {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        db.put(
            "blocks", "618000",
            serde_json::json!({"height": 618000, "hash": "0000abc"}),
            vec![], None, None,
        ).unwrap();
        let node = db.get("blocks", "618000").unwrap();
        assert_eq!(node.id, "618000");
        assert_eq!(node.data["height"], 618000);
    }

    #[test]
    fn order_by_with_sorted_index() {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        db.create_sorted_index("blocks", "height");
        for h in [3u64, 1, 5, 2, 4] {
            db.put("blocks", &h.to_string(),
                serde_json::json!({"height": h}),
                vec![], None, None).unwrap();
        }
        let asc = db.order_by_asc("blocks", "height", 3);
        let heights: Vec<u64> = asc.iter()
            .filter_map(|n| n.data["height"].as_u64())
            .collect();
        assert_eq!(heights, vec![1, 2, 3]);
    }

    #[test]
    fn sorted_indexes_only_return_current_live_versions() {
        use serde_json::json;

        let db = Db::in_memory();
        let appointments = "appointments";
        db.create_sorted_index(appointments, "client_id");
        db.create_sorted_index(appointments, "start");
        db.put(
            appointments, "moved", json!({"client_id": 10, "start": "2026-11-29"}),
            vec![], None, None,
        ).unwrap();
        let deleted = db.put(
            appointments, "deleted", json!({"client_id": 10, "start": "2026-11-30"}),
            vec![], None, None,
        ).unwrap();
        let current = db.put(
            appointments, "moved", json!({"client_id": 30, "start": "2026-12-01"}),
            vec![], None, None,
        ).unwrap();
        assert!(db.delete(appointments, "deleted").unwrap());
        let exact = db.index_lookup(appointments, "client_id", &[json!(10), json!(30)]).unwrap();
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].hash, current.hash);

        let bound = json!("2026-11-30");
        let range = db.range_scan(appointments, "start", Some(&bound), None, true, false)
            .unwrap();
        assert_eq!(range.len(), 1);
        assert_eq!(range[0].hash, current.hash);
        assert_eq!(db.order_by_asc(appointments, "start", 1)[0].hash, current.hash);
        assert_eq!(
            db.get_as_of(appointments, "deleted", deleted.seq).unwrap().hash,
            deleted.hash,
        );
    }

    #[test]
    fn causal_trace() {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        let a = db.put("ops", "a", serde_json::json!({"op": "create"}), vec![], None, None).unwrap();
        let b = db.put("ops", "b", serde_json::json!({"op": "transfer"}), vec![a.hash.clone()], None, None).unwrap();
        let c = db.put("ops", "c", serde_json::json!({"op": "burn"}), vec![b.hash.clone()], None, None).unwrap();

        let trace = db.trace(&c.hash, false, 10);
        assert_eq!(trace.len(), 3);  // c → b → a
    }

    #[test]
    fn as_of() {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        let v1 = db.put("docs", "x", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
        let _v2 = db.put("docs", "x", serde_json::json!({"v": 2}), vec![], None, None).unwrap();

        let at_v1 = db.get_as_of("docs", "x", v1.seq).unwrap();
        assert_eq!(at_v1.data["v"], 1);
        let current = db.get("docs", "x").unwrap();
        assert_eq!(current.data["v"], 2);
    }

    #[test]
    fn wall_clock_as_of_resolves_through_seq_at() {
        // The full chain a datetime AS OF rides: put stamps its ts, the ts
        // index holds it, seq_at binary-searches back to the right write.
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();

        let v1 = db.put("docs", "x", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
        let v2 = db.put("docs", "x", serde_json::json!({"v": 2}), vec![], None, None).unwrap();
        let v3 = db.put("docs", "x", serde_json::json!({"v": 3}), vec![], None, None).unwrap();

        // Ground truth: each node's own ts resolves to ITSELF (the boundary
        // case — "at or before" includes the write that happened exactly then).
        assert_eq!(db.seq_at(v1.ts), Some(v1.seq));
        assert_eq!(db.seq_at(v2.ts), Some(v2.seq));
        assert_eq!(db.seq_at(v3.ts), Some(v3.seq));

        // One microsecond BEFORE v2's ts resolves to v1 — "state as known at
        // that moment", not "state as of the next write".
        assert_eq!(db.seq_at(v2.ts - 0.000001), Some(v1.seq));
        assert_eq!(db.seq_at(v3.ts - 0.000001), Some(v2.seq));

        // Between writes: still the last write at or before.
        assert_eq!(db.seq_at((v1.ts + v2.ts) / 2.0), Some(v1.seq));

        // Before the store existed: could-not-determine, not a guess.
        assert_eq!(db.seq_at(0.0), None);
        // Long after: clamps to the newest write (the tip's seq).
        assert_eq!(db.seq_at(9_999_999_999.0), Some(v3.seq));
    }

    #[test]
    fn ts_index_survives_reopen_via_cold_scan() {
        // Warm starts skip the scan and the index comes back empty — the
        // SAME session-scoped coverage seq_index has, gated by the same
        // flag. A cold start (fresh open of the same dir in a new Db) fills
        // it back. This is the reopen half of the contract.
        let dir = tempdir().unwrap();
        let ts_to_seq;
        {
            let db = Db::open(dir.path(), None).unwrap();
            let v1 = db.put("docs", "x", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
            ts_to_seq = (v1.ts, v1.seq);
            db.flush_all();
        }
        {
            let db = Db::open(dir.path(), None).unwrap();
            // A reopen of a healthy store is a WARM boot — the scan is skipped
            // by design and the wall-clock index is empty with it. The
            // contract: not-ready gate + could-not-determine, never a guess.
            // (A deployment that needs wall-clock AS OF after warm boots runs
            // `nedb-cli repair`, exactly as it would for `since()`.)
            if !db.ts_index_ready() {
                assert_eq!(db.seq_at(ts_to_seq.0), None,
                    "an unindexed moment must answer could-not-determine, never guess");
            }
            // The forced cold path fills it: explicit repair semantics.
            let restored = db.rebuild_id_index().expect("rebuild runs");
            assert!(restored >= 1);
            let got = db.seq_at(ts_to_seq.0);
            assert_eq!(got, Some(ts_to_seq.1), "after the rebuild, the moment resolves");
            // And it resolves to the WRITE, not to one-after: the boundary.
            let node = db.get_as_of("docs", "x", got.unwrap()).unwrap();
            assert_eq!(node.data["v"], 1);
        }
    }

    #[test]
    fn monotonic_put_keeps_the_index_sorted_without_resorting() {
        // The common path: every put appends a strictly-later ts. The index
        // must stay sorted by construction — a binary search over an
        // unsorted array answers randomly, which is worse than answering
        // nothing.
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        let mut last_ts = 0.0f64;
        for i in 0..50 {
            let n = db.put("docs", &format!("id-{}", i), serde_json::json!({"i": i}), vec![], None, None).unwrap();
            assert!(n.ts >= last_ts, "the sequencer stamps monotonically");
            last_ts = n.ts;
        }
        // Every write resolves to ITSELF — only true if the index is sorted
        // with seq tie-breaks (rapid puts share one clock tick; a binary
        // search over unsorted equal-ts runs answers arbitrarily).
        for seq in 1..=50u64 {
            let n = db
                .get_hash_by_seq(seq)
                .and_then(|h| db.objects.read(&h).ok())
                .unwrap_or_else(|| panic!("seq {} must resolve", seq));
            if seq <= 12 {
                if let Ok(idx) = db.ts_index.read() {
                    eprintln!("DBG seq {} ts {} idx[seq]={:?} idx_len {}",
                        seq, n.ts, idx.get(seq as usize), idx.len());
                }
            }
            assert_eq!(
                db.seq_at(n.ts),
                Some(n.seq),
                "write at seq {} (ts {}) must resolve to itself",
                n.seq,
                n.ts
            );
        }
    }
}

#[cfg(test)]
mod tests_v2 {
    use super::*;
    use tempfile::tempdir;

    // ── a DELETE is a tombstone, not an erasure ─────────────────────────────
    //
    // `delete()` used to just remove the live id pointer, which made the
    // document's whole history unreachable: `AS OF` enumerates ids from
    // `id_index`, so a deleted id was skipped at EVERY sequence — including
    // sequences long before the delete, where the row demonstrably existed.
    //
    // Nothing was lost on disk. The tombstone node keeps a `prev` link to the
    // full version chain and `verify()` counted every object as healthy — which
    // makes it the worst kind of data loss, the kind that passes its own audit.
    // The pointer is now MOVED to the graveyard instead of dropped.

    #[test]
    fn a_deleted_documents_history_is_still_readable_before_the_delete() {
        let db = Db::in_memory();
        let v1 = db.put("o", "a", serde_json::json!({"t": 55}), vec![], None, None).unwrap();
        let v2 = db.put("o", "a", serde_json::json!({"t": 66}), vec![], None, None).unwrap();
        assert!(db.delete("o", "a").unwrap());

        // Gone from the present — a delete must still delete.
        assert!(db.get("o", "a").is_none(), "a deleted doc must not be visible now");

        // …and readable at each sequence it existed at.
        let at_v1 = db.get_as_of("o", "a", v1.seq).expect("the ORIGINAL value survives");
        assert_eq!(at_v1.data["t"], serde_json::json!(55));
        let at_v2 = db.get_as_of("o", "a", v2.seq).expect("the UPDATED value survives");
        assert_eq!(at_v2.data["t"], serde_json::json!(66));
    }

    #[test]
    fn as_of_the_tombstone_or_later_reports_the_document_absent() {
        let db = Db::in_memory();
        db.put("o", "a", serde_json::json!({"t": 55}), vec![], None, None).unwrap();
        db.delete("o", "a").unwrap();
        let tomb_seq = db.tip().expect("the tombstone is the tip").seq;

        assert!(db.get_as_of("o", "a", tomb_seq).is_none(),
                "at the delete's own sequence the document is gone");
        assert!(db.get_as_of("o", "a", tomb_seq + 10).is_none(), "and after it");
        // Never the tombstone node itself: `{_deleted, _prev}` is bookkeeping,
        // and surfacing it would look like a document with strange fields.
        for s in 0..=tomb_seq + 1 {
            if let Some(n) = db.get_as_of("o", "a", s) {
                assert!(n.data.get("_deleted").is_none(),
                        "seq {} surfaced the tombstone as a document: {:?}", s, n.data);
            }
        }
    }

    #[test]
    fn an_as_of_query_lists_deleted_ids_alongside_live_ones() {
        let db = Db::in_memory();
        db.put("o", "keep", serde_json::json!({"n": 1}), vec![], None, None).unwrap();
        let gone = db.put("o", "gone", serde_json::json!({"n": 2}), vec![], None, None).unwrap();
        db.delete("o", "gone").unwrap();

        assert_eq!(db.id_index.list_ids("o"), vec!["keep".to_string()],
                   "the live index holds only the living");
        assert_eq!(db.list_ids_including_deleted("o"),
                   vec!["gone".to_string(), "keep".to_string()],
                   "AS OF must consider both, in a stable order");

        // The query path, end to end — this is what actually regressed.
        let (rows, _) = crate::nql::query(&db, &format!("FROM o AS OF {}", gone.seq)).unwrap();
        let ids: Vec<&str> = rows.iter().filter_map(|r| r["_id"].as_str()).collect();
        assert!(ids.contains(&"gone"), "AS OF must see the deleted row: {:?}", ids);
        assert!(ids.contains(&"keep"), "{:?}", ids);

        // And the present must not.
        let (now, _) = crate::nql::query(&db, "FROM o").unwrap();
        let ids: Vec<&str> = now.iter().filter_map(|r| r["_id"].as_str()).collect();
        assert_eq!(ids, vec!["keep"], "a delete still deletes");
    }

    #[test]
    fn a_recreated_id_keeps_the_history_from_before_its_delete() {
        // The edge case the graveyard fallback exists for: a `put` after a
        // delete starts a FRESH chain with no `prev`, so the live chain cannot
        // reach a sequence from before the delete. Only the graveyard can.
        let db = Db::in_memory();
        let old = db.put("o", "a", serde_json::json!({"era": "first"}), vec![], None, None).unwrap();
        db.delete("o", "a").unwrap();
        let new = db.put("o", "a", serde_json::json!({"era": "second"}), vec![], None, None).unwrap();

        assert_eq!(db.get("o", "a").unwrap().data["era"], serde_json::json!("second"));
        assert_eq!(db.get_as_of("o", "a", new.seq).unwrap().data["era"],
                   serde_json::json!("second"));
        assert_eq!(db.get_as_of("o", "a", old.seq).expect("the FIRST era survives").data["era"],
                   serde_json::json!("first"),
                   "re-creating an id must not orphan what came before it");
    }

    #[test]
    fn the_graveyard_survives_a_reopen() {
        // A tombstone pointer lost to a restart would put the history back out
        // of reach — the exact bug, just deferred. So it is flushed with the
        // live index and read back from disk.
        let dir = tempdir().unwrap();
        let seq = {
            let db = Db::open(dir.path(), None).unwrap();
            let v1 = db.put("o", "a", serde_json::json!({"t": 7}), vec![], None, None).unwrap();
            db.delete("o", "a").unwrap();
            db.try_flush_all().expect("flush must succeed");
            v1.seq
        };
        let db = Db::open(dir.path(), None).unwrap();
        assert!(db.get("o", "a").is_none(), "still deleted after a reopen");
        assert_eq!(db.get_as_of("o", "a", seq).expect("history survives a reopen").data["t"],
                   serde_json::json!(7));
        assert_eq!(db.list_ids_including_deleted("o"), vec!["a".to_string()]);
    }

    #[test]
    fn the_graveyard_is_invisible_to_everything_that_enumerates_the_store() {
        // It adds a directory to the data dir, so the risk is that it shows up
        // as a phantom COLLECTION or a phantom OBJECT. Both enumerations are
        // rooted at their own subdirectory rather than at the data dir, which
        // is why it cannot — but that is exactly the kind of reasoning worth
        // pinning, because a stray "graveyard" collection would be nasty and
        // would only surface in someone's UI.
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        db.put("orders", "a", serde_json::json!({"t": 1}), vec![], None, None).unwrap();
        // A surviving sibling. This used to be load-bearing: with `a` alone,
        // `orders` had no index entries left and so no directory to enumerate,
        // and the test would have asserted the wrong thing for a reason that
        // had nothing to do with the graveyard. The collection registry fixed
        // that — an emptied collection stays in the namespace — so the sibling
        // is now just a second row.
        db.put("orders", "b", serde_json::json!({"t": 2}), vec![], None, None).unwrap();
        db.delete("orders", "a").unwrap();
        db.try_flush_all().unwrap();

        let colls = db.collections();
        assert!(!colls.iter().any(|c| c == "graveyard"),
                "the graveyard must not look like a collection: {:?}", colls);
        assert_eq!(colls, vec!["orders".to_string()]);

        let (_checked, tampered) = db.verify();
        assert!(tampered.is_empty(), "{:?}", tampered);
    }

    #[test]
    fn a_delete_leaves_the_hash_chain_verifiable() {
        // The graveyard is an index, not a second source of truth: it must not
        // be able to make `verify()` disagree with the objects on disk.
        let db = Db::in_memory();
        db.put("o", "a", serde_json::json!({"t": 1}), vec![], None, None).unwrap();
        db.put("o", "b", serde_json::json!({"t": 2}), vec![], None, None).unwrap();
        db.delete("o", "a").unwrap();
        let (checked, tampered) = db.verify();
        assert!(tampered.is_empty(), "a delete must not break verify(): {:?}", tampered);
        assert!(checked >= 3, "the tombstone is an object too, got {}", checked);
    }

    #[test]
    fn deleting_a_missing_id_stays_a_no_op() {
        let db = Db::in_memory();
        assert!(!db.delete("o", "nope").unwrap(), "nothing to delete");
        assert!(db.list_ids_including_deleted("o").is_empty(),
                "a failed delete must not put anything in the graveyard");
    }

    #[test]
    fn seq_index_populated_on_put() {
        let db = Db::in_memory();
        let a = db.put("item", "a", serde_json::json!({"x": 1}), vec![], None, None).unwrap();
        let b = db.put("item", "b", serde_json::json!({"x": 2}), vec![], None, None).unwrap();
        assert_eq!(db.get_hash_by_seq(a.seq), Some(a.hash.clone()));
        assert_eq!(db.get_hash_by_seq(b.seq), Some(b.hash.clone()));
        assert_eq!(db.get_hash_by_seq(9999), None);
    }

    #[test]
    fn tip_and_since() {
        let db = Db::in_memory();
        // Empty db: no tip, empty changefeed.
        assert!(db.tip().is_none());
        assert!(db.since(0, 0).nodes.is_empty());

        let a = db.put("item", "a", serde_json::json!({"x": 1}), vec![], None, None).unwrap();
        let b = db.put("item", "b", serde_json::json!({"x": 2}), vec![], None, None).unwrap();

        // tip() = the most recent write (highest seq), returned as a full node.
        let t = db.tip().expect("tip after writes");
        assert_eq!(t.seq, b.seq);
        assert_eq!(t.id, "b");
        assert_eq!(t.hash, b.hash);

        // since(after_seq, limit) — EXCLUSIVE cursor, bounded page + envelope.
        let after_a = db.since(a.seq, 0);
        assert_eq!(after_a.nodes.len(), 1);
        assert_eq!(after_a.nodes[0].id, "b");
        assert_eq!(after_a.from_seq, a.seq);
        assert_eq!(after_a.to_seq, b.seq);
        assert_eq!(after_a.head_seq, b.seq);
        assert!(!after_a.has_more);

        // Nothing written after the tip.
        assert!(db.since(b.seq, 0).nodes.is_empty());

        // `limit` bounds the page and sets has_more; resume from to_seq.
        let c = db.put("item", "c", serde_json::json!({"x": 3}), vec![], None, None).unwrap();
        let page = db.since(a.seq, 1);             // (a..] capped at 1 -> [b], more pending
        assert_eq!(page.nodes.len(), 1);
        assert_eq!(page.nodes[0].id, "b");
        assert_eq!(page.to_seq, b.seq);
        assert!(page.has_more);
        let page2 = db.since(page.to_seq, 1);      // resume from b -> [c], done
        assert_eq!(page2.nodes.len(), 1);
        assert_eq!(page2.nodes[0].id, "c");
        assert_eq!(page2.to_seq, c.seq);
        assert!(!page2.has_more);
    }

    #[test]
    fn tip_collection_per_chain() {
        // The ITC sync-client case: separate chains in separate collections; a
        // consumer resumes ONE without pulling global tip and filtering.
        let db = Db::in_memory();
        assert!(db.tip_collection("blocks").is_none());

        db.put("blocks", "b0", serde_json::json!({"h": 0}), vec![], None, None).unwrap();
        db.put("tx",     "t0", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
        let b1 = db.put("blocks", "b1", serde_json::json!({"h": 1}), vec![], None, None).unwrap();
        let t1 = db.put("tx",     "t1", serde_json::json!({"v": 2}), vec![], None, None).unwrap();

        // global tip = latest write overall (t1)
        assert_eq!(db.tip().unwrap().id, "t1");
        // collection-local tips = latest write in each collection
        let bt = db.tip_collection("blocks").expect("blocks tip");
        assert_eq!(bt.id, "b1");
        assert_eq!(bt.seq, b1.seq);
        assert_eq!(db.tip_collection("tx").unwrap().seq, t1.seq);
        assert!(db.tip_collection("absent").is_none());
    }

    #[test]
    fn seq_index_survives_batch() {
        let db = Db::in_memory();
        let nodes = db.put_batch(vec![
            ("item".into(), "x".into(), serde_json::json!({"v": 1}), vec![], None, None),
            ("item".into(), "y".into(), serde_json::json!({"v": 2}), vec![], None, None),
        ]).unwrap();
        for node in &nodes {
            assert_eq!(db.get_hash_by_seq(node.seq), Some(node.hash.clone()));
        }
    }

    /// Regression: put_batch must remove the superseded version's sorted-index
    /// entries, exactly like put() does. Old behavior left the old hashes in
    /// the BTree — ORDER BY returned superseded rows alongside current ones
    /// (they resolve fine through the content-addressed store, which made the
    /// stale rows look legitimate).
    #[test]
    fn put_batch_removes_superseded_sorted_index_entries() {
        let db = Db::in_memory();
        db.create_sorted_index("blocks", "height");
        db.put("blocks", "x", serde_json::json!({"height": 1}), vec![], None, None).unwrap();
        db.put_batch(vec![
            ("blocks".into(), "x".into(), serde_json::json!({"height": 99}), vec![], None, None),
        ]).unwrap();

        let asc = db.order_by_asc("blocks", "height", 10);
        assert_eq!(asc.len(), 1, "stale index entry for the superseded version must be gone");
        assert_eq!(asc[0].data["height"], 99);
        assert_eq!(asc[0].id, "x");
    }

    /// S3: put_batch extends the Merkle head by exactly the per-node
    /// recurrence (recomputed independently here from the returned
    /// nodes), settles tips on each collection's highest-seq node, and
    /// leaves the chain verifiable — the batch is one chain step, just
    /// computed under one lock.
    #[test]
    fn put_batch_head_matches_per_node_recurrence() {
        use blake2::{Blake2b512, Digest};
        let db = Db::in_memory();
        // Register both collections first: registration writes its own
        // META nodes into the chain, so the recurrence below must start
        // from the head AFTER registration, over a batch that touches
        // only already-known collections.
        db.put_batch(vec![
            ("a".into(), "seed".into(), serde_json::json!({"n": 0}), vec![], None, None),
            ("b".into(), "seed".into(), serde_json::json!({"n": 0}), vec![], None, None),
        ]).unwrap();
        let genesis = db.head();
        let nodes = db.put_batch(vec![
            ("a".into(), "x".into(), serde_json::json!({"n": 1}), vec![], None, None),
            ("a".into(), "y".into(), serde_json::json!({"n": 2}), vec![], None, None),
            ("b".into(), "z".into(), serde_json::json!({"n": 3}), vec!["cause-1".into()], None, None),
        ]).unwrap();
        let mut head = genesis;
        for node in &nodes {
            let mut h = Blake2b512::new();
            h.update(head.as_bytes());
            h.update(node.seq.to_le_bytes());
            h.update(node.hash.as_bytes());
            head = hex::encode(&h.finalize()[..32]);
        }
        assert_eq!(db.head(), head);
        assert_eq!(db.tip().unwrap().hash, nodes[2].hash);
        assert_eq!(db.tip_collection("a").unwrap().hash, nodes[1].hash);
        let (checked, bad) = db.verify();
        assert!(checked >= 3 && bad.is_empty(), "verify: {} {:?}", checked, bad);
    }

    /// Updates without any sorted index must keep full version-chain semantics
    /// (guards the new skip-old-object-read fast path in put()).
    #[test]
    fn update_without_indexes_preserves_chain() {
        let db = Db::in_memory();
        let v1 = db.put("docs", "x", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
        let v2 = db.put("docs", "x", serde_json::json!({"v": 2}), vec![], None, None).unwrap();
        assert_eq!(v2.prev.as_deref(), Some(v1.hash.as_str()), "prev chain must survive the fast path");
        assert_eq!(db.get("docs", "x").unwrap().data["v"], 2);
        assert_eq!(db.get_as_of("docs", "x", v1.seq).unwrap().data["v"], 1);
    }

    #[test]
    fn link_and_neighbors() {
        let db = Db::in_memory();
        db.put("driver", "d1", serde_json::json!({"name": "Bob"}),   vec![], None, None).unwrap();
        db.put("driver", "d2", serde_json::json!({"name": "Carol"}), vec![], None, None).unwrap();
        db.put("trip",   "t1", serde_json::json!({"status": "req"}), vec![], None, None).unwrap();
        db.put("trip",   "t2", serde_json::json!({"status": "req"}), vec![], None, None).unwrap();

        db.link("driver:d1", "handles", "trip:t1").unwrap();
        db.link("driver:d1", "handles", "trip:t2").unwrap();
        db.link("driver:d2", "handles", "trip:t1").unwrap();

        let d1_trips = db.neighbors("driver:d1", "handles");
        assert_eq!(d1_trips.len(), 2);
        let ids: std::collections::HashSet<&str> = d1_trips.iter().map(|n| n.id.as_str()).collect();
        assert!(ids.contains("t1") && ids.contains("t2"));

        let d2_trips = db.neighbors("driver:d2", "handles");
        assert_eq!(d2_trips.len(), 1);
        assert_eq!(d2_trips[0].id, "t1");
    }

    #[test]
    fn link_stored_in_links_collection() {
        // Links are stored as __links__ documents, not as graph edges.
        // The __links__ collection is NQL-queryable and consistent with the PyO3 binding.
        let db = Db::in_memory();
        db.put("driver", "d1", serde_json::json!({"name": "Bob"}),   vec![], None, None).unwrap();
        db.put("trip",   "t1", serde_json::json!({"status": "req"}), vec![], None, None).unwrap();
        db.link("driver:d1", "handles", "trip:t1").unwrap();
        // Verify the __links__ document was created
        let link_doc = db.get("__links__", "driver:d1|handles|trip:t1");
        assert!(link_doc.is_some(), "__links__ doc should exist");
        let doc = link_doc.unwrap();
        assert_eq!(doc.data["_from"], "driver:d1");
        assert_eq!(doc.data["_rel"],  "handles");
        assert_eq!(doc.data["_to"],   "trip:t1");
        // neighbors() resolves to the target node
        let nb = db.neighbors("driver:d1", "handles");
        assert_eq!(nb.len(), 1);
        assert_eq!(nb[0].id, "t1");
    }

    /// A lost id-index WAL must be recoverable: the objects carry coll/id/seq,
    /// so `repair()` can reconstruct every row, and the repaired database must
    /// reopen WARM with a valid head.
    ///
    /// Regression for 2.8.5, where the cold scan rebuilt seq_index, coll_tips,
    /// head and MANIFEST but never the id index — so a database in this state
    /// returned 0 rows from `list()` while `verify()` reported every object
    /// healthy, and `nedb-cli repair` printed success without fixing anything.
    #[test]
    fn repair_rebuilds_id_index_after_lost_wal() {
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            for i in 0..25 {
                db.put("rows", &format!("r{}", i), serde_json::json!({"i": i}), vec![], None, None)
                    .unwrap();
            }
            db.put("rows", "r0", serde_json::json!({"i": 0, "v": 2}), vec![], None, None).unwrap();
            db.try_flush_all().unwrap();
        }

        // Simulate the lost WAL: objects survive, the id index does not.
        std::fs::remove_dir_all(dir.path().join("indexes")).unwrap();

        {
            let db = Db::open(dir.path(), None).unwrap();
            assert_eq!(db.list("rows").len(), 0, "precondition: rows unreachable");
            let (ok, bad) = db.verify();
            assert!(ok > 0 && bad.is_empty(), "objects must still be intact and verifying");

            let written = db.repair().unwrap();
            // 25 rows plus the one `_nedb.collections` record that registered
            // the collection. The registry is written through the ordinary
            // object path precisely so that repair, verify and replication
            // cover it without knowing it is special.
            assert_eq!(written, 26, "one entry per distinct (coll, id)");
            assert_eq!(db.list("rows").len(), 25, "every row must come back");

            // The winner for a re-put id is the HIGHEST seq, matching put().
            let r0 = db.get("rows", "r0").expect("r0 present");
            assert_eq!(r0.data.get("v").and_then(|v| v.as_i64()), Some(2),
                "repair must restore the latest version, not an older one");
        }

        // A repaired database must reopen warm with a real head.
        let db3 = Db::open(dir.path(), None).unwrap();
        assert_eq!(db3.list("rows").len(), 25);
        assert!(!db3.head().is_empty(), "repair must leave a valid MANIFEST head");
        assert!(db3.tip_collection("rows").is_some(), "tip_collection must resolve after repair");
    }

    /// `since()` must never report "caught up" while the cursor is behind head.
    ///
    /// Regression for 2.8.5: on a warm boot the seq index is empty by design
    /// (the warm path skips the scan), so every seq lookup missed and `since()`
    /// returned zero nodes with `has_more = false` — identical to genuinely up
    /// to date. A consumer following the documented drain loop stopped one call
    /// in, on a database with every record unread.
    #[test]
    fn since_never_reports_caught_up_while_behind_head() {
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            for i in 0..10 {
                db.put("rows", &format!("r{}", i), serde_json::json!({"i": i}), vec![], None, None)
                    .unwrap();
            }
            db.try_flush_all().unwrap();
        }

        // Warm reopen: startup is "complete" in O(1) because the scan is skipped.
        let db2 = Db::open(dir.path(), None).unwrap();
        let st = db2.scan_status();
        assert!(st.tip_seq > 0, "log has entries");
        assert!(
            !st.seq_index_ready,
            "warm boot leaves the seq index cold — that is the honest signal"
        );

        let batch = db2.since(0, 100);
        assert!(
            batch.to_seq < batch.head_seq,
            "cursor is behind the log head in this state"
        );
        assert!(
            batch.has_more,
            "has_more must be true while the cursor is behind head — otherwise the \
             consumer reads 'caught up' and stops with every record unread"
        );

        // After a repair the index resolves and the drain actually completes.
        db2.repair().unwrap();
        assert!(db2.scan_status().seq_index_ready);
        let drained = db2.since(0, 100);
        assert!(!drained.has_more, "genuinely caught up reports has_more=false");

        // KNOWN SHARP EDGE, pinned here deliberately: the cursor is EXCLUSIVE
        // and seqs start at 0, so `since(0, _)` returns (0, head] and whatever
        // holds seq 0 is not reachable through any cursor value. Changing the
        // cursor convention would break existing replication consumers, so this
        // is documented rather than silently altered.
        //
        // The collection registry softened it by accident and in the right
        // direction: seq 0 is now the `_nedb.collections` record rather than a
        // user's first row, so all 10 writes drain. A replica seeded from
        // since() alone is still one record short — but the record it misses is
        // one it can re-derive, instead of somebody's data.
        assert_eq!(
            drained.nodes.len(),
            10,
            "since(0) is exclusive of seq 0 — see the sharp edge noted above"
        );
        assert!(
            drained.nodes.iter().all(|n| n.seq >= 1),
            "seq 0 is unreachable via since()"
        );
    }

    #[test]
    fn link_missing_node_errors() {
        let db = Db::in_memory();
        db.put("driver", "d1", serde_json::json!({}), vec![], None, None).unwrap();
        assert!(db.link("driver:d1", "handles", "trip:ghost").is_err());
    }

    #[test]
    fn link_durable_survives_reopen() {
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            db.put("driver", "d1", serde_json::json!({"name": "Bob"}),   vec![], None, None).unwrap();
            db.put("trip",   "t1", serde_json::json!({"status": "req"}), vec![], None, None).unwrap();
            db.link("driver:d1", "handles", "trip:t1").unwrap();
        }
        let db2 = Db::open(dir.path(), None).unwrap();
        db2.startup_ready.store(true, std::sync::atomic::Ordering::SeqCst);
        let trips = db2.neighbors("driver:d1", "handles");
        assert_eq!(trips.len(), 1);
        assert_eq!(trips[0].id, "t1");
    }

    #[test]
    fn tip_survives_warm_restart() {
        // v2.5.43: tip() returns the last written object AND survives a warm restart.
        // On reopen the seq_index is cold (warm start skips the scan), so tip() must
        // resolve the last write via the MANIFEST tip_hash fallback — no scan.
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            db.put("blocks", "b1", serde_json::json!({"h": 1}), vec![], None, None).unwrap();
            db.put("blocks", "b2", serde_json::json!({"h": 2}), vec![], None, None).unwrap();
            db.flush_all(); // persists MANIFEST incl. tip_hash
            assert_eq!(db.tip().expect("tip in-session").id, "b2");
        }
        // Warm reopen: MANIFEST present -> no cold scan -> seq_index cold.
        let db2 = Db::open(dir.path(), None).unwrap();
        assert!(db2.get_hash_by_seq(1).is_none(), "seq_index is cold on a warm boot");
        let tip = db2.tip().expect("tip() must survive a warm restart");
        assert_eq!(tip.id, "b2");
        assert_eq!(tip.data.get("h").and_then(|v| v.as_i64()), Some(2));
    }

    #[test]
    fn tip_collection_survives_warm_restart() {
        // Same contract as tip(), per collection: itc-node-rs resumes headers /
        // blocks / l2_receipts independently, so each must be its own durable
        // resume point — not just the global tip.
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            db.put("blocks", "b1", serde_json::json!({"h": 1}), vec![], None, None).unwrap();
            db.put("tx",     "t1", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
            let b2 = db.put("blocks", "b2", serde_json::json!({"h": 2}), vec![], None, None).unwrap();
            db.flush_all(); // persists MANIFEST incl. coll_tips
            assert_eq!(db.tip_collection("blocks").unwrap().id, "b2");
            assert_eq!(db.tip_collection("blocks").unwrap().seq, b2.seq);
        }
        // Warm reopen: MANIFEST present -> no cold scan -> seq_index cold.
        let db2 = Db::open(dir.path(), None).unwrap();
        assert!(db2.get_hash_by_seq(0).is_none(), "seq_index is cold on a warm boot");
        let blocks_tip = db2.tip_collection("blocks").expect("tip_collection must survive a warm restart");
        assert_eq!(blocks_tip.id, "b2");
        assert_eq!(blocks_tip.data.get("h").and_then(|v| v.as_i64()), Some(2));
        let tx_tip = db2.tip_collection("tx").expect("tx tip must also survive");
        assert_eq!(tx_tip.id, "t1");
        assert!(db2.tip_collection("absent").is_none());
    }

    #[test]
    fn cold_scan_indexes_every_object_and_reports_completion() {
        // Regression guard for the cold-scan refactor: seq_index is now populated
        // DURING the parallel read pass (for live scan_status().indexed_count
        // progress — see cold_scan_background_arc), not in a second pass
        // afterward. This asserts the end state is unchanged: every written
        // object is indexed, tip()/tip_collection() are correct, and
        // scan_complete eventually reports true.
        let dir = tempdir().unwrap();
        let n = 25u64;
        {
            let db = Db::open(dir.path(), None).unwrap();
            for i in 0..n {
                db.put("things", &i.to_string(), serde_json::json!({"i": i}), vec![], None, None).unwrap();
            }
            db.flush_all();
        }
        // Force a COLD start regardless of the MANIFEST nedb-v2 itself would
        // have written: delete it so startup_rebuild() takes the cold path and
        // start_cold_scan() actually spawns the background scan this test needs
        // to exercise.
        std::fs::remove_file(dir.path().join("MANIFEST")).unwrap();

        let db = Db::open(dir.path(), None).unwrap();
        assert!(!db.scan_status().scan_complete, "should be cold immediately after open");
        let db = std::sync::Arc::new(db);
        Db::start_cold_scan(std::sync::Arc::clone(&db));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !db.scan_status().scan_complete {
            assert!(std::time::Instant::now() < deadline, "cold scan did not complete in time");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }

        let status = db.scan_status();
        // n rows + the collection registry record for "things".
        assert_eq!(status.indexed_count, n as usize + 1, "every written object must be indexed");
        assert!(status.scan_complete);

        let tip = db.tip().expect("tip resolves after cold scan");
        assert_eq!(tip.data.get("i").and_then(|v| v.as_u64()), Some(n - 1));
        let coll_tip = db.tip_collection("things").expect("tip_collection resolves after cold scan");
        assert_eq!(coll_tip.id, tip.id);
    }

    /// Concurrent writers must settle the tip at the HIGHEST SEQ, and that tip
    /// must survive a warm restart. Before the seq-guarded tip fix, update_head
    /// was "last call wins": a slower thread carrying an OLDER seq could
    /// overwrite tip_hash after a newer write, and MANIFEST then persisted the
    /// stale tip for the next warm boot (flaky by nature — this pins the
    /// contract deterministically for the fixed code).
    #[test]
    fn concurrent_puts_tip_resolves_to_highest_seq_after_warm_restart() {
        let dir = tempdir().unwrap();
        let total: u64 = 100;
        {
            let db = std::sync::Arc::new(Db::open(dir.path(), None).unwrap());
            let mut handles = vec![];
            for t in 0..4u64 {
                let db2 = std::sync::Arc::clone(&db);
                handles.push(std::thread::spawn(move || {
                    for i in 0..25u64 {
                        db2.put("c", &format!("{}-{}", t, i),
                                serde_json::json!({"t": t, "i": i}),
                                vec![], None, None).unwrap();
                    }
                }));
            }
            for h in handles { h.join().unwrap(); }
            // In-session: tip must be the highest assigned seq.
            let expected = db.seq.load(std::sync::atomic::Ordering::SeqCst) - 1;
            // `total` user writes plus one registry record for collection "c",
            // so the highest assigned seq is `total`, not `total - 1`.
            assert_eq!(expected, total, "exactly {} writes expected", total);
            assert_eq!(db.tip().expect("in-session tip").seq, expected);
            db.flush_all(); // persist MANIFEST incl. tip_hash
        }
        // Warm reopen: seq_index cold; tip() resolves via MANIFEST tip_hash.
        let db2 = Db::open(dir.path(), None).unwrap();
        let tip = db2.tip().expect("tip must survive warm restart after concurrent writes");
        assert_eq!(tip.seq, total, "warm-boot tip must be the highest-seq write");
        // Per-collection tip: same contract.
        let ct = db2.tip_collection("c").expect("coll tip survives");
        assert_eq!(ct.seq, total);
    }

    /// Regression: concurrent MANIFEST flushers must never fail.
    ///
    /// The flush writes a single fixed tmp file (MANIFEST.tmp) and
    /// renames it into place. Before the flush lock, two overlapping
    /// flushers — the background ticker plus any flush_all caller, the
    /// exact overlap at a busy app's boot — renamed the tmp out from
    /// under each other: the loser's rename returned ENOENT, its flush
    /// was dropped, and the boot log filled with "MANIFEST flush
    /// failed: No such file or directory" (Vision, 2026-11-12).
    /// Serialized, every try_ call must succeed and the final MANIFEST
    /// must hold the final seq.
    #[test]
    fn concurrent_manifest_flushers_never_fail() {
        use std::sync::Arc;
        let dir = tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), None).unwrap());
        let mut handles = Vec::new();
        for t in 0..4 {
            let db = Arc::clone(&db);
            handles.push(std::thread::spawn(move || {
                for i in 0..25 {
                    db.put("c", &format!("doc-{}-{}", t, i),
                           serde_json::json!({"v": i}),
                           vec![], None, None).unwrap();
                    db.try_flush_manifest()
                        .expect("concurrent MANIFEST flush must not fail");
                }
            }));
        }
        for h in handles { h.join().unwrap(); }
        db.try_flush_manifest().unwrap();
        let raw = std::fs::read_to_string(dir.path().join("MANIFEST")).unwrap();
        let m: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(m["seq"].as_u64().unwrap(),
                   db.seq.load(Ordering::SeqCst));
    }

    /// Pre-2.5.43 MANIFESTs (no tip_hash) must warm-boot, NOT force a cold
    /// scan. The old "cold scan once to upgrade" policy was hours of random
    /// reads on multi-million-object seek-bound stores (itcd -dagv3), re-paid
    /// on every boot if the process exited before the scan finished. seq+head
    /// in the old MANIFEST are valid; tip()/tip_collection() return None until
    /// the first write+flush organically rewrites MANIFEST with a tip.
    #[test]
    fn pre_durable_tip_manifest_warm_boots_and_heals_lazily() {
        let dir = tempdir().unwrap();
        {
            let db = Db::open(dir.path(), None).unwrap();
            for i in 0..5u64 {
                db.put("things", &i.to_string(), serde_json::json!({"i": i}), vec![], None, None).unwrap();
            }
            db.flush_all();
        }
        // Rewrite MANIFEST in the pre-2.5.43 shape: seq + head only.
        let manifest_path = dir.path().join("MANIFEST");
        let m: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&manifest_path).unwrap()).unwrap();
        let old_format = serde_json::json!({ "seq": m["seq"], "head": m["head"] });
        std::fs::write(&manifest_path, serde_json::to_string(&old_format).unwrap()).unwrap();

        // Reopen: must be WARM (startup_ready immediately — no cold scan gate).
        let db2 = Db::open(dir.path(), None).unwrap();
        assert!(db2.startup_ready.load(std::sync::atomic::Ordering::SeqCst),
                "pre-2.5.43 MANIFEST must warm-boot, not fall to a cold scan");
        // tip() unresolvable this boot — documented None, not a panic or scan.
        assert!(db2.tip().is_none(), "tip() is None until the manifest heals");
        // seq continuity: a new write gets a FRESH seq (no reuse).
        let n = db2.put("things", "next", serde_json::json!({"fresh": true}), vec![], None, None).unwrap();
        assert_eq!(n.seq, m["seq"].as_u64().unwrap(), "next write takes the persisted next-to-assign seq");
        db2.flush_all(); // organic upgrade: MANIFEST now carries tip_hash
        drop(db2);

        // Healed: next boot is warm AND tip() resolves.
        let db3 = Db::open(dir.path(), None).unwrap();
        assert!(db3.startup_ready.load(std::sync::atomic::Ordering::SeqCst));
        let tip = db3.tip().expect("tip() must resolve after the organic upgrade");
        assert_eq!(tip.id, "next");
    }

    /// Regression for the cold-scan MANIFEST seq off-by-one. The scan's old
    /// hand-rolled MANIFEST stored `seq: max_seq` (the last USED seq), but the
    /// warm boot loads `m.seq` as the NEXT-TO-ASSIGN counter — so a restart
    /// right after a quiet cold scan handed the next write the tip's seq:
    /// a DUPLICATE seq in the log (seq_index overwrite, wrong since() page).
    /// The scan now writes MANIFEST via flush_manifest(), which reads the live
    /// counter (max_seq + 1).
    #[test]
    fn manifest_after_cold_scan_does_not_reuse_tip_seq() {
        let dir = tempdir().unwrap();
        let old_tip_seq;
        {
            let db = Db::open(dir.path(), None).unwrap();
            for i in 0..5u64 {
                db.put("things", &i.to_string(), serde_json::json!({"i": i}), vec![], None, None).unwrap();
            }
            db.flush_all();
            old_tip_seq = db.tip().unwrap().seq;
        }
        // Force a cold start: remove MANIFEST so the background scan runs and
        // writes a fresh MANIFEST itself.
        std::fs::remove_file(dir.path().join("MANIFEST")).unwrap();
        {
            let db = std::sync::Arc::new(Db::open(dir.path(), None).unwrap());
            Db::start_cold_scan(std::sync::Arc::clone(&db));
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !db.scan_status().scan_complete {
                assert!(std::time::Instant::now() < deadline, "cold scan did not complete");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            // No further writes — the scan's own MANIFEST is what the next boot sees.
        }
        // Warm reopen from the scan-written MANIFEST: the next write must get a
        // FRESH seq, never the tip's.
        let db3 = Db::open(dir.path(), None).unwrap();
        let tip_before = db3.tip().expect("tip survives scan-written MANIFEST");
        assert_eq!(tip_before.seq, old_tip_seq, "tip identity preserved across the scan");
        let new_node = db3.put("things", "next", serde_json::json!({"fresh": true}),
                               vec![], None, None).unwrap();
        assert!(new_node.seq > old_tip_seq,
                "new write reused seq {} (tip was {}) — duplicate seq in the log",
                new_node.seq, old_tip_seq);
    }

    /// Regression: the flush ticker must NOT pin the database.
    ///
    /// Before this was fixed, `start_manifest_ticker` held a strong `Arc<Db>`
    /// in an unconditional `loop`, so the thread never exited, the `Db` was
    /// never dropped, and the exclusive data-dir `LOCK` from `Db::open` was
    /// never released. Reopening the same path in the SAME PROCESS then failed
    /// with "locked by another process (pid N)" — where N was the caller's own
    /// pid. Live in every release from 2.8.5 through 3.1.0, and invisible
    /// because no CI ran the suite (tests/test_native.py) that hit it.
    ///
    /// Put the strong `Arc` back in the ticker and this test fails.
    #[test]
    fn ticker_does_not_pin_the_db_across_a_reopen() {
        let dir = tempdir().unwrap();
        {
            let db = std::sync::Arc::new(Db::open(dir.path(), None).unwrap());
            Db::start_manifest_ticker(std::sync::Arc::clone(&db), 25);
            db.put("t", "a", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
            // Let the ticker run at least a couple of times while the db lives.
            std::thread::sleep(std::time::Duration::from_millis(90));
        } // last owner dropped here -> Drop flushes -> LOCK released

        // The ticker upgrades its Weak for the duration of a tick, so at any
        // given instant it may legitimately hold a transient strong reference.
        // Release is therefore "eventual, within about one interval", not
        // instantaneous -- poll for it.
        //
        // The first version of this test sampled Arc::strong_count once and
        // asserted it was 1. That passed on an idle machine and failed the
        // first time it met a loaded CI runner, because the sample landed
        // mid-tick. A leak still fails this test deterministically: if the
        // ticker holds a strong Arc forever the LOCK is never released and
        // the deadline expires.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let db2 = loop {
            match Db::open(dir.path(), None) {
                Ok(db) => break db,
                Err(e) => {
                    assert!(std::time::Instant::now() < deadline,
                            "reopen never succeeded -- the ticker is pinning the Db: {e}");
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
            }
        };
        assert!(db2.get("t", "a").is_some(), "the write survived close/reopen");
    }

    /// The ticker thread must actually terminate, not merely stop pinning.
    #[test]
    fn ticker_thread_exits_when_the_last_owner_drops() {
        let dir = tempdir().unwrap();
        let weak = {
            let db = std::sync::Arc::new(Db::open(dir.path(), None).unwrap());
            Db::start_manifest_ticker(std::sync::Arc::clone(&db), 25);
            db.put("t", "a", serde_json::json!({"v": 1}), vec![], None, None).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(60));
            std::sync::Arc::downgrade(&db)
        };
        // Same reasoning as above: a tick in flight holds a real strong
        // reference for a few microseconds, so this is an eventual property.
        // A genuine leak never releases and blows the deadline.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while weak.upgrade().is_some() {
            assert!(std::time::Instant::now() < deadline,
                    "the Db outlived its last owner — the ticker is leaking it");
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }
}

/// Collection identity: does the database know which collections exist,
/// independently of how and when it happened to store them?
///
/// The three tests that used to fail are the first three here. They failed
/// like this, on the running engine:
///
/// ```text
/// disk, flush between   : ["orders"]
/// disk, one tick        : []
/// memory                : []
/// ```
#[cfg(test)]
mod collection_identity {
    use super::*;
    use tempfile::tempdir;

    fn j(v: u64) -> serde_json::Value { serde_json::json!({"v": v}) }

    /// Create a collection, then empty it — flushing BETWEEN the two.
    fn disk_emptied_with_flush_between() -> Vec<String> {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.flush_all();
        db.delete("orders", "1").unwrap();
        db.flush_all();
        db.collections()
    }

    /// The same logical history, with no flush in between. Before the registry
    /// this returned `[]`, because the WAL buffer is keyed by `(coll, id)` and
    /// the tombstone overwrote the PUT before any directory was created.
    fn disk_emptied_within_one_tick() -> Vec<String> {
        let dir = tempdir().unwrap();
        let db = Db::open(dir.path(), None).unwrap();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.delete("orders", "1").unwrap();
        db.flush_all();
        db.collections()
    }

    fn memory_emptied() -> Vec<String> {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.delete("orders", "1").unwrap();
        db.collections()
    }

    /// A background timer is not a fact about the data.
    #[test]
    fn the_same_history_yields_the_same_namespace_regardless_of_flush_timing() {
        assert_eq!(
            disk_emptied_with_flush_between(),
            disk_emptied_within_one_tick(),
            "a 1-second flush ticker decided the namespace"
        );
    }

    /// A root computed on a disk replica and on a memory replica of the same
    /// database has to be the same root.
    #[test]
    fn the_namespace_does_not_depend_on_the_storage_backend() {
        assert_eq!(
            disk_emptied_with_flush_between(),
            memory_emptied(),
            "disk and memory disagree about which collections exist"
        );
    }

    /// The property the Oracle named: an empty-but-durable collection must not
    /// be indistinguishable from one that never existed.
    #[test]
    fn an_emptied_collection_is_not_the_same_as_one_that_never_existed() {
        assert_eq!(memory_emptied(), vec!["orders".to_string()]);

        let never = Db::in_memory();
        assert!(never.collections().is_empty());
    }

    #[test]
    fn a_dropped_collection_is_gone_but_a_merely_empty_one_is_not() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.delete("orders", "1").unwrap();
        assert_eq!(db.collections(), vec!["orders".to_string()], "emptying is not dropping");

        assert!(db.drop_collection("orders").unwrap());
        assert!(db.collections().is_empty());

        // Dropping twice is not an error, it is just not a second event.
        assert!(!db.drop_collection("orders").unwrap());
    }

    #[test]
    fn writing_to_a_dropped_collection_revives_it() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.drop_collection("orders").unwrap();
        assert!(db.collections().is_empty());

        db.put("orders", "2", j(2), vec![], None, None).unwrap();
        assert_eq!(db.collections(), vec!["orders".to_string()]);
    }

    /// The namespace is versioned, because the registry is ordinary documents.
    #[test]
    fn the_namespace_can_be_read_as_of_a_sequence() {
        let db = Db::in_memory();
        let a = db.put("alpha", "1", j(1), vec![], None, None).unwrap();
        let b = db.put("beta", "1", j(1), vec![], None, None).unwrap();

        assert_eq!(db.collections_as_of(a.seq), vec!["alpha".to_string()]);
        assert_eq!(
            db.collections_as_of(b.seq),
            vec!["alpha".to_string(), "beta".to_string()]
        );
    }

    #[test]
    fn a_drop_is_visible_as_a_drop_in_history_not_as_an_absence() {
        let db = Db::in_memory();
        let a = db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.drop_collection("orders").unwrap();

        assert!(db.collections().is_empty(), "not live now");
        assert_eq!(
            db.collections_as_of(a.seq), vec!["orders".to_string()],
            "but it existed then, and history says so"
        );
    }

    #[test]
    fn the_registry_does_not_list_itself() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        assert_eq!(db.collections(), vec!["orders".to_string()]);
        assert!(
            !db.collections().iter().any(|c| crate::namespace::is_reserved(c)),
            "an engine-owned collection is not part of the user's namespace"
        );
    }

    #[test]
    fn a_client_cannot_write_to_the_registry() {
        let db = Db::in_memory();
        assert!(db.put(crate::namespace::COLLECTIONS, "forged", j(1), vec![], None, None).is_err());
        assert!(db.put("_nedb.anything", "x", j(1), vec![], None, None).is_err());
        assert!(db.delete(crate::namespace::COLLECTIONS, "orders").is_err());
        assert!(db.drop_collection(crate::namespace::COLLECTIONS).is_err());
    }

    #[test]
    fn a_collection_name_cannot_escape_the_data_directory() {
        let db = Db::in_memory();
        for escape in ["../etc", "a/b", "..", ""] {
            assert!(
                db.put(escape, "x", j(1), vec![], None, None).is_err(),
                "{:?} must not be usable as a collection name", escape
            );
        }
    }

    #[test]
    fn registration_survives_a_reopen_without_re_registering() {
        let dir = tempdir().unwrap();
        let seq_after_first_open;
        {
            let db = Db::open(dir.path(), None).unwrap();
            db.put("orders", "1", j(1), vec![], None, None).unwrap();
            db.put("orders", "2", j(2), vec![], None, None).unwrap();
            db.flush_all();
            seq_after_first_open = db.seq.load(Ordering::SeqCst);
        }
        let db = Db::open(dir.path(), None).unwrap();
        assert_eq!(db.collections(), vec!["orders".to_string()]);
        db.put("orders", "3", j(3), vec![], None, None).unwrap();
        assert_eq!(
            db.seq.load(Ordering::SeqCst), seq_after_first_open + 1,
            "reopening and writing again must not append a second registry record"
        );
    }

    #[test]
    fn a_batch_registers_every_collection_it_touches_exactly_once() {
        let db = Db::in_memory();
        db.put_batch(vec![
            ("a".into(), "1".into(), j(1), vec![], None, None),
            ("b".into(), "1".into(), j(1), vec![], None, None),
            ("a".into(), "2".into(), j(2), vec![], None, None),
        ]).unwrap();
        assert_eq!(db.collections(), vec!["a".to_string(), "b".to_string()]);
        assert_eq!(
            db.id_index.list_ids(crate::namespace::COLLECTIONS).len(), 2,
            "three writes across two collections is two registry records"
        );
    }

    #[test]
    fn a_batch_naming_a_reserved_collection_writes_nothing_at_all() {
        let db = Db::in_memory();
        let before = db.seq.load(Ordering::SeqCst);
        let r = db.put_batch(vec![
            ("ok".into(), "1".into(), j(1), vec![], None, None),
            (crate::namespace::COLLECTIONS.into(), "forged".into(), j(1), vec![], None, None),
        ]);
        assert!(r.is_err(), "a batch with a refused collection must be refused");
        assert_eq!(
            db.seq.load(Ordering::SeqCst), before,
            "and must not have written the acceptable half of itself first"
        );
        assert!(db.collections().is_empty());
    }
}

/// State roots against a live engine: does the root actually track state, and
/// does verification tell the truth about what it could and could not check?
#[cfg(test)]
mod state_roots {
    use super::*;
    use crate::root::{RecordStatus, Recomputation, UnavailableReason};
    use tempfile::tempdir;

    fn j(v: u64) -> serde_json::Value { serde_json::json!({"v": v}) }

    #[test]
    fn an_empty_database_has_a_stable_nonzero_root() {
        let a = Db::in_memory().state_root().unwrap();
        let b = Db::in_memory().state_root().unwrap();
        assert_eq!(a, b);
        assert_ne!(a.state_root, "0".repeat(64));
        assert_eq!(a.collection_count, 0);
        assert_eq!(a.record_count, 0);
    }

    /// The invariance the whole format exists for.
    #[test]
    fn disk_and_memory_agree_on_the_root_of_the_same_history() {
        let dir = tempdir().unwrap();
        let disk = Db::open(dir.path(), None).unwrap();
        let mem = Db::in_memory();
        for db in [&disk, &mem] {
            db.put("orders", "1", j(1), vec![], None, None).unwrap();
            db.put("orders", "2", j(2), vec![], None, None).unwrap();
            db.put("users", "u", j(9), vec![], None, None).unwrap();
        }
        assert_eq!(disk.state_root().unwrap(), mem.state_root().unwrap());
    }

    /// Encryption changes object hashes; it must not change the root.
    #[test]
    fn an_encrypted_replica_has_the_same_root_as_a_plaintext_one() {
        let plain_dir = tempdir().unwrap();
        let enc_dir = tempdir().unwrap();
        let plain = Db::open(plain_dir.path(), None).unwrap();
        let enc = Db::open(enc_dir.path(), Some(crate::store::Dek([7u8; 32]))).unwrap();
        for db in [&plain, &enc] {
            db.put("orders", "1", serde_json::json!({"total": 100}), vec![], None, None).unwrap();
        }
        assert_ne!(
            plain.get("orders", "1").unwrap().hash,
            enc.get("orders", "1").unwrap().hash,
            "precondition: encryption really does change the object hash"
        );
        assert_eq!(
            plain.state_root().unwrap(), enc.state_root().unwrap(),
            "but the root commits to logical content, so it must not move"
        );
    }

    #[test]
    fn the_root_moves_when_the_state_moves_and_not_otherwise() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let a = db.state_root().unwrap().state_root;

        // A no-op rewrite of the same value: new node, new seq, same state.
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        assert_eq!(db.state_root().unwrap().state_root, a,
            "the root commits to state, not to how many times you wrote it");

        db.put("orders", "1", j(2), vec![], None, None).unwrap();
        assert_ne!(db.state_root().unwrap().state_root, a);
    }

    #[test]
    fn a_delete_removes_a_record_but_keeps_the_collection() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        db.delete("orders", "1").unwrap();
        let r = db.state_root().unwrap();
        assert_eq!(r.record_count, 0, "a tombstoned document is not live state");
        assert_eq!(r.collection_count, 1, "but its collection still exists");

        let never = Db::in_memory();
        assert_ne!(r.state_root, never.state_root().unwrap().state_root);
    }

    #[test]
    fn a_historical_root_matches_what_the_tip_root_was_at_that_time() {
        let db = Db::in_memory();
        let a = db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let then = db.state_root().unwrap();
        db.put("orders", "2", j(2), vec![], None, None).unwrap();
        assert_ne!(db.state_root().unwrap().state_root, then.state_root);
        assert_eq!(
            db.state_root_as_of(a.seq).unwrap().state_root, then.state_root,
            "AS OF the first write is the state after the first write"
        );
    }

    #[test]
    fn a_persisted_root_verifies_against_a_fresh_recomputation() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let rec = db.create_root().unwrap();

        let v = db.verify_root(rec.at_seq);
        assert_eq!(v.record, RecordStatus::Valid);
        assert_eq!(v.recomputation, Recomputation::Matches);
        assert!(v.is_verified());
        assert!(!v.is_mismatch());
        assert_eq!(v.exit_code(), 0);
    }

    /// Taking a root must not change the state it describes.
    #[test]
    fn taking_a_root_does_not_change_the_root() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let before = db.state_root().unwrap().state_root.clone();
        db.create_root().unwrap();
        db.create_root().unwrap();
        assert_eq!(db.state_root().unwrap().state_root, before,
            "root records are reserved, so they are not part of the state");
    }

    #[test]
    fn later_writes_do_not_retroactively_change_an_old_root() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let rec = db.create_root().unwrap();
        db.put("orders", "2", j(2), vec![], None, None).unwrap();
        db.put("orders", "1", j(99), vec![], None, None).unwrap();

        let v = db.verify_root(rec.at_seq);
        assert!(v.is_verified(), "a root is a statement about a sequence, not about now");
    }

    #[test]
    fn a_missing_root_is_reported_as_missing_not_as_a_failure() {
        let db = Db::in_memory();
        let v = db.verify_root(42);
        assert_eq!(v.record, RecordStatus::Missing);
        assert_eq!(v.recomputation, Recomputation::NotAttempted);
        assert!(!v.is_verified());
        assert!(!v.is_mismatch(), "absent is not wrong");
        assert_eq!(v.exit_code(), 4);
    }

    /// Compaction must not raise the floor when it pruned nothing.
    ///
    /// `ObjectStore::compact` is a NO-OP returning zeroed stats on the
    /// loose-object and in-memory substrates. An unconditional floor bump
    /// after it declared every earlier sequence pruned on a database where
    /// nothing had been — turning every historical root permanently
    /// unverifiable for a reason that was not true. A false alarm defeats the
    /// whole point of having an "unavailable" state.
    #[test]
    fn a_compaction_that_prunes_nothing_does_not_raise_the_floor() {
        let dir = tempdir().unwrap();
        // Loose substrate, pinned explicitly through the constructor seam:
        // this test's precondition is the v2 no-op compaction, and the env
        // default is now the v3 substrate (the env var itself is
        // process-global, so threaded tests must not set it).
        let db = Db::open_with_hydration_substrate(dir.path(), None, false, Some(false)).unwrap();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let rec = db.create_root().unwrap();
        db.put("orders", "1", j(2), vec![], None, None).unwrap();
        db.flush_all();

        let stats = db.compact().expect("compact");
        assert_eq!(stats.dropped_objects, 0, "precondition: v2 compaction prunes nothing");
        assert_eq!(db.history_floor(), 0, "so no history was lost, and the floor must not move");
        assert!(
            db.verify_root(rec.at_seq).is_verified(),
            "the root must still verify — nothing was discarded"
        );
    }

    /// The distinction the Oracle asked for.
    ///
    /// Driven through `set_history_floor` rather than a real prune because the
    /// only substrate that prunes is selected by the process-global
    /// `NEDB_DAG_V3` environment variable, and tests run threaded in one
    /// process — setting it here changed the substrate under every other test
    /// that opened a database at the same moment. The end-to-end prune is
    /// covered in `tests/v3_integration.rs`, which is its own process.
    #[test]
    fn a_pruned_history_reports_unavailable_rather_than_pass_or_fail() {
        let db = Db::in_memory();
        db.put("orders", "1", j(1), vec![], None, None).unwrap();
        let rec = db.create_root().unwrap();
        db.put("orders", "1", j(2), vec![], None, None).unwrap();

        assert!(db.verify_root(rec.at_seq).is_verified(), "verifiable before the prune");

        let tip = db.seq.load(Ordering::SeqCst).saturating_sub(1);
        db.set_history_floor(tip).unwrap();

        let v = db.verify_root(rec.at_seq);
        assert_eq!(v.record, RecordStatus::Valid, "the record itself is still fine");
        assert_eq!(
            v.recomputation,
            Recomputation::Unavailable(UnavailableReason::HistoryPruned),
            "and the engine says plainly that it could not check it"
        );
        assert!(!v.is_verified(), "unavailable is not verified");
        assert!(!v.is_mismatch(), "and it is not a mismatch either");
        assert_eq!(v.exit_code(), 3, "its own exit code, distinct from pass and fail");
    }

    #[test]
    fn roots_are_listed_in_sequence_order() {
        let db = Db::in_memory();
        for i in 0..12u64 {
            db.put("c", &i.to_string(), j(i), vec![], None, None).unwrap();
            db.create_root().unwrap();
        }
        let seqs: Vec<u64> = db.list_roots().iter().map(|r| r.at_seq).collect();
        let mut sorted = seqs.clone();
        sorted.sort();
        assert_eq!(seqs, sorted, "zero-padded ids must order numerically");
        assert_eq!(seqs.len(), 12);
    }

    #[test]
    fn a_root_survives_a_reopen(){
        let dir = tempdir().unwrap();
        let at;
        let expected;
        {
            let db = Db::open(dir.path(), None).unwrap();
            db.put("orders", "1", j(1), vec![], None, None).unwrap();
            let r = db.create_root().unwrap();
            at = r.at_seq;
            expected = r.root.state_root.clone();
            db.flush_all();
        }
        let db = Db::open(dir.path(), None).unwrap();
        let got = db.get_root(at).expect("root record survives a reopen");
        assert_eq!(got.root.state_root, expected);
        assert!(db.verify_root(at).is_verified());
    }
}
