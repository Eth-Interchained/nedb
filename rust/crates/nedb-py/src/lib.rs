// SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
// SPDX-License-Identifier: BUSL-1.1
// NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

//! PyO3 bindings: expose the v2 DAG Db to Python as the accelerated `nedb._native`.
//! Built into a wheel with maturin. The pure-Python package is the always-works fallback.
//!
//! API surface is identical to the v1 bindings so existing Python code works unchanged.
//! Under the hood, all operations go through nedb_engine::Db (content-addressed DAG).
//!
//! ── UPCYCLE S2: two paths, same dir ─────────────────────────────────────
//!
//! The engine itself is two-lane: reads resolve through lock-free indexes
//! and the content-addressed object store while writes commit through the
//! sequence-ordered write path — a read never queues behind an in-flight
//! batch inside `Db`. But this binding used to re-serialize those lanes:
//! every method ran under the CPython GIL for its full duration, so in a
//! multi-threaded host one long write call froze every other thread —
//! readers could not even enter the engine until the write returned.
//!
//! So every method that touches the engine now releases the GIL
//! (`py.allow_threads`) around the engine call and re-acquires it only to
//! convert the owned, `Send` result back to Python objects. That is the
//! whole split at this layer: the write lane is the thread executing the
//! write, the read lane is any other thread, both over the same store.
//! Nothing about the engine changes — writes still serialize among
//! themselves where the chain requires it, sequence/commit order is
//! untouched, and AS-OF reads keep pinning their sequence.
//!
//! The cheap metadata calls (`head`, `seq`, `encrypted`,
//! `nesql_dialect`, `request_hydration_checkpoint`) keep the GIL: they
//! touch no engine traversal, and detaching would cost more than the call.

// pyo3::prelude::* must come first so proc-macro attributes are in scope.
use pyo3::prelude::*;
use pyo3::exceptions::PyRuntimeError;
use pyo3::types::PyCFunction;
use std::sync::{Arc, Weak};
use nedb_engine::{Db, Dek, nql};
use serde_json::Value;

/// Resolve the 32-byte TMK for embedded at-rest encryption.
///
/// Daemon-parity semantics (see `nedbd-v2` main.rs): the key is a 64-char hex
/// string. Priority: explicit `tmk` argument, then the `NEDB_TMK` environment
/// variable. Fails CLOSED — a key that was provided but is malformed is an
/// error, never a silent fall-through to a plaintext open.
fn resolve_embedded_tmk(explicit: Option<&str>) -> PyResult<Option<[u8; 32]>> {
    let raw = match explicit {
        Some(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(_) => None,
        None => match std::env::var("NEDB_TMK") {
            Ok(v) if !v.trim().is_empty() => Some(v.trim().to_string()),
            _ => None,
        },
    };
    let Some(hexstr) = raw else { return Ok(None) };
    let bytes = hex::decode(&hexstr)
        .map_err(|e| PyRuntimeError::new_err(format!("NEDB_TMK is not valid hex: {e}")))?;
    let key: [u8; 32] = bytes.try_into().map_err(|_| {
        PyRuntimeError::new_err("NEDB_TMK must be exactly 32 bytes (64 hex chars)")
    })?;
    Ok(Some(key))
}

/// DEK salt = the database directory's final path component — exactly the salt
/// `nedbd-v2` uses (`Dek::from_tmk(&tmk, name.as_bytes())` where the db dir is
/// `data_dir.join(name)`). Same directory name + same TMK ⇒ same DEK, whether
/// the store is opened embedded or served by the daemon.
fn dek_salt_from_path(path: &str) -> PyResult<String> {
    std::path::Path::new(path)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .ok_or_else(|| {
            PyRuntimeError::new_err(
                "cannot derive database name from path (need a directory whose final \
                 component is the database name, e.g. /data/nedb/aias)",
            )
        })
}

/// Register a Python `atexit` hook that flushes this durable database on
/// interpreter shutdown — durable-mode auto-flush-on-exit for the native module.
///
/// Cooperative with CPython: `atexit` runs on normal exit AND on Ctrl+C (SIGINT →
/// `KeyboardInterrupt` → interpreter exit), so no C-level `sigaction` is needed —
/// which is exactly what we want, since seizing SIGINT would break
/// `KeyboardInterrupt`. Holds only a `Weak<Db>`, so it never keeps the database
/// alive. Best-effort: the caller ignores registration errors so a hook hiccup
/// never fails `open()` (a clean shutdown still flushes via `Drop`).
fn register_atexit_flush(py: Python<'_>, weak: Weak<Db>) -> PyResult<()> {
    let flush = PyCFunction::new_closure_bound(py, None, None, move |_args, _kwargs| {
        if let Some(db) = weak.upgrade() {
            db.flush_all();
        }
    })?;
    py.import_bound("atexit")?.call_method1("register", (flush,))?;
    Ok(())
}

fn node_to_json_str(node: &nedb_engine::store::Node) -> String {
    let mut obj = if let Value::Object(m) = &node.data { m.clone() } else { Default::default() };
    obj.insert("_id".into(),   Value::String(node.id.clone()));
    obj.insert("_hash".into(), Value::String(node.hash.clone()));
    obj.insert("_seq".into(),  serde_json::json!(node.seq));
    obj.insert("_coll".into(), Value::String(node.coll.clone()));
    Value::Object(obj).to_string()
}

#[pyclass]
struct NedbCore {
    inner: Arc<Db>,
    encrypted: bool,
}

#[allow(unused_variables)]
#[pymethods]
impl NedbCore {
    /// Create an in-memory v2 DAG database — zero disk I/O.
    #[new]
    fn new() -> Self {
        Self { inner: Arc::new(Db::in_memory()), encrypted: false }
    }

    /// Open a durable v2 DAG database at `path`.
    ///
    /// Encryption (AES-256-GCM at the object-store layer — NQL untouched):
    /// pass `tmk="<64-char hex>"` or set the `NEDB_TMK` environment variable
    /// (explicit argument wins). The DEK is derived exactly as `nedbd-v2`
    /// derives it — `SHA-256(TMK ‖ <final path component>)` — so a directory
    /// opened embedded and the same directory served by the daemon under the
    /// same database name decrypt identically. Composes with `NEDB_DAG_V3`
    /// (segments store already-encrypted object bytes). A malformed key fails
    /// the open — never a silent plaintext fall-through.
    ///
    /// Durable-mode auto-flush-on-exit is armed here by registering a Python
    /// `atexit` hook (see `register_atexit_flush`) — the CPython-cooperative path,
    /// NOT a C-level signal handler, which would seize `SIGINT` and break
    /// `KeyboardInterrupt`. The in-memory constructor never arms it.
    #[staticmethod]
    #[pyo3(signature = (path, tmk=None))]
    fn open(py: Python<'_>, path: &str, tmk: Option<&str>) -> PyResult<Self> {
        let dek = match resolve_embedded_tmk(tmk)? {
            Some(key) => Some(Dek::from_tmk(&key, dek_salt_from_path(path)?.as_bytes())),
            None => None,
        };
        let encrypted = dek.is_some();
        // Opening can scan/repair for seconds on a cold store; that wait is
        // engine time, so it runs detached like every other engine call.
        let path_buf = std::path::PathBuf::from(path);
        let inner = py
            .allow_threads(move || {
                Db::open_managed(&path_buf, dek).map_err(|e| e.to_string())
            })
            .map_err(PyRuntimeError::new_err)?;
        // Durability parity with nedbd (2.8.5): periodic WAL + MANIFEST flush, not only at exit.
        if let Some(ms) = Db::embedded_flush_interval_ms() {
            Db::start_manifest_ticker(Arc::clone(&inner), ms);
        }
        // Best-effort: a hook-registration hiccup must not fail open().
        let _ = register_atexit_flush(py, Arc::downgrade(&inner));
        Ok(Self { inner, encrypted })
    }

    /// True when this database was opened with a TMK — i.e. every object is
    /// AES-256-GCM encrypted at rest. Boot checks in embedders (aias) assert
    /// this instead of trusting env plumbing.
    fn encrypted(&self) -> bool {
        self.encrypted
    }

    /// Queue an end-of-day checkpoint on the hydration worker.
    /// True means the request was accepted, including a coalesced request.
    fn request_hydration_checkpoint(&self) -> bool {
        self.inner.request_hydration_checkpoint()
    }

    // ── Indexes ────────────────────────────────────────────────────────────────

    fn create_index(&self, py: Python<'_>, coll: &str, field: &str, kind: &str) {
        let inner = Arc::clone(&self.inner);
        let coll = coll.to_string();
        let field = field.to_string();
        py.allow_threads(move || inner.create_sorted_index(&coll, &field));
    }

    // ── Writes ─────────────────────────────────────────────────────────────────

    #[pyo3(signature = (coll, id, doc_json, client=None, nonce=None, idem=None))]
    fn put(
        &self,
        py: Python<'_>,
        coll: &str, id: &str, doc_json: &str,
        client: Option<&str>, nonce: Option<u64>, idem: Option<String>,
    ) -> PyResult<String> {
        let inner = Arc::clone(&self.inner);
        let coll = coll.to_string();
        let id = id.to_string();
        let doc_json = doc_json.to_string();
        // Parse + engine write both run detached: for a large document the
        // parse alone is real time, and it is part of the write lane's work.
        py.allow_threads(move || -> Result<String, String> {
            let doc: Value = serde_json::from_str(&doc_json).map_err(|e| e.to_string())?;
            let caused_by: Vec<String> = doc.get("caused_by")
                .and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
                .unwrap_or_default();
            let valid_from = doc.get("valid_from").and_then(|v| v.as_str()).map(str::to_string);
            let valid_to   = doc.get("valid_to").and_then(|v| v.as_str()).map(str::to_string);
            inner.put(&coll, &id, doc, caused_by, valid_from, valid_to)
                .map(|node| node_to_json_str(&node))
                .map_err(|e| e.to_string())
        })
        .map_err(PyRuntimeError::new_err)
    }

    #[pyo3(signature = (coll, id, client=None, nonce=None, idem=None))]
    fn delete(
        &self,
        py: Python<'_>,
        coll: &str, id: &str,
        client: Option<&str>, nonce: Option<u64>, idem: Option<String>,
    ) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let coll = coll.to_string();
        let id = id.to_string();
        py.allow_threads(move || inner.delete(&coll, &id).map(|_| ()).map_err(|e| e.to_string()))
            .map_err(PyRuntimeError::new_err)
    }

    #[pyo3(signature = (frm, rel, to, client=None, nonce=None))]
    fn link(
        &self,
        py: Python<'_>,
        frm: &str, rel: &str, to: &str,
        client: Option<&str>, nonce: Option<u64>,
    ) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let link_id = format!("{}|{}|{}", frm, rel, to);
        let doc = serde_json::json!({"_from": frm, "_rel": rel, "_to": to});
        py.allow_threads(move || {
            inner.put("__links__", &link_id, doc, vec![], None, None)
                .map(|_| ())
                .map_err(|e| e.to_string())
        })
        .map_err(PyRuntimeError::new_err)
    }

    #[pyo3(signature = (frm, rel, to, client=None, nonce=None))]
    fn unlink(
        &self,
        py: Python<'_>,
        frm: &str, rel: &str, to: &str,
        client: Option<&str>, nonce: Option<u64>,
    ) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let link_id = format!("{}|{}|{}", frm, rel, to);
        py.allow_threads(move || {
            inner.delete("__links__", &link_id).map(|_| ()).map_err(|e| e.to_string())
        })
        .map_err(PyRuntimeError::new_err)
    }

    // ── Reads ──────────────────────────────────────────────────────────────────

    #[pyo3(signature = (coll, id, as_of=None))]
    fn get(&self, py: Python<'_>, coll: &str, id: &str, as_of: Option<u64>) -> Option<String> {
        let inner = Arc::clone(&self.inner);
        let coll = coll.to_string();
        let id = id.to_string();
        py.allow_threads(move || {
            let node = if let Some(seq) = as_of {
                inner.get_as_of(&coll, &id, seq)
            } else {
                inner.get(&coll, &id)
            };
            node.as_ref().map(node_to_json_str)
        })
    }

    /// Run **neSQL** — PostgreSQL SQL, or NQL. The parameter is still named
    /// `nql` because every existing caller passes it positionally or by that
    /// keyword; what CHANGED is what it accepts.
    ///
    /// This method used to be NQL-only, and an earlier version of this comment
    /// defended that on the grounds that widening an existing method is risky.
    /// That was wrong twice over.
    ///
    /// It was wrong on the facts: routing is STRUCTURAL and TOTAL. NQL's form
    /// begins `FROM` and PostgreSQL has no statement form that begins with
    /// `FROM`, so the leading keyword partitions the two vocabularies rather
    /// than hinting at them. There is no ambiguity to introduce — valid NQL
    /// behaves identically, and SQL goes from an error to an answer.
    ///
    /// And it was wrong on the direction: SQL is the FRONT DOOR. `POST /query`
    /// keeps its `nql` field and accepts both for exactly this reason. A
    /// binding that answered `SELECT who FROM orders` with "expected keyword
    /// FROM" would be reproducing, one layer down, the precise experience —
    /// "NEDB does not understand SQL" — that neSQL exists to end.
    #[pyo3(signature = (nql))]
    fn query(&self, py: Python<'_>, nql: &str) -> PyResult<Vec<String>> {
        self.nesql(py, nql)
    }

    /// `query()` under the language's own name, for callers who prefer to be
    /// explicit. One implementation; `query` delegates here.
    ///
    /// Routing comes from `nedb_engine::nesql::route`, the SAME function the
    /// `nesql` CLI and `POST /query` use. Three front doors, one decision about
    /// what a statement means — two would eventually disagree, and a
    /// disagreement about MEANING shows up as nothing rather than as an error.
    #[pyo3(signature = (statement))]
    fn nesql(&self, py: Python<'_>, statement: &str) -> PyResult<Vec<String>> {
        use nedb_engine::nesql::{route, Dialect};
        let inner = Arc::clone(&self.inner);
        let statement = statement.to_string();
        // The whole execution — NQL evaluation or the pgwire SQL path — is
        // engine time and runs detached. This is the embedded form of the
        // pgwire execute path, and it is where a long INSERT batch used to
        // freeze every reader in the host process.
        py.allow_threads(move || -> Result<Vec<String>, String> {
            match route(&statement)? {
                Dialect::Nql => nql::query(&inner, &statement)
                    .map(|(rows, _)| rows.into_iter().map(|v| v.to_string()).collect())
                    .map_err(|e| e.to_string()),
                Dialect::Sql => {
                    nedb_engine::pgwire::execute_sql(&inner, &statement, false)
                        .map(|d| d.rows.into_iter().map(|v| v.to_string()).collect())
                }
            }
        })
        .map_err(PyRuntimeError::new_err)
    }

    /// Which half of neSQL a statement is written in: `"nql"` or `"sql"`.
    ///
    /// Exposed because a caller building a query UI needs to show the user what
    /// their input was understood AS, and re-deriving that client-side would be
    /// a second router.
    #[pyo3(signature = (statement))]
    fn nesql_dialect(&self, statement: &str) -> PyResult<String> {
        nedb_engine::nesql::route(statement)
            .map(|d| d.name().to_string())
            .map_err(PyRuntimeError::new_err)
    }

    #[pyo3(signature = (frm, rel, as_of=None))]
    fn neighbors(&self, py: Python<'_>, frm: &str, rel: &str, as_of: Option<u64>) -> Vec<String> {
        let inner = Arc::clone(&self.inner);
        let nql_str = format!(r#"FROM __links__ WHERE _from = "{}" AND _rel = "{}""#, frm, rel);
        py.allow_threads(move || {
            nql::query(&inner, &nql_str)
                .map(|(rows, _)| rows.iter()
                    .filter_map(|r| r.get("_to").and_then(|v| v.as_str()).map(str::to_string))
                    .collect())
                .unwrap_or_default()
        })
    }

    #[pyo3(signature = (to, rel, as_of=None))]
    fn inbound(&self, py: Python<'_>, to: &str, rel: &str, as_of: Option<u64>) -> Vec<String> {
        let inner = Arc::clone(&self.inner);
        let nql_str = format!(r#"FROM __links__ WHERE _to = "{}" AND _rel = "{}""#, to, rel);
        py.allow_threads(move || {
            nql::query(&inner, &nql_str)
                .map(|(rows, _)| rows.iter()
                    .filter_map(|r| r.get("_from").and_then(|v| v.as_str()).map(str::to_string))
                    .collect())
                .unwrap_or_default()
        })
    }

    // ── Integrity ──────────────────────────────────────────────────────────────

    fn verify(&self, py: Python<'_>) -> bool {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            let (_, tampered) = inner.verify();
            tampered.is_empty()
        })
    }

    fn head(&self) -> String { self.inner.head() }

    fn seq(&self) -> u64 {
        self.inner.seq.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || inner.try_flush_all().map_err(|e| format!("{e:#}")))
            .map_err(pyo3::exceptions::PyOSError::new_err)
    }

    // ── tip / changefeed ─────────────────────────────────────────────────────────

    /// The tip — the most recent write (latest node) as a JSON string, or None if
    /// the database is empty. The cheap "give me the latest write" primitive.
    fn tip(&self, py: Python<'_>) -> Option<String> {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || inner.tip().as_ref().map(node_to_json_str))
    }

    /// Collection-local tip — the most recent write into `coll`, or None. Lets a
    /// consumer resume one chain (blocks / tx / utxo) without filtering global tip.
    fn tip_collection(&self, py: Python<'_>, coll: &str) -> Option<String> {
        let inner = Arc::clone(&self.inner);
        let coll = coll.to_string();
        py.allow_threads(move || inner.tip_collection(&coll).as_ref().map(node_to_json_str))
    }

    /// Changefeed page after `after_seq` (exclusive), up to `limit` nodes (0 = the
    /// engine default cap), as a JSON envelope string:
    /// `{nodes, from_seq, to_seq, head_seq, has_more}`. Page while `has_more`,
    /// advancing your cursor to `to_seq`, then attach to the live subscribe edge.
    #[pyo3(signature = (after_seq, limit=0))]
    fn since(&self, py: Python<'_>, after_seq: u64, limit: usize) -> String {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            let b = inner.since(after_seq, limit);
            let nodes: Vec<Value> = b.nodes.iter()
                .filter_map(|n| serde_json::from_str::<Value>(&node_to_json_str(n)).ok())
                .collect();
            serde_json::json!({
                "nodes": nodes, "from_seq": b.from_seq, "to_seq": b.to_seq,
                "head_seq": b.head_seq, "has_more": b.has_more
            }).to_string()
        })
    }

    /// Replication readiness as a JSON string: `{scan_complete, tip_seq,
    /// indexed_seq_min, indexed_seq_max, indexed_count}`. Wait for
    /// `scan_complete == true` before trusting historical `since()` catch-up.
    fn scan_status(&self, py: Python<'_>) -> String {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            let s = inner.scan_status();
            serde_json::json!({
                "scan_complete": s.scan_complete, "seq_index_ready": s.seq_index_ready, "tip_seq": s.tip_seq,
                "indexed_seq_min": s.indexed_seq_min, "indexed_seq_max": s.indexed_seq_max,
                "indexed_count": s.indexed_count
            }).to_string()
        })
    }
}

/// Flush index WAL and MANIFEST when the Python object is freed.
/// Ensures id_index and MANIFEST are written to disk on `del db` or
/// when the object goes out of scope — no explicit flush() call needed.
impl Drop for NedbCore {
    fn drop(&mut self) {
        // Only flush durable databases (no-op for in-memory)
        self.inner.flush_all();
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NedbCore>()?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    let contract = if cfg!(unix) { "files-and-posix-directories" } else { "files" };
    m.add("FSYNC_CONTRACT", contract)?;
    Ok(())
}
