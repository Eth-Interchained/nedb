# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""
nedb.engine — the NEDB database: log + MVCC store + relations + indexes + Cascade.

The OpLog is the source of truth. Every mutation appends an Op; `_apply` deterministically
folds an Op into the materialized state (store / relations / indexes). Because state is a
pure function of the log, we get crash recovery and determinism (rebuild) for free, and
"AS OF seq" time-travel because the log carries monotonic seqs.
"""
from __future__ import annotations

import json
import os
from threading import Lock
from typing import Any, Dict, List, Optional

from .cascade import BlobStore
from .portal import _fsync_dir
from . import portal_store as _pstore
from . import snapshot as _snap
from . import namespace as _ns
from . import crypto as _crypto
from .index import Indexes, tokenize
from .log import Op, OpLog, ReplayError, GENESIS, blake, canon  # noqa: F401  (re-exported)
from typing import List as _List
from .merkle import merkle_proof, merkle_verify
from .query import Query, cmp, eval_predicate, parse_nql
from .relations import Relations
from .store import MVCCStore


class PreconditionFailed(Exception):
    """An `if_seq` compare-and-set precondition did not hold; the transaction
    was rejected as a unit and NOTHING was applied. `.failures` lists every
    failed check as {index, coll, id, expected, actual}."""

    def __init__(self, failures: List[dict]):
        self.failures = failures
        super().__init__(
            f"{len(failures)} precondition(s) failed: "
            + "; ".join(
                f"[{f['index']}] {f['coll']}:{f['id']} expected seq "
                f"{f['expected']}, actual {f['actual']}"
                for f in failures
            )
        )


def apply_op(store: MVCCStore, relations: Relations, indexes: Indexes, op: Op,
             cause_map: Optional[Dict[int, List[int]]] = None) -> None:
    """Deterministically fold one op into materialized state."""
    p = op.payload
    if op.op == "put":
        key, coll = p["key"], p["coll"]
        doc = dict(p["doc"])          # copy so we don't mutate the op payload
        doc["_seq"] = op.seq          # inject sequence number into every stored doc
        # `_hash` and `_coll` mirror what the Rust engine's node_to_json emits,
        # so the documented metadata fields (_id, _coll, _hash, _seq) resolve in
        # a predicate on BOTH engines. Without them `WHERE _coll = "jobs"` and
        # `WHERE _hash = "..."` compared against a missing field and silently
        # returned an empty set here while working in Rust.
        #
        # `_hash` is the hash of the op that wrote this version — the
        # anchorable identity of this exact record. Injected into the COPY, so
        # the hashed op payload and therefore the chain are untouched; verify()
        # recomputes from op payloads, not from materialized docs.
        doc["_hash"] = op.hash
        doc["_coll"] = coll
        old = store.get(key)
        if old is not None:
            indexes.remove(coll, key, old)
        store.put(key, doc, op.seq)
        indexes.add(coll, key, doc)
    elif op.op == "delete":
        key, coll = p["key"], p["coll"]
        old = store.get(key)
        if old is not None:
            indexes.remove(coll, key, old)
        store.delete(key, op.seq)
    elif op.op == "link":
        relations.link(p["frm"], p["rel"], p["to"], op.seq)
    elif op.op == "unlink":
        relations.unlink(p["frm"], p["rel"], p["to"], op.seq)
    elif op.op == "put_file":
        pass  # bytes live in the content-addressed BlobStore; log records the root only
    # Build causal reverse index so TRACE ... REVERSE queries are O(1).
    if cause_map is not None and op.caused_by:
        for cause_seq in op.caused_by:
            cause_map.setdefault(cause_seq, []).append(op.seq)


class NEDB:
    def __init__(self, path: Optional[str] = None,
                 tmk: Optional[bytes] = None,
                 portal_reads: Optional[bool] = None) -> None:
        """Create a database.

        With no `path`, NEDB is in-memory (the original behavior). With a `path`
        (a directory), NEDB is DURABLE: every op is appended to a hash-chained
        append-only log file (AOF) and fsync'd, and the database reloads by
        replaying that log on open — Redis-style persistence, except the log is
        the same tamper-evident chain the engine already treats as the source of
        truth, so verify() and AS OF hold across restarts. The append-only log is
        never rewritten: the chain (and its anchorable head) stays provable.
        """
        self.log = OpLog()
        self.store = MVCCStore()
        self._snapshot_seq = -1
        self._archive_store = None
        self._archive_lock = Lock()
        self.relations = Relations()
        self.indexes = Indexes()
        self.blobs: Dict[str, BlobStore] = {"warm": BlobStore("warm"), "cold": BlobStore("cold")}
        self._nonce: Dict[str, int] = {}
        # Causal provenance reverse index: cause_seq → [dependent_seq, ...]
        # Populated in apply_op when an op carries caused_by seqs.
        self.cause_map: Dict[int, List[int]] = {}

        self.path = path
        self._aof = None
        # Portals (step 6b, docs/portals.md): portal_reads requests the
        # portal-aware load (flag wins over NEDB_PORTAL_READS env). The
        # watermark is set when a portal open or checkpoint actually
        # seals/loads shards; _portal_force_replay is set when shards
        # were authoritative but unservable, so _load must replay the
        # full AOF and never trust a stale snapshot.
        self._portal_reads = _pstore.portal_reads_requested(portal_reads)
        self._portal_watermark: Optional[int] = None
        self._portal_force_replay = False
        self._portal_index_config: Optional[list] = None
        self._portal_state: Optional[dict] = None
        self._portal_seed_nonces: Dict[str, int] = {}
        self._portal_seed_idem: Dict[str, int] = {}
        # When True, _log_append buffers writes and skips the per-op fsync; the
        # caller (the concurrent Sequencer) issues ONE fsync per batch via flush()
        # — group commit. Default False keeps embedded/direct use durable per-op.
        self._defer_sync = False
        # Collections already known to be registered. A CACHE, never the
        # answer: `collections()` reads the registry. A stale cache can only
        # cause a redundant registry check, never a wrong namespace.
        self._known_collections: set = set()
        # Encryption: resolve TMK (arg > env) → load/create DEK → None if no TMK
        self._dek: Optional[bytes] = None
        resolved_tmk = _crypto.resolve_tmk(tmk)
        if resolved_tmk is not None and path is not None:
            # Ensure the database directory exists BEFORE creating the DEK file.
            # _open() calls os.makedirs() too, but it runs after this block —
            # so a brand-new database would fail with FileNotFoundError on key.enc.tmp.
            os.makedirs(path, exist_ok=True)
            self._dek = _crypto.load_or_create_dek(path, resolved_tmk)
        if path is not None:
            self._open(path)

    # --- persistence (AOF) --------------------------------------------------
    def _open(self, path: str) -> None:
        parents = []
        if os.name == "posix":
            directory = os.path.abspath(path)
            while not os.path.exists(directory):
                directory = os.path.dirname(directory)
                parents.append(directory)
        os.makedirs(path, exist_ok=True)
        for parent in parents:
            _fsync_dir(parent)
        self._aof_path = os.path.join(path, "log.aof")
        self._meta_path = os.path.join(path, "meta.json")
        if os.path.exists(self._aof_path) or os.path.exists(self._meta_path):
            self._load()
            # Backfill: if encryption is now enabled but the AOF still has plain
            # lines, rewrite the entire log encrypted in place so no cleartext
            # survives on disk.
            if self._dek is not None and os.path.exists(self._aof_path):
                self._backfill_encrypt_if_needed()
            # Self-heal a structurally-broken chain (e.g. a historical encrypt-
            # backfill gap) before we start appending. No-op on a healthy log;
            # leaves genuine tampering untouched (verify stays False + warns).
            # Skipped after a portal open: the log is a tail WINDOW there, and
            # its first op chaining from the watermark head is correct, not a
            # structural break — healing it would rewrite the AOF wrongly.
            if self._portal_watermark is None:
                self._self_heal_if_needed()
        # Append mode: never truncates the existing log.
        self._aof = open(self._aof_path, "a", encoding="utf-8")
        if os.name == "posix":
            _fsync_dir(path)

    def _backfill_encrypt_if_needed(self) -> None:
        """Detect a plain-text AOF and rewrite it fully encrypted.

        Triggered on open when NEDB_TMK is set but the existing log contains
        unencrypted entries.  Uses atomic write (tmp → rename) so the old log
        is never left in a half-written state.  Checkpoints afterwards so the
        snapshot is also encrypted.

        Safe to call on an already-encrypted AOF — it's a no-op if every line
        is already an encrypted envelope.
        """
        # Peek at the first non-empty line of the AOF.
        first_plain = None
        with open(self._aof_path, encoding="utf-8") as fh:
            for raw in fh:
                stripped = raw.strip()
                if not stripped:
                    continue
                try:
                    env = json.loads(stripped)
                    if isinstance(env, dict) and env.get("enc") == 1:
                        return  # already encrypted — nothing to do
                    first_plain = stripped
                except Exception:
                    pass
                break

        if first_plain is None:
            return  # empty AOF

        # AOF has plain lines — rewrite fully encrypted
        print(f"  [nedb] backfill-encrypting existing log ({self._aof_path})…")
        tmp_path = self._aof_path + ".enc_tmp"
        with open(self._aof_path, encoding="utf-8") as fh_in, \
             open(tmp_path, "w", encoding="utf-8") as fh_out:
            for raw in fh_in:
                # Each line might already be encrypted (mixed state is fine)
                decoded = _crypto.aof_decode(raw, self._dek)
                if not decoded:
                    continue
                # Re-encode encrypted
                fh_out.write(_crypto.aof_encode(decoded, self._dek) + "\n")
            fh_out.flush()
            os.fsync(fh_out.fileno())

        os.replace(tmp_path, self._aof_path)
        if os.name == "posix":
            _fsync_dir(self.path)
        print(f"  [nedb] AOF backfill-encrypt complete.")

        # Drop any stale (pre-encryption) snapshot so the next open rebuilds purely
        # from the re-encrypted AOF. We MUST NOT checkpoint here: self._aof isn't
        # open yet during _open, so a checkpoint op would advance the in-memory head
        # WITHOUT being persisted — leaving a permanent gap in the on-disk chain
        # (the "tampered after restart" bug). The daemon checkpoints normally later.
        snap = _snap._snap_path(self.path)
        if os.path.exists(snap):
            os.remove(snap)

    # ── self-healing ────────────────────────────────────────────────────────
    @staticmethod
    def _op_body(o: Op) -> dict:
        """The exact hashed body — delegates to OpLog's canonical method."""
        from .log import OpLog as _OL
        return _OL._op_body(o)

    def _rewrite_aof(self, ops: List[Op]) -> None:
        """Atomically rewrite the AOF from `ops` (encrypted if a DEK is set)."""
        tmp = self._aof_path + ".heal_tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            for o in ops:
                fh.write(_crypto.aof_encode(json.dumps(o.to_dict()), self._dek) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._aof_path)
        if os.name == "posix":
            _fsync_dir(self.path)

    def _self_heal_if_needed(self) -> None:
        """Repair a structurally-broken hash chain in place.

        A chain can break WITHOUT any tampering: the historical encrypt-backfill
        bug appended a checkpoint op that was never persisted, so the on-disk log
        is missing a link and every op after it chains from a vanished head.

        We distinguish that from real tampering: if every op is *internally*
        consistent (``hash == H(prev_hash || body)`` for its OWN stored prev_hash)
        but the running chain is discontinuous, only the linkage is broken — the
        content is intact, so we re-link it (preserving each op's fields/seq) and
        rewrite the AOF. If any op's content was altered (hash doesn't match its
        own body), we do NOT rewrite — verify() stays False and we warn, so real
        tampering is never silently masked.
        """
        if self.log.verify():
            return  # healthy

        ops = self.log.ops
        internally_valid = all(
            o.hash == blake(o.prev_hash.encode() + canon(self._op_body(o)))
            for o in ops
        )
        if not internally_valid:
            print("  [nedb] WARNING: chain verification failed and op content is "
                  "inconsistent — possible tampering. NOT auto-repairing.")
            return

        print("  [nedb] self-healing chain (structural break, content intact)…")
        prev = GENESIS
        healed: List[Op] = []
        for o in ops:
            body = self._op_body(o)
            h = blake(prev.encode() + canon(body))
            healed.append(Op(o.seq, o.client, o.nonce, o.op, o.payload, o.ts, o.idem, prev, h))
            prev = h
        self.log.ops = healed
        self.log._head = prev
        if self.path is not None and os.path.exists(self._aof_path):
            self._rewrite_aof(healed)
            snap = _snap._snap_path(self.path)
            if os.path.exists(snap):
                os.remove(snap)  # stale: references the old head/seq
        print(f"  [nedb] self-heal complete — verify={self.log.verify()} "
              f"head={self.head[:12]}…")

    def _load(self) -> None:
        # ── Portal-aware load (step 6b): sealed state is served through
        #    portals, and the LOG ITSELF is windowed — only AOF ops after
        #    the checkpoint watermark are held in RAM (seeded with the
        #    elided seq base, head, and nonce/idem tables, so absolute
        #    seqs and the chain stay exact). verify() streams the AOF
        #    from disk in this mode; pre-watermark AS OF / TRACE /
        #    wall-clock reads return capability errors, never partial
        #    answers. ───────────────────────────────────────────────────
        if self._portal_reads:
            wm = _pstore.try_portal_open(self)
            if wm is not None:
                tail = _pstore.read_tail_ops(self, wm)
                _pstore.seed_log(self, tail, wm)
                for op in tail:
                    apply_op(self.store, self.relations, self.indexes, op, self.cause_map)
                return
        # ── Try snapshot-assisted load first (O(delta) instead of O(total)) ─
        #    (skipped when portal state forced a full replay: the snapshot
        #    is stale relative to an authoritative portal checkpoint)
        snap_seq = -1 if self._portal_force_replay else _snap.load_snapshot(self)
        if snap_seq >= 0:
            # Snapshot loaded: only replay AOF ops AFTER the checkpoint op.
            ops: List[Op] = []
            if os.path.exists(self._aof_path):
                with open(self._aof_path, encoding="utf-8") as fh:
                    for raw_line in fh:
                        line = _crypto.aof_decode(raw_line, self._dek)
                        if line:
                            ops.append(Op.from_dict(json.loads(line)))
            # Build the full log (needed for verify() and AS OF) but only
            # apply ops that arrive after the checkpoint to avoid double-fold.
            self.log.load(ops)
            if 0 <= snap_seq < len(ops) and ops[snap_seq].op == "checkpoint" and ops[snap_seq].seq == snap_seq:
                self._snapshot_seq = snap_seq
            for op in self.log.ops:
                if op.seq > snap_seq:
                    apply_op(self.store, self.relations, self.indexes, op, self.cause_map)
            self._nonce = dict(self.log._last_nonce)
            return

        # ── No snapshot: full replay (original behaviour) ─────────────────
        # 1) index configuration
        if os.path.exists(self._meta_path):
            with open(self._meta_path, encoding="utf-8") as fh:
                for coll, field, kind in json.load(fh).get("indexes", []):
                    self.indexes.ensure(coll, field, kind)
        # 2) the hash-chained op log
        # Self-healing AOF load — never crash on corruption.
        ops = []
        corrupt_count = 0
        if os.path.exists(self._aof_path):
            with open(self._aof_path, encoding="utf-8") as fh:
                for raw_line in fh:
                    try:
                        line = _crypto.aof_decode(raw_line, self._dek)
                        if line:
                            ops.append(Op.from_dict(json.loads(line)))
                    except Exception as exc:
                        corrupt_count += 1
                        print(
                            f"  [nedb] AOF self-repair: corrupt entry in"
                            f" {self._aof_path!r}"
                            f" ({type(exc).__name__}: {exc})"
                            f" -- truncating and recovering {len(ops)} op(s)."
                        )
                        break
        if corrupt_count:
            self._rewrite_aof(ops)
            print(
                f"  [nedb] AOF self-repair complete:"
                f" {len(ops)} op(s) recovered,"
                f" {corrupt_count} corrupt entry/entries removed."
            )
        self.log.load(ops)
        # 3) fold
        for op in self.log.ops:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)
        # 4) nonce restoration
        self._nonce = dict(self.log._last_nonce)

    def _persist_meta(self) -> None:
        if self.path is None:
            return
        with open(self._meta_path, "w", encoding="utf-8") as fh:
            json.dump({"indexes": [list(t) for t in self.indexes.config]}, fh)

    def _log_append(self, client: str, nonce: int, op: str, payload: dict,
                    idem: Optional[str] = None,
                    caused_by: Optional[List[int]] = None,
                    evidence: Optional[str] = None,
                    confidence: Optional[float] = None,
                    valid_from: Optional[str] = None,
                    valid_to: Optional[str] = None):
        """Append to the in-memory log AND, if durable, to the AOF (encrypted if DEK set)."""
        rec, created = self.log.append(client, nonce, op, payload, idem,
                                       caused_by=caused_by, evidence=evidence,
                                       confidence=confidence,
                                       valid_from=valid_from, valid_to=valid_to)
        if created and self._aof is not None:
            line = _crypto.aof_encode(json.dumps(rec.to_dict()), self._dek)
            self._aof.write(line + "\n")
            if not self._defer_sync:
                self._aof.flush()
                os.fsync(self._aof.fileno())
        return rec, created

    def flush(self) -> None:
        """Force buffered writes to disk."""
        if self._aof is not None:
            self._aof.flush()
            os.fsync(self._aof.fileno())
            if os.name == "posix":
                _fsync_dir(self.path)

    def close(self) -> None:
        """Flush and close the append-only log."""
        if isinstance(self.store, _pstore.PortalStoreView):
            self.store.close_portals()
        if self._aof is not None:
            self._aof.flush()
            os.fsync(self._aof.fileno())
            self._aof.close()
            self._aof = None

    def __enter__(self) -> "NEDB":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def rewrap_key(self, old_tmk: bytes, new_tmk: bytes) -> None:
        """
        Key rotation: re-wrap the DEK under a new TMK without re-encrypting data.

        After this call the database opens only with ``new_tmk``.  The DEK —
        and therefore all encrypted data — stays untouched.

        Example::

            db.rewrap_key(old_tmk=bytes.fromhex("aa..."), new_tmk=bytes.fromhex("bb..."))
        """
        if self.path is None:
            raise ValueError("Key rotation requires a durable NEDB(path) database.")
        old_k = _crypto.resolve_tmk(old_tmk)
        new_k = _crypto.resolve_tmk(new_tmk)
        _crypto.rewrap_dek(self.path, old_k, new_k)
        # Update in-memory DEK so current session keeps working
        self._dek = _crypto.load_or_create_dek(self.path, new_k)

    def checkpoint(self) -> str:
        """
        Capture a snapshot checkpoint and anchor it in the hash chain.

        Writes ``snapshot.json`` alongside the AOF so future opens load in
        O(delta) time instead of replaying the full log. The chain is never
        broken — the checkpoint is a real op in the AOF whose hash chains
        from the previous op, so ``verify()`` and ``AS OF`` remain valid.

        Returns the head hash after the checkpoint op.

        Example::

            db = NEDB("./data")
            # … write 100 K rows …
            db.checkpoint()   # O(total) once; future opens are O(delta)
            db.close()
            db2 = NEDB("./data")  # fast: loads snapshot then replays only new ops
            assert db2.verify()

        Call periodically for long-running databases or before a planned restart.

        With portal reads on (`portal_reads=True` or NEDB_PORTAL_READS=1)
        the checkpoint instead SEALS the state into portal shards
        (docs/portals.md, step 6b) and future opens serve it on call.
        """
        if self._portal_reads:
            return _pstore.portal_checkpoint(self)
        return _snap.save_snapshot(self)

    # --- nonce helper -------------------------------------------------------
    def _next(self, client: str) -> int:
        n = self._nonce.get(client, 0) + 1
        self._nonce[client] = n
        return n

    # --- TTL helpers --------------------------------------------------------
    @staticmethod
    def _embed_ttl(doc: dict, ttl_s: Optional[float]) -> dict:
        if ttl_s is None:
            return doc
        import time
        d = dict(doc)
        d["_expires_at"] = time.time() + ttl_s
        return d

    def _check_ttl(self, coll: str, id: str, doc: Optional[dict]) -> Optional[dict]:
        """Lazy expiry: if the doc has _expires_at and it has passed, delete it."""
        if doc is None:
            return None
        exp = doc.get("_expires_at")
        if exp is None:
            return doc
        import time
        if time.time() > exp:
            key = f"{coll}:{id}"
            self._log_append("__ttl__", self._next("__ttl__"), "delete",
                             {"key": key, "coll": coll, "id": id})
            apply_op(self.store, self.relations, self.indexes,
                     self.log.ops[-1])
            return None
        return doc

    @staticmethod
    def _valid_at(doc: dict, date: str) -> bool:
        """Return True if the doc is valid at `date` (ISO 8601 string).

        Bi-temporal check:
          - Docs without _valid_from / _valid_to are ALWAYS valid (backward compat).
          - _valid_from <= date  (or _valid_from absent → open start)
          - date < _valid_to   (or _valid_to   absent → open end / still valid)
            — half-open interval, matching Rust (relation.rs matches_valid_as_of):
            valid_from is inclusive, valid_to is EXCLUSIVE, so adjacent
            validity windows tile without overlapping at the shared boundary.

        ISO 8601 strings compare correctly lexicographically so simple str ops work.
        """
        vf = doc.get("_valid_from")
        vt = doc.get("_valid_to")
        if vf is None and vt is None:
            return True          # no valid-time metadata → always valid
        if vf is not None and date < vf:
            return False         # not yet in effect
        if vt is not None and date >= vt:
            return False         # at/past valid_to — excluded (half-open)
        return True

    # --- collection identity ------------------------------------------------
    #
    # Mirrors rust/nedb-v2/src/db.rs. See python/nedb/namespace.py for why the
    # reference engine carries this too, and for the parity failure that made
    # it necessary.

    def _ensure_collection(self, coll: str) -> None:
        """Record that a collection exists, if that is not already recorded.

        Idempotent, and cheap after a collection's first write: a set hit. On a
        miss it consults the registry itself before writing, so reopening a
        database does not re-register everything in it.

        ORDER MATTERS. The registry record is appended BEFORE the user's write,
        exactly as `Db::put` does it in Rust — `validate` then `ensure` then the
        write. The two engines assign the same sequence numbers to the same
        writes only if they spend them in the same order, and the cross-engine
        parity corpus compares absolute sequences.
        """
        if coll in self._known_collections:
            return
        existing = self.store.get(f"{_ns.COLLECTIONS}:{coll}")
        if existing is not None:
            # Registered already. Revive it if it was dropped and is being
            # written to again — a write is an unambiguous assertion that the
            # caller means for this collection to exist.
            if existing.get("dropped"):
                self._write_collection_record(coll, False)
            self._known_collections.add(coll)
            return
        self._write_collection_record(coll, False)
        self._known_collections.add(coll)

    def _write_collection_record(self, coll: str, dropped: bool) -> None:
        """Append a registry record.

        Creation and drop are the same shape because they are the same kind of
        event: an assertion, at a sequence, about whether a name is live. Goes
        through the ordinary log so replication, AS OF and verification cover
        it without being taught about it.
        """
        key = f"{_ns.COLLECTIONS}:{coll}"
        doc = {"_id": coll, "name": coll, "dropped": dropped, "at_seq": self.seq}
        nonce = self._next("engine")
        op, created = self._log_append(
            "engine", nonce, "put",
            {"key": key, "coll": _ns.COLLECTIONS, "id": coll, "doc": doc},
        )
        if created:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)

    def collections(self) -> List[str]:
        """Every collection that currently exists.

        THE authoritative answer. An emptied-but-created collection is present
        here; that is the whole point. Derived from recorded events rather than
        from which document keys happen to be live, so a collection does not
        cease to exist because its last row was deleted.
        """
        live = []
        prefix = f"{_ns.COLLECTIONS}:"
        for key in self.store.keys(prefix):
            rec = self.store.get(key)
            if rec is None or rec.get("dropped"):
                continue
            name = rec.get("name")
            if name is not None and not _ns.is_reserved(name):
                live.append(name)
        return sorted(live)

    def collections_as_of(self, as_of: int) -> List[str]:
        """Which collections existed as of a sequence. Versioned for free,
        because the registry is ordinary documents in the log."""
        live = []
        prefix = f"{_ns.COLLECTIONS}:"
        for key in self.store.keys(prefix):
            rec = self.store.get(key, as_of)
            if rec is None or rec.get("dropped"):
                continue
            name = rec.get("name")
            if name is not None and not _ns.is_reserved(name):
                live.append(name)
        return sorted(live)

    def drop_collection(self, coll: str) -> bool:
        """Drop a collection: record that the name is no longer live.

        A TOMBSTONE, not an erasure — the same contract `delete` has for
        documents. Documents are left where they are; quietly destroying
        history behind a namespace operation is exactly the behaviour the
        engine refuses to have.
        """
        _ns.validate_writable(coll)
        rec = self.store.get(f"{_ns.COLLECTIONS}:{coll}")
        if rec is None or rec.get("dropped"):
            return False
        self._write_collection_record(coll, True)
        self._known_collections.discard(coll)
        return True

    # --- mutations ----------------------------------------------------------
    def put(self, coll: str, id: str, doc: dict, client: str = "local",
            nonce: Optional[int] = None, idem: Optional[str] = None,
            ttl_s: Optional[float] = None,
            caused_by: Optional[List[int]] = None,
            evidence: Optional[str] = None,
            confidence: Optional[float] = None,
            valid_from: Optional[str] = None,
            valid_to: Optional[str] = None) -> dict:
        _ns.validate_writable(coll)
        self._ensure_collection(coll)
        key = f"{coll}:{id}"
        doc = dict(doc)
        doc.setdefault("_id", id)
        doc = self._embed_ttl(doc, ttl_s)
        # Mirror provenance + valid-time into the doc as queryable _-prefixed fields.
        # They're also sealed in the Op hash via _log_append so they're tamper-evident.
        if caused_by  is not None: doc["_caused_by"]  = caused_by
        if evidence   is not None: doc["_evidence"]   = evidence
        if confidence is not None: doc["_confidence"] = confidence
        if valid_from is not None: doc["_valid_from"] = valid_from
        if valid_to   is not None: doc["_valid_to"]   = valid_to
        nonce = self._next(client) if nonce is None else nonce
        op, created = self._log_append(client, nonce, "put",
                                       {"key": key, "coll": coll, "id": id, "doc": doc},
                                       idem, caused_by=caused_by,
                                       evidence=evidence, confidence=confidence,
                                       valid_from=valid_from, valid_to=valid_to)
        if created:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)
        return self.store.get(key)

    def delete(self, coll: str, id: str, client: str = "local",
               nonce: Optional[int] = None, idem: Optional[str] = None) -> None:
        # Validated but NOT registered — deleting from a collection that does
        # not exist should not bring it into existence. Matches `Db::delete`.
        _ns.validate_writable(coll)
        key = f"{coll}:{id}"
        nonce = self._next(client) if nonce is None else nonce
        op, created = self._log_append(client, nonce, "delete",
                                       {"key": key, "coll": coll, "id": id}, idem)
        if created:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)

    def _store_at(self, seq):
        # v1 snapshots store the last version of each key. Earlier versions
        # remain in the AOF. Reconstruct them only on the first archive read.
        if seq is None or seq >= self._snapshot_seq:
            return self.store
        with self._archive_lock:
            if self._archive_store is None:
                archive, relations, indexes = MVCCStore(), Relations(), Indexes()
                for op in self.log.ops:
                    if op.seq >= self._snapshot_seq:
                        break
                    if op.op in ("put", "delete"):
                        apply_op(archive, relations, indexes, op)
                self._archive_store = archive
            return self._archive_store

    def get(self, coll: str, id: str, as_of: Optional[int] = None) -> Optional[dict]:
        doc = self._store_at(as_of).get(f"{coll}:{id}", as_of)
        if as_of is None:
            return self._check_ttl(coll, id, doc)
        return doc  # time-travel reads never trigger lazy expiry

    def last_seq(self, coll: str, id: str) -> Optional[int]:
        """Version anchor for compare-and-set: the seq of the most recent op
        (put OR delete) that touched this document, or None if never written."""
        return self.store.last_seq(f"{coll}:{id}")

    def tx(self, ops: List[dict], default_client: str = "local") -> dict:
        """Atomic multi-op transaction with optional per-op CAS preconditions.

        Each op is a dict:
          {"op": "put",  "coll", "id", "doc", "if_seq"?, "idem"?, "client"?,
           "caused_by"?, "ttl_s"?}
          {"op": "del",  "coll", "id", "if_seq"?, "idem"?, "client"?}
          {"op": "link", "frm", "rel", "to", "client"?}

        `if_seq` semantics (the Lua-atomics replacement contract):
          if_seq = N   -> the doc's last_seq must be exactly N (the caller
                          read version N and nothing has touched it since)
          if_seq = -1  -> the doc must NOT currently exist (create-once)
          omitted/None -> unconditional

        Two phases: ALL preconditions are validated against current state
        first; if any fails, PreconditionFailed is raised and NOTHING is
        applied. Only then are the ops applied in order (each becoming a
        normal chained, hash-sealed op-log entry).

        Concurrency contract: this method performs no locking of its own.
        It is atomic when executed by a single writer — which is exactly how
        the daemon runs it (one intent on the Sequencer's committer thread,
        the same single-writer property that made Redis Lua scripts atomic).
        Embedded multi-threaded callers must route through Sequencer.tx().

        Durability: the Sequencer group-commits, so a tx submitted as one
        intent shares a single fsync boundary — a crash before it loses the
        whole tx together, never a prefix of it.

        Precondition reads use the raw store (no TTL side effects): an
        expired-but-unswept doc still counts as existing for if_seq == -1;
        call sweep() first where create-once interacts with TTLs.
        """
        failures: List[dict] = []
        for i, op in enumerate(ops):
            want = op.get("if_seq")
            if want is None:
                continue
            kind = str(op.get("op", "put")).lower()
            if kind not in ("put", "del", "delete"):
                continue  # links carry no per-doc version
            coll, rid = str(op["coll"]), str(op["id"])
            cur = self.store.last_seq(f"{coll}:{rid}")
            want = int(want)
            if want == -1:
                if self.store.get(f"{coll}:{rid}") is not None:
                    failures.append({"index": i, "coll": coll, "id": rid,
                                     "expected": -1, "actual": cur})
            elif cur != want:
                failures.append({"index": i, "coll": coll, "id": rid,
                                 "expected": want, "actual": cur})
        if failures:
            raise PreconditionFailed(failures)

        results: List[dict] = []
        for op in ops:
            kind = str(op.get("op", "put")).lower()
            client = str(op.get("client") or default_client)
            if kind == "put":
                stored = self.put(str(op["coll"]), str(op["id"]),
                                  dict(op.get("doc") or {}),
                                  client=client,
                                  idem=op.get("idem"),
                                  ttl_s=op.get("ttl_s"),
                                  caused_by=op.get("caused_by"))
                results.append({"op": "put", "id": op["id"], "seq": self.seq,
                                "doc": stored})
            elif kind in ("del", "delete"):
                self.delete(str(op["coll"]), str(op["id"]),
                            client=client, idem=op.get("idem"))
                results.append({"op": "del", "id": op["id"], "seq": self.seq})
            elif kind == "link":
                self.link(str(op["frm"]), str(op["rel"]), str(op["to"]),
                          client=client)
                results.append({"op": "link", "seq": self.seq})
            else:
                results.append({"op": kind, "error": "unknown op"})
        return {"results": results, "count": len(results), "seq": self.seq}

    def expire(self, coll: str, id: str, ttl_s: float) -> bool:
        """Set or update the TTL on an existing document. Returns False if not found."""
        doc = self.store.get(f"{coll}:{id}")
        if doc is None:
            return False
        self.put(coll, id, doc, ttl_s=ttl_s)
        return True

    def sweep(self) -> int:
        """Delete all documents whose TTL has expired. Returns the count deleted."""
        import time
        now = time.time()
        deleted = 0
        for key in list(self.store.keys()):
            doc = self.store.get(key)
            if doc and isinstance(doc, dict) and doc.get("_expires_at") and now > doc["_expires_at"]:
                coll, id_ = key.split(":", 1)
                self._log_append("__ttl__", self._next("__ttl__"), "delete",
                                 {"key": key, "coll": coll, "id": id_})
                apply_op(self.store, self.relations, self.indexes, self.log.ops[-1])
                deleted += 1
        if deleted and self.path:
            self._persist_meta()
        return deleted

    # --- relations ----------------------------------------------------------
    def link(self, frm: str, rel: str, to: str, client: str = "local",
             nonce: Optional[int] = None) -> None:
        nonce = self._next(client) if nonce is None else nonce
        op, created = self._log_append(client, nonce, "link", {"frm": frm, "rel": rel, "to": to})
        if created:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)

    def unlink(self, frm: str, rel: str, to: str, client: str = "local",
               nonce: Optional[int] = None) -> None:
        nonce = self._next(client) if nonce is None else nonce
        op, created = self._log_append(client, nonce, "unlink", {"frm": frm, "rel": rel, "to": to})
        if created:
            apply_op(self.store, self.relations, self.indexes, op, self.cause_map)

    def neighbors(self, frm: str, rel: str, as_of: Optional[int] = None) -> List[str]:
        return self.relations.neighbors(frm, rel, as_of)

    def inbound(self, to: str, rel: str, as_of: Optional[int] = None) -> List[str]:
        return self.relations.inbound(to, rel, as_of)

    # --- indexes ------------------------------------------------------------
    def create_index(self, coll: str, field: str, kind: str = "eq") -> None:
        if isinstance(self.store, _pstore.PortalStoreView):
            raise _pstore.PortalCapabilityError(
                "portal mode: create_index would need a full scan of the "
                "sealed state to backfill; indexes over sealed data are a "
                "future slice (queries use bounded streaming scans meanwhile)")
        self.indexes.ensure(coll, field, kind)
        # backfill existing rows at HEAD
        for key in self.store.keys(coll + ":"):
            doc = self.store.get(key)
            if doc is not None:
                self.indexes.add(coll, key, doc)
        # index config isn't an op-log entry, so snapshot it for durable reload
        self._persist_meta()

    # --- queries ------------------------------------------------------------
    def q(self, coll: str) -> Query:
        return Query(self, coll)

    def query(self, nql: str) -> List[dict]:
        return self.execute(parse_nql(nql))

    # --- wall-clock AS OF ---------------------------------------------------
    #
    # The Rust engine resolves `AS OF SYSTEM TIME '<datetime>'` through a
    # (ts, seq) index built by its cold scan; this reference implementation
    # resolves against the in-memory log, which carries the same per-write
    # `ts` stamps. Same rule both engines: the LAST seq whose write-time is
    # at or before the moment. Bare integers never reach here — they stay
    # sequences, bit-for-bit, in both engines.

    @staticmethod
    def _parse_wall_clock(raw: str) -> float:
        """Parse an accepted wall-clock form to epoch seconds.

        Accepted: ISO datetime/date (naive = UTC; offsets incl. Z honored),
        and unix seconds/millis ONLY with an explicit `s`/`ms` unit — a bare
        integer is a sequence and never reaches this parser in either engine.
        """
        import time as _time
        from datetime import datetime as _dt, timezone as _tz
        s = raw.strip()
        if not s:
            raise SyntaxError("NQL: AS OF datetime is empty")
        low = s.lower()
        if low.endswith(("ms", "s")) and any(c.isdigit() for c in low):
            unit = "ms" if low.endswith("ms") else "s"
            digits = low[: -len(unit)]
            try:
                v = float(digits)
            except ValueError:
                v = None
            if v is not None:
                return v / (1000.0 if unit == "ms" else 1.0)
        try:
            # fromisoformat handles `YYYY-MM-DD`, with `T` or space, and the
            # `+HH:MM` offset forms; Python 3.11+ also handles `Z` directly.
            iso = s.replace("Z", "+00:00").replace("z", "+00:00")
            dt = _dt.fromisoformat(iso)
        except ValueError:
            raise SyntaxError(
                f"NQL: AS OF datetime {raw!r} is not an accepted form "
                "(ISO 8601 date or datetime, or unix seconds/millis with an explicit s/ms unit)"
            )
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_tz.utc)  # naive means UTC — stated, not guessed
        return dt.timestamp()

    def _resolve_wall_clock(self, raw: str) -> int:
        """The last seq whose write-time is at or before the parsed moment."""
        if self.log.windowed:
            raise _pstore.PortalCapabilityError(
                "portal mode: AS OF SYSTEM TIME resolves against the full "
                "log, whose pre-watermark ops are elided in this session; "
                "open with portal reads off for wall-clock time travel")
        moment = self._parse_wall_clock(raw)
        best: Optional[int] = None
        for rec in self.log.ops:
            if rec.ts <= moment:
                if best is None or rec.seq > best:
                    best = rec.seq
        if best is None:
            raise LookupError(
                "NQL: no writes at or before that moment in this database — "
                "nothing existed yet (wall-clock AS OF answers about the past; "
                "there is no past here yet)"
            )
        return best

    def execute(self, plan: dict) -> List[dict]:
        coll = plan["from"]
        as_of = plan.get("as_of")
        if plan.get("as_of_is_datetime"):
            as_of = self._resolve_wall_clock(as_of)
        prefix = coll + ":"
        where = plan.get("where", [])
        predicate = plan.get("predicate")
        search = plan.get("search")

        store = self._store_at(as_of)
        candidates: Optional[set] = None

        # 1) full-text search is usually most selective
        if search and as_of is None:
            sfields = self.indexes.search_fields(coll)
            if sfields:
                per_term = []
                for term in tokenize(search):
                    s: set = set()
                    for f in sfields:
                        s |= self.indexes.search_lookup(coll, f, term)
                    per_term.append(s)
                candidates = set.intersection(*per_term) if per_term else set()

        # 2) equality-index acceleration (HEAD reads only)
        if candidates is None and as_of is None:
            for (f, op, v) in where:
                if op == "=" and self.indexes.has_eq(coll, f):
                    candidates = self.indexes.eq_lookup(coll, f, v)
                    break

        if as_of is not None and ":" not in coll and not isinstance(store, _pstore.PortalStoreView):
            for field, operator, value in where:
                if operator in ("=", "<", "<=", ">", ">=") and (
                    self.indexes.has_eq(coll, field) or (coll, field, "ordered") in self.indexes.config
                ):
                    candidates = store.historical_candidates(coll, field, operator, value, as_of)
                    if candidates is not None:
                        break

        # 3) fallback: scan the collection
        if candidates is None:
            candidates = set(store.keys(prefix, as_of))

        # load + final predicate filter (guarantees correctness regardless of index path)
        rows = []
        for key in (sorted(candidates) if as_of is not None else candidates):
            doc = store.get(key, as_of)
            if doc is None:
                continue
            # The predicate tree is authoritative when the plan carries one.
            # `where` remains the fallback for plans built directly by callers
            # (mongo.py) and by the fluent Query builder, which both emit the
            # flat conjunct list rather than a tree.
            if (eval_predicate(doc, predicate) if predicate is not None
                    else all(cmp(doc.get(f), op, v) for (f, op, v) in where)):
                if search:
                    fields = self.indexes.search_fields(coll)
                    if fields and as_of is not None:
                        tokens = {token for field in fields if isinstance(doc.get(field), str)
                                  for token in tokenize(doc[field])}
                        if not tokenize(search) or not tokenize(search).issubset(tokens):
                            continue
                    elif not fields:
                        blob = " ".join(str(x) for x in doc.values()).lower()
                        if not all(t in blob for t in tokenize(search)):
                            continue
                rows.append((key, doc))

        # ORDER BY moved DOWN the pipeline — see the ordering note below.

        # traverse relations
        if plan.get("traverse"):
            rel = plan["traverse"]
            seen, trav = set(), []
            for key, _ in rows:
                for nb in self.relations.neighbors(key, rel, as_of):
                    if nb in seen:
                        continue
                    seen.add(nb)
                    d = store.get(nb, as_of)
                    if d is not None:
                        trav.append((nb, d))
            rows = trav

        # TRACE caused_by — causal provenance traversal
        if plan.get("trace") and self.log.windowed:
            raise _pstore.PortalCapabilityError(
                "portal mode: TRACE walks the op log by absolute seq, and "
                "pre-watermark ops are elided in this session; open with "
                "portal reads off for causal traversal")
        if plan.get("trace"):
            if not plan.get("trace_reverse"):
                # Backward: start from current result set, follow caused_by seqs
                # recursively to their originating documents.
                result_docs = [d for _, d in rows]
                visited_seqs: set = set()
                frontier = list(result_docs)
                out_docs = []
                while frontier:
                    doc = frontier.pop()
                    causes = doc.get("_caused_by") or []
                    for cause_seq in causes:
                        if cause_seq in visited_seqs:
                            continue
                        visited_seqs.add(cause_seq)
                        if cause_seq < len(self.log.ops):
                            op = self.log.ops[cause_seq]
                            if op.op == "put":
                                cause_key = op.payload.get("key", "")
                                # Use cause_seq as the AS OF point so TRACE returns
                                # the historical version that existed when the causal
                                # link was created — not the current (possibly updated) doc.
                                cause_doc = self._store_at(cause_seq).get(cause_key, cause_seq)
                                if cause_doc is not None:
                                    out_docs.append((cause_key, cause_doc))
                                    frontier.append(cause_doc)
                rows = out_docs
            else:
                # Forward: start from current result set, follow cause_map to find
                # all documents that declared these as causes (downstream effects).
                result_docs = [d for _, d in rows]
                visited_seqs_fwd: set = set()
                out_fwd = []
                queue = []
                for doc in result_docs:
                    d_id = doc.get("_id")
                    if d_id is not None:
                        coll_p = plan["from"]
                        key_p = f"{coll_p}:{d_id}"
                        # Find the seq of the op that last wrote this key
                        for op in reversed(self.log.ops):
                            if op.op == "put" and op.payload.get("key") == key_p:
                                queue.append(op.seq)
                                break
                # BFS — feed found dep_seqs back into the queue for full
                # transitive traversal (mirrors the backward TRACE frontier loop).
                while queue:
                    seq = queue.pop(0)
                    for dep_seq in self.cause_map.get(seq, []):
                        if dep_seq in visited_seqs_fwd:
                            continue
                        visited_seqs_fwd.add(dep_seq)
                        if dep_seq < len(self.log.ops):
                            dep_op = self.log.ops[dep_seq]
                            if dep_op.op == "put":
                                dep_key = dep_op.payload.get("key", "")
                                dep_doc = store.get(dep_key, as_of)
                                if dep_doc is not None:
                                    out_fwd.append((dep_key, dep_doc))
                                    queue.append(dep_seq)  # continue BFS
                rows = out_fwd

        # ── VALID AS OF → aggregate → HAVING → ORDER BY → OFFSET → LIMIT ──
        #
        # This is the SQL pipeline order. The previous order was
        # ORDER BY → LIMIT → VALID AS OF → GROUP BY, which produced three
        # separate classes of silently-wrong answer:
        #
        #   LIMIT before GROUP BY truncated the INPUT, so the aggregate was
        #   computed over a fraction of the rows. With twelve rows across
        #   three statuses, `LIMIT 5 GROUP BY status COUNT` returned counts
        #   summing to 5 instead of 12 — a confident wrong number.
        #
        #   LIMIT before VALID AS OF meant `VALID AS OF "<date>" LIMIT 3`
        #   truncated to three RAW rows and only then dropped the ones not
        #   valid at that date, returning fewer rows than exist. Same defect
        #   class the Rust engine already guards against for WHERE (see
        #   where_order_limit_does_not_truncate_before_filter) — and the Rust
        #   engine filters valid-time BEFORE limiting, so this was also a
        #   live divergence between the two engines.
        #
        #   ORDER BY before GROUP BY sorted the raw documents on a field that
        #   only exists AFTER grouping (`count`, `sum_fee`), so the grouped
        #   output came back unordered and the clause was silently inert.
        #
        # In SQL, ORDER BY / OFFSET / LIMIT apply to the RESULT. They now do.

        # VALID AS OF <date> — bi-temporal valid-time filter. A row filter, so
        # it belongs with WHERE, before anything that shapes the result.
        # Docs without _valid_from/_valid_to always pass (backward compat).
        valid_date = plan.get("valid_as_of")
        if valid_date:
            rows = [(k, d) for k, d in rows if self._valid_at(d, valid_date)]

        result = [d for _, d in rows]

        order_keys = plan.get("order_keys")
        if not order_keys and plan.get("order_by"):
            # A plan built by the fluent builder or by a direct caller carries
            # only the single-key form.
            order_keys = [plan["order_by"]]

        def _sorted(items, keys, get):
            """Sort by keys right-to-left, so the leftmost key dominates.

            Python's sort is stable, so applying the least-significant key
            first and the most-significant last yields the same ordering as a
            single comparison over the whole key tuple — without needing the
            values to be mutually comparable across keys.
            """
            out = list(items)
            for field, direction in reversed(keys):
                try:
                    out.sort(key=lambda d: (get(d, field) is None, get(d, field)),
                             reverse=(direction == "DESC"))
                except TypeError:
                    # Mixed types in one column — fall back to string order so
                    # the query answers instead of raising.
                    out.sort(key=lambda d: str(get(d, field)),
                             reverse=(direction == "DESC"))
            return out

        def _page(items):
            off = plan.get("offset")
            if off:
                items = items[off:]
            lim = plan.get("limit")
            if lim is not None:
                items = items[:lim]
            return items

        # GROUP BY [COUNT | SUM f | AVG f | MIN f | MAX f], or a bare aggregate
        # with no GROUP BY (one row over the whole result).
        gb_field = plan.get("group_by")
        agg = plan.get("aggregate")

        if gb_field or agg:
            groups: dict = {}
            order: list = []
            WHOLE = object()
            for d in result:
                gkey = d.get(gb_field) if gb_field else WHOLE
                if gkey not in groups:
                    groups[gkey] = []
                    order.append(gkey)
                groups[gkey].append(d)

            # An ungrouped aggregate over ZERO rows still returns one row:
            # COUNT of an empty set is 0, not "no answer". A GROUPED aggregate
            # over zero rows correctly returns no groups.
            if not gb_field and not order:
                order.append(WHOLE)
                groups[WHOLE] = []

            grouped = []
            for gval in order:
                gdocs = groups[gval]
                entry: dict = {}
                if gb_field:
                    entry[gb_field] = gval
                entry["count"] = len(gdocs)
                if agg:
                    fn, af = agg
                    if fn != "count":
                        # count is the group size; the aggregate considers only
                        # rows whose target field is numeric.
                        nums = [d[af] for d in gdocs
                                if af in d and isinstance(d[af], (int, float))
                                and not isinstance(d[af], bool)]
                        if fn == "sum":
                            entry[f"sum_{af}"] = sum(nums) if nums else None
                        elif fn == "avg":
                            entry[f"avg_{af}"] = sum(nums) / len(nums) if nums else None
                        elif fn == "min":
                            entry[f"min_{af}"] = min(nums) if nums else None
                        elif fn == "max":
                            entry[f"max_{af}"] = max(nums) if nums else None
                        # `value` alias, matching the Rust engine's output.
                        entry["value"] = entry[f"{fn}_{af}"]
                    else:
                        entry["value"] = len(gdocs)
                else:
                    entry["value"] = len(gdocs)
                grouped.append(entry)

            having = plan.get("having")
            if having is not None:
                grouped = [g for g in grouped if eval_predicate(g, having)]

            if order_keys:
                grouped = _sorted(grouped, order_keys, lambda d, f: d.get(f))
            elif gb_field:
                # Deterministic default: groups sorted by key.
                #
                # NOT first-seen order. This engine draws candidates from a
                # `set`, so input row order is arbitrary and a first-seen
                # ordering would differ run to run AND differ from the Rust
                # engine, which scans in a defined order. Sorting by the key
                # gives one answer both engines can agree on. Stringified so a
                # column holding mixed types still orders instead of raising.
                grouped.sort(key=lambda d: str(d.get(gb_field)))

            return _page(grouped)

        if order_keys:
            result = _sorted(result, order_keys, lambda d, f: d.get(f))

        result = _page(result)

        return result

    # --- files (git-style, Cascade-compressed) ------------------------------
    def put_file(self, name: str, data: bytes, tier: str = "warm", client: str = "local",
                 nonce: Optional[int] = None, idem: Optional[str] = None) -> int:
        """Store a file version (Cascade-compressed, deduplicated). Returns the
        integer version index; fetch its anchorable hash via file_root(name, version)."""
        bs = self.blobs[tier]
        version = bs.put_file(name, data)
        root = bs.root(name, version)
        nonce = self._next(client) if nonce is None else nonce
        self._log_append(client, nonce, "put_file",
                         {"name": name, "tier": tier, "version": version, "root": root}, idem)
        return version

    def get_file(self, name: str, version: int = -1, tier: str = "warm") -> bytes:
        return self.blobs[tier].get_file(name, version)

    def file_root(self, name: str, version: int = -1, tier: str = "warm") -> str:
        return self.blobs[tier].root(name, version)

    def file_proof(self, name: str, chunk_index: int, version: int = -1, tier: str = "warm"):
        """Return (leaf, proof, root) proving chunk_index is part of the version."""
        recipe = self.blobs[tier].files[name]["versions"][version]
        root = self.blobs[tier].files[name]["roots"][version]
        leaf = recipe[chunk_index]
        return leaf, merkle_proof(recipe, chunk_index), root

    @staticmethod
    def verify_proof(leaf, proof, root) -> bool:
        return merkle_verify(leaf, proof, root)

    def compression_stats(self, tier: str = "warm") -> dict:
        return self.blobs[tier].stats()

    # --- integrity / determinism -------------------------------------------
    def verify(self) -> bool:
        """Verify the hash-chained op log has not been tampered with.

        In portal mode the in-memory log is a tail window, so the chain
        is re-walked by STREAMING the AOF from disk (O(1) memory) — the
        same guarantee, checked against the whole history, not the part
        that happens to be resident."""
        if self.log.windowed:
            return _pstore.stream_verify_aof(self)
        return self.log.verify()

    def rebuild(self):
        """Replay the log into fresh state — proves state is a pure function of the log."""
        if self.log.windowed:
            raise _pstore.PortalCapabilityError(
                "portal mode: rebuild() replays the FULL log, which is "
                "elided below the checkpoint watermark in this session; "
                "open with portal reads off to rebuild")
        store, relations, indexes = MVCCStore(), Relations(), Indexes()
        for (c, f, k) in self.indexes.config:
            indexes.ensure(c, f, k)
        for op in self.log.ops:
            apply_op(store, relations, indexes, op)
        return store, relations, indexes

    def verify_determinism(self) -> bool:
        store, _, _ = self.rebuild()
        return store.snapshot() == self.store.snapshot()

    @property
    def head(self) -> str:
        return self.log.head

    @property
    def seq(self) -> int:
        return len(self.log) - 1

    def tip(self, coll: Optional[str] = None) -> Optional[dict]:
        """The tip — the most recent write (head of the log) as a dict, or None if
        nothing has been written yet. With ``coll``, the latest write into that
        collection. Returned exactly as sealed in the chain (seq, hash, ts, op,
        payload, plus any causal + valid-time fields). O(1) for the global tip.

        Reference-engine parity of the Rust v2 core's Db::tip()."""
        ops = self.log.ops
        if not ops:
            return None
        if coll is None:
            return ops[-1].to_dict()
        for rec in reversed(ops):
            if rec.payload.get("coll") == coll:
                return rec.to_dict()
        if self.log.windowed:
            raise _pstore.PortalCapabilityError(
                "portal mode: no write to this collection in the loaded "
                "tail window; its last write may predate the checkpoint "
                "watermark (open with portal reads off to check)")
        return None

    def since(self, after_seq: int) -> List[dict]:
        """Changefeed: every op written AFTER ``after_seq`` (exclusive), in
        ascending seq order. Pass the seq you last saw (e.g. tip()["seq"]) to
        stream only new writes — the append-only log IS the changefeed.

        Reference-engine parity of the Rust v2 core's Db::since()."""
        if self.log.windowed and after_seq < self.log._seq_base - 1:
            raise _pstore.PortalCapabilityError(
                "portal mode: since() below the checkpoint watermark "
                "would silently omit elided ops; open with portal reads "
                "off for the full changefeed")
        return [op.to_dict() for op in self.log.ops if op.seq > after_seq]
