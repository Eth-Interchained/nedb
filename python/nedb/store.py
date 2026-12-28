# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""
nedb.store — MVCC versioned key/value store with time-travel.

Each key maps to an ascending list of (seq, value) versions. Reads at HEAD return
the newest version; reads `as_of=N` return the newest version with seq <= N. This
gives snapshot isolation (readers never block writers) and time-travel for free,
because the version history IS the operation log's effect, replayed.
"""
from __future__ import annotations

import bisect
import math
from threading import RLock
from typing import Any, Dict, List, Optional, Tuple

TOMB = object()  # tombstone marker for deletes


class _ValueHistory:
    """First sequence per (field value, key). Resolution still uses the MVCC chain."""

    def __init__(self):
        self.first = {}
        self.ordered = {}
        self.charge = 0

    def record(self, key, seq, value):
        if not isinstance(value, (str, int, float, type(None))):
            return False
        if isinstance(value, float) and math.isnan(value):
            return False
        bucket = self.first.get(value)
        if bucket is None:
            bucket = self.first[value] = {}
            self.ordered.clear()
        if key not in bucket:
            self.charge += 256 + 4 * (len(key) + (len(value) if isinstance(value, str) else 0))
            if self.charge > 4 * 1024 * 1024:
                return False
            bucket[key] = seq
        return True

    def candidates(self, operator, value, seq):
        if operator == "=":
            values = (value,)
        else:
            # Python compares text to text and numbers to numbers. A bool
            # shares its numeric bucket with 0 or 1, as in query.cmp.
            domain = str if isinstance(value, str) else (int, float)
            if not isinstance(value, domain):
                return None
            if domain not in self.ordered:
                self.ordered[domain] = sorted(v for v in self.first if isinstance(v, domain))
            ordered = self.ordered[domain]
            split = bisect.bisect_left if operator in ("<", ">=") else bisect.bisect_right
            pos = split(ordered, value)
            values = ordered[:pos] if operator in ("<", "<=") else ordered[pos:]
        return {key for v in values for key, first in self.first.get(v, {}).items() if first <= seq}


class MVCCStore:
    def __init__(self) -> None:
        self._history_lock = RLock()
        self._historical = {}
        self._v: Dict[str, List[Tuple[int, Any]]] = {}
        self._seqs: Dict[str, List[int]] = {}  # parallel seq list for bisect

    def historical_candidates(self, coll, field, operator, value, seq):
        if not isinstance(value, (str, int, float, type(None))):
            return None
        with self._history_lock:
            fields = self._historical.get(coll, {})
            if field not in fields:
                if sum(len(group) for group in self._historical.values()) >= 8:
                    return None
                index = _ValueHistory()
                self._historical[coll] = fields
                fields[field] = index
                prefix = coll + ":"
                for key, chain in self._v.items():
                    if key.startswith(prefix):
                        for version, doc in chain:
                            if doc is not TOMB and not index.record(key, version, doc.get(field)):
                                fields[field] = None
                                return None
            index = fields[field]
            return index.candidates(operator, value, seq) if index is not None else None

    def put(self, key: str, value: Any, seq: int) -> None:
        with self._history_lock:
            fields = self._historical.get(key.partition(":")[0], {})
            for field in fields:
                index = fields[field]
                if index is not None and not index.record(key, seq, value.get(field)):
                    fields[field] = None
            self._v.setdefault(key, []).append((seq, value))
            self._seqs.setdefault(key, []).append(seq)

    def delete(self, key: str, seq: int) -> None:
        with self._history_lock:
            self._v.setdefault(key, []).append((seq, TOMB))
            self._seqs.setdefault(key, []).append(seq)

    def get(self, key: str, as_of: Optional[int] = None) -> Optional[Any]:
        chain = self._v.get(key)
        if not chain:
            return None
        if as_of is None:
            _, val = chain[-1]
        else:
            i = bisect.bisect_right(self._seqs[key], as_of) - 1
            if i < 0:
                return None
            _, val = chain[i]
        return None if val is TOMB else val

    def last_seq(self, key: str) -> Optional[int]:
        """Seq of the most recent op that touched this key (including a
        delete's tombstone), or None if the key has never been written.

        This is the version anchor for compare-and-set (`if_seq`): a CAS
        taken against version N correctly fails after ANY later write or
        delete, because that op advanced the key's last_seq past N."""
        seqs = self._seqs.get(key)
        return seqs[-1] if seqs else None

    def keys(self, prefix: str = "", as_of: Optional[int] = None) -> List[str]:
        # Lock-free read: take an atomic snapshot of the key set, then resolve
        # versions by `as_of`. Under the concurrent Sequencer a single committer
        # thread may add a NEW key while we snapshot; CPython raises RuntimeError
        # ("dict changed size during iteration") only during construction, so we
        # retry the snapshot (collisions are microsecond-rare). Reading the per-key
        # version chain itself is always safe — chains are append-only.
        snap: List[str]
        for _ in range(128):
            try:
                snap = list(self._v.keys())
                break
            except RuntimeError:
                continue
        else:
            snap = list(self._v.keys())
        out = []
        for k in snap:
            if prefix and not k.startswith(prefix):
                continue
            if self.get(k, as_of) is not None:
                out.append(k)
        return out

    def snapshot(self, prefix: str = "", as_of: Optional[int] = None) -> Dict[str, Any]:
        return {k: self.get(k, as_of) for k in self.keys(prefix, as_of)}
