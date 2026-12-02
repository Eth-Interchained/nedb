# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""Bulk CSV ingest, in-core — the nedb-writer's discipline for the
Python core (upcycling programme S1, 2026-12-01).

The standalone writer proved the pattern against live salon data: a
mapping TOML declares how each CSV column becomes a typed document
field; document ids are deterministic — an ``id`` column (the
document ``_id`` is that integer's string form) or ``key = true``
columns whose values join into the ``_id`` — so re-running the same
input rewrites the same documents with the same content and changes
nothing. Rows land in chunks, one transaction per chunk.

The mapping format and the value conversions are the writer's,
unchanged, and identical to the Rust core's ``ingest`` module
(``rust/nedb-v2/src/ingest.rs``): same type names, same empty-cell
rules, same timestamp shape (Python ``datetime.isoformat()`` of an
aware UTC datetime), same error conditions. Writes go through the
engine's own ``tx`` — the hash-chained op log, never around it.
"""
from __future__ import annotations

import csv
import io
import json
import math
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

__all__ = ["ingest_csv", "ingest_csv_text", "IngestError", "DEFAULT_BATCH"]

#: The writer's default chunk size: rows per transaction commit.
DEFAULT_BATCH = 8192

_INT_RE = re.compile(r"^[+-]?\d+$")
_DECIMAL_RE = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")


class IngestError(ValueError):
    """A mapping or CSV row the ingest refuses (the writer exited)."""


def _load_toml(text: str) -> dict:
    try:
        import tomllib  # Python 3.11+
    except ModuleNotFoundError:
        try:
            import tomli as tomllib  # type: ignore[no-redef]
        except ModuleNotFoundError:
            raise IngestError(
                "ingest needs a TOML parser: Python 3.11+ (tomllib) "
                "or the tomli package")
    try:
        return tomllib.loads(text)
    except Exception as e:
        raise IngestError(f"bad mapping: {e}")


def _parse_timestamp(raw: str) -> datetime:
    s = raw.strip()
    candidate = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    try:
        dt = datetime.fromisoformat(candidate)
    except ValueError:
        dt = None
    if dt is None:
        for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d %H:%M:%S.%f",
                    "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
    if dt is None:
        raise IngestError(f"unparseable timestamp {raw!r}")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _convert(col: dict, raw: str) -> Any:
    kind = col["type"]
    column = col["column"]
    trimmed = raw.strip()
    if not trimmed:
        # An empty cell is NULL for every type except text, whose
        # natural empty value is the empty string (Django CharField
        # blanks are stored as ""), unless the mapping overrides.
        if kind == "text" and not col.get("empty_as_null", False):
            return ""
        if col.get("nullable", False) or col.get("empty_as_null", False):
            return None
        raise IngestError(f"empty value for non-nullable column {column}")
    if kind in ("id", "int"):
        if not _INT_RE.match(trimmed):
            raise IngestError(f"bad int {raw!r} for column {column}")
        return int(trimmed)
    if kind == "decimal":
        # Money is stored by the engine as a JSON number; parse the
        # decimal text to float so the stored form matches what a
        # Django write of the same Decimal produces.
        if not _DECIMAL_RE.match(trimmed):
            raise IngestError(f"bad decimal {raw!r} for column {column}")
        value = float(trimmed)
        if not math.isfinite(value):
            raise IngestError(f"non-finite decimal {raw!r}")
        return value
    if kind == "text":
        return raw
    if kind == "bool":
        low = trimmed.lower()
        if low in ("true", "1", "t"):
            return True
        if low in ("false", "0", "f"):
            return False
        raise IngestError(f"bad bool {raw!r} for column {column}")
    if kind == "timestamp":
        # Python-isoformat of an aware UTC datetime — the exact
        # shape the Rust core's py_isoformat produces.
        return _parse_timestamp(raw).isoformat()
    if kind == "json":
        # JSONField values are stored as the JSON *text* itself
        # (a string scalar). Validate, then store verbatim.
        try:
            json.loads(trimmed)
        except ValueError as e:
            raise IngestError(f"bad json for column {column}: {e}")
        return trimmed
    raise IngestError(f"unknown mapping type {kind!r}")


def _key_part(value: Any) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    return json.dumps(value, separators=(",", ":"))


def _ingest_rows(db, rows: List[dict], mapping: dict,
                 table: Optional[str], batch: int) -> Dict[str, Any]:
    columns = mapping.get("columns") or []
    table = table or mapping.get("table")
    if not table:
        raise IngestError("no table: pass a table or set table in the mapping")
    if not any(c["type"] == "id" for c in columns) \
            and not any(c.get("key", False) for c in columns):
        raise IngestError(
            "mapping must declare an `id` column or at least one "
            "key = true column (writes must be deterministic to be "
            "idempotent)")
    if rows:
        headers = list(rows[0].keys())
        for col in columns:
            if col["csv"] not in rows[0]:
                raise IngestError(
                    f"mapping column csv={col['csv']!r} not present "
                    f"in csv headers {headers!r}")

    batch = batch if batch > 0 else DEFAULT_BATCH
    ops: List[dict] = []
    count = 0

    def flush() -> None:
        if ops:
            db.tx(list(ops))
            ops.clear()

    for lineno, row in enumerate(rows, start=2):
        doc: Dict[str, Any] = {}
        doc_id: Optional[str] = None
        key_parts: List[str] = []
        for col in columns:
            raw = row.get(col["csv"]) or ""
            try:
                value = _convert(col, raw)
            except IngestError as e:
                raise IngestError(f"csv line {lineno}: {e}")
            if col["type"] == "id":
                doc_id = str(value)
            if col.get("key", False):
                key_parts.append(_key_part(value))
            doc[col["column"]] = value
        if doc_id is None:
            doc_id = ":".join(key_parts)
        if not doc_id:
            raise IngestError(f"csv line {lineno}: empty document id")
        ops.append({"op": "put", "coll": table, "id": doc_id, "doc": doc})
        count += 1
        if len(ops) >= batch:
            flush()
    flush()
    return {"table": table, "rows": count}


def ingest_csv_text(db, csv_text: str, mapping_text: str,
                    table: Optional[str] = None,
                    batch: int = DEFAULT_BATCH) -> Dict[str, Any]:
    """Ingest CSV text under mapping TOML text into ``db`` (a
    :class:`nedb.NEDB`). Returns ``{"table": ..., "rows": ...}``."""
    mapping = _load_toml(mapping_text)
    reader = csv.DictReader(io.StringIO(csv_text), restval="")
    rows = list(reader)
    return _ingest_rows(db, rows, mapping, table, batch)


def ingest_csv(db, csv_path: str, mapping_path: str,
               table: Optional[str] = None,
               batch: int = DEFAULT_BATCH) -> Dict[str, Any]:
    """Ingest a CSV file under a mapping TOML file — the same ingest
    as :func:`ingest_csv_text` with both inputs read from disk."""
    with open(mapping_path, encoding="utf-8") as fh:
        mapping_text = fh.read()
    with open(csv_path, newline="", encoding="utf-8") as fh:
        csv_text = fh.read()
    return ingest_csv_text(db, csv_text, mapping_text, table=table,
                           batch=batch)
