//! Bulk CSV ingest, in-core: the standalone nedb-writer's discipline
//! as a first-class `Db` API (upcycling programme S1, 2026-12-01).
//!
//! The writer proved the pattern against live salon data: a mapping
//! TOML declares how each CSV column becomes a typed document field;
//! document ids are deterministic — an `id` column (the document
//! `_id` is that integer's string form) or `key = true` columns whose
//! values join into the `_id` — so re-running the same input rewrites
//! the same documents with the same content and changes nothing.
//! Rows land in chunks through [`Db::put_batch`], one batch commit
//! per chunk at consecutive seqs. The emitter never reads existing
//! data to decide what to write.
//!
//! The mapping format and the value conversions are the writer's,
//! unchanged — this module is that code with a library surface:
//! errors come back as `Err` instead of process exits. The Python
//! core carries the identical semantics in `nedb/ingest.py`.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{anyhow, Result};
use chrono::{DateTime, TimeZone, Utc};
use serde::Deserialize;
use serde_json::{Map, Number, Value};

use crate::db::Db;

// ---------------------------------------------------------------- mapping

#[derive(Debug, Deserialize)]
pub struct Mapping {
    #[serde(default)]
    pub table: Option<String>,
    pub columns: Vec<Column>,
}

#[derive(Debug, Deserialize)]
pub struct Column {
    pub csv: String,
    pub column: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub key: bool,
    /// Treat an empty cell as NULL even for text columns (whose
    /// natural empty value is the empty string).
    #[serde(default)]
    pub empty_as_null: bool,
}

/// What an ingest run wrote: the collection and the row count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestSummary {
    pub table: String,
    pub rows: u64,
}

/// The writer's default chunk size: rows per `put_batch` commit.
pub const DEFAULT_BATCH: usize = 8192;

// ---------------------------------------------------------------- values

fn py_isoformat(dt: DateTime<Utc>) -> String {
    // Python datetime.isoformat() for an aware UTC datetime:
    // "2023-01-28T22:17:01+00:00", with ".ffffff" (6 digits) only
    // when the microsecond part is non-zero. OpenSalon stores
    // datetimes as exactly this shape and compares them lexically.
    if dt.timestamp_subsec_micros() == 0 {
        dt.format("%Y-%m-%dT%H:%M:%S+00:00").to_string()
    } else {
        dt.format("%Y-%m-%dT%H:%M:%S.%6f+00:00").to_string()
    }
}

fn parse_timestamp(raw: &str) -> Result<DateTime<Utc>, String> {
    let s = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(Utc.from_utc_datetime(&ndt));
        }
    }
    Err(format!("unparseable timestamp {raw:?}"))
}

fn convert(col: &Column, raw: &str) -> Result<Value, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        // An empty cell is NULL for every type except text, whose
        // natural empty value is the empty string (Django CharField
        // blanks are stored as ""), unless the mapping overrides.
        if col.kind == "text" && !col.empty_as_null {
            return Ok(Value::String(String::new()));
        }
        if col.nullable || col.empty_as_null {
            return Ok(Value::Null);
        }
        return Err(format!("empty value for non-nullable column {}", col.column));
    }
    match col.kind.as_str() {
        "id" | "int" => trimmed
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .map_err(|_| format!("bad int {raw:?} for column {}", col.column)),
        "decimal" => {
            // Money is stored by the engine as a JSON number (the
            // SQL path parses the literal to f64); parse the decimal
            // text to f64 so the stored form matches byte-for-byte
            // what a Django write of the same Decimal produces.
            let f: f64 = trimmed
                .parse()
                .map_err(|_| format!("bad decimal {raw:?} for column {}", col.column))?;
            if !f.is_finite() {
                return Err(format!("non-finite decimal {raw:?}"));
            }
            Number::from_f64(f)
                .map(Value::Number)
                .ok_or_else(|| format!("bad decimal {raw:?}"))
        }
        "text" => Ok(Value::String(raw.to_string())),
        "bool" => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "1" | "t" => Ok(Value::Bool(true)),
            "false" | "0" | "f" => Ok(Value::Bool(false)),
            _ => Err(format!("bad bool {raw:?} for column {}", col.column)),
        },
        "timestamp" => Ok(Value::String(py_isoformat(parse_timestamp(raw)?))),
        "json" => {
            // OpenSalon stores JSONField values as the JSON *text*
            // itself (a string scalar — see backends/nedb/
            // jsonfield.py). Validate, then store verbatim.
            serde_json::from_str::<Value>(trimmed)
                .map_err(|e| format!("bad json for column {}: {e}", col.column))?;
            Ok(Value::String(trimmed.to_string()))
        }
        other => Err(format!("unknown mapping type {other:?}")),
    }
}

// ---------------------------------------------------------------- ingest

type PutOp = (String, String, Value, Vec<String>, Option<String>, Option<String>);

impl Db {
    /// Ingest a CSV file under a mapping TOML file. `table` overrides
    /// the mapping's own `table`; `batch` is the chunk size in rows
    /// per `put_batch` commit (0 selects [`DEFAULT_BATCH`]).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn ingest_csv(
        &self,
        csv_path: &Path,
        mapping_path: &Path,
        table: Option<&str>,
        batch: usize,
    ) -> Result<IngestSummary> {
        let mapping_text = std::fs::read_to_string(mapping_path)
            .map_err(|e| anyhow!("cannot read mapping {}: {e}", mapping_path.display()))?;
        let mut reader = csv::ReaderBuilder::new()
            .flexible(true)
            .from_path(csv_path)
            .map_err(|e| anyhow!("cannot open csv {}: {e}", csv_path.display()))?;
        self.ingest_csv_reader(&mut reader, &mapping_text, table, batch)
    }

    /// Ingest CSV text under mapping TOML text — the same ingest as
    /// [`Db::ingest_csv`] with both inputs already in memory.
    pub fn ingest_csv_text(
        &self,
        csv_text: &str,
        mapping_text: &str,
        table: Option<&str>,
        batch: usize,
    ) -> Result<IngestSummary> {
        let mut reader = csv::ReaderBuilder::new()
            .flexible(true)
            .from_reader(csv_text.as_bytes());
        self.ingest_csv_reader(&mut reader, mapping_text, table, batch)
    }

    fn ingest_csv_reader<R: std::io::Read>(
        &self,
        reader: &mut csv::Reader<R>,
        mapping_text: &str,
        table: Option<&str>,
        batch: usize,
    ) -> Result<IngestSummary> {
        let mapping: Mapping =
            toml::from_str(mapping_text).map_err(|e| anyhow!("bad mapping: {e}"))?;
        let table = table
            .map(str::to_string)
            .or_else(|| mapping.table.clone())
            .ok_or_else(|| anyhow!("no table: pass a table or set table in the mapping"))?;

        let id_col = mapping.columns.iter().find(|c| c.kind == "id");
        let key_cols: Vec<&Column> = mapping.columns.iter().filter(|c| c.key).collect();
        if id_col.is_none() && key_cols.is_empty() {
            return Err(anyhow!(
                "mapping must declare an `id` column or at least one key = true column \
                 (writes must be deterministic to be idempotent)"
            ));
        }

        let headers: Vec<String> = reader
            .headers()
            .map_err(|e| anyhow!("cannot read csv headers: {e}"))?
            .iter()
            .map(|h| h.to_string())
            .collect();
        let col_index: BTreeMap<String, usize> = headers
            .iter()
            .enumerate()
            .map(|(i, h)| (h.clone(), i))
            .collect();
        for col in &mapping.columns {
            if !col_index.contains_key(&col.csv) {
                return Err(anyhow!(
                    "mapping column csv={:?} not present in csv headers {headers:?}",
                    col.csv
                ));
            }
        }

        let batch = if batch == 0 { DEFAULT_BATCH } else { batch };
        let mut ops: Vec<PutOp> = Vec::with_capacity(batch);
        let mut rows: u64 = 0;

        for (lineno, record) in reader.records().enumerate() {
            let record =
                record.map_err(|e| anyhow!("csv line {}: {e}", lineno + 2))?;
            let mut doc = Map::new();
            let mut doc_id: Option<String> = None;
            let mut key_parts: Vec<String> = Vec::new();
            for col in &mapping.columns {
                let raw = record.get(col_index[&col.csv]).unwrap_or("");
                let value = convert(col, raw)
                    .map_err(|e| anyhow!("csv line {}: {e}", lineno + 2))?;
                if col.kind == "id" {
                    doc_id = Some(match &value {
                        Value::Number(n) => n.to_string(),
                        _ => unreachable!(),
                    });
                }
                if col.key {
                    key_parts.push(match &value {
                        Value::String(s) => s.clone(),
                        Value::Null => String::new(),
                        other => other.to_string(),
                    });
                }
                doc.insert(col.column.clone(), value);
            }
            let doc_id = doc_id.unwrap_or_else(|| key_parts.join(":"));
            if doc_id.is_empty() {
                return Err(anyhow!("csv line {}: empty document id", lineno + 2));
            }
            ops.push((table.clone(), doc_id, Value::Object(doc), Vec::new(), None, None));
            rows += 1;
            if ops.len() >= batch {
                self.put_batch(std::mem::take(&mut ops))?;
            }
        }
        if !ops.is_empty() {
            self.put_batch(std::mem::take(&mut ops))?;
        }
        self.flush_all();
        Ok(IngestSummary { table, rows })
    }
}
