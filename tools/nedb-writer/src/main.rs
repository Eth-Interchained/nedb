//! nedb-writer: write CSV rows into a NEDB database through the NEDB
//! Rust core itself (`nedb_engine::db::Db::put_batch`), so the
//! database reads back through nedb-engine / OpenSalon's embedded
//! backend exactly as if the engine had written it.
//!
//! The emitter never reads existing data to decide what to write.
//! Idempotency comes from deterministic document ids: the mapping
//! declares an `id` column (OpenSalon's integer PK scheme — the
//! document `_id` is that integer's string form, exactly as
//! `opensalon/backends/nedb/identity.py` arranges) or, for tables
//! without one, `key = true` columns whose values join into the
//! `_id`. Re-running with the same input rewrites the same documents
//! with the same content: counts and contents are unchanged.
//!
//! Usage:
//!   nedb-writer --db-dir <dir> --db <name> --table <table> \
//!             --csv <file> --mapping <mapping.toml> [--batch N]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::exit;
use std::time::Instant;

use chrono::{DateTime, TimeZone, Utc};
use nedb_engine::db::Db;
use serde::Deserialize;
use serde_json::{Map, Number, Value};

// ---------------------------------------------------------------- mapping

#[derive(Debug, Deserialize)]
struct Mapping {
    #[serde(default)]
    table: Option<String>,
    columns: Vec<Column>,
}

#[derive(Debug, Deserialize)]
struct Column {
    csv: String,
    column: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    nullable: bool,
    #[serde(default)]
    key: bool,
    /// Treat an empty cell as NULL even for text columns (whose
    /// natural empty value is the empty string).
    #[serde(default)]
    empty_as_null: bool,
}

// ---------------------------------------------------------------- args

struct Args {
    db_dir: String,
    db: String,
    table: Option<String>,
    csv: String,
    mapping: String,
    batch: usize,
}

fn parse_args() -> Args {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let get = |flag: &str| -> Option<String> {
        argv.iter()
            .position(|a| a == flag)
            .and_then(|i| argv.get(i + 1).cloned())
    };
    let need = |flag: &str| -> String {
        get(flag).unwrap_or_else(|| {
            eprintln!(
                "usage: nedb-writer --db-dir <dir> --db <name> --table <table> \
                 --csv <file> --mapping <mapping.toml> [--batch N]"
            );
            eprintln!("missing required flag {flag}");
            exit(2);
        })
    };
    Args {
        db_dir: need("--db-dir"),
        db: need("--db"),
        table: get("--table"),
        csv: need("--csv"),
        mapping: need("--mapping"),
        batch: get("--batch")
            .and_then(|v| v.parse().ok())
            .unwrap_or(8192),
    }
}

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

// ---------------------------------------------------------------- main

fn main() {
    let args = parse_args();

    let mapping_text = std::fs::read_to_string(&args.mapping).unwrap_or_else(|e| {
        eprintln!("cannot read mapping {}: {e}", args.mapping);
        exit(2);
    });
    let mapping: Mapping = toml::from_str(&mapping_text).unwrap_or_else(|e| {
        eprintln!("bad mapping {}: {e}", args.mapping);
        exit(2);
    });
    let table = args
        .table
        .clone()
        .or(mapping.table.clone())
        .unwrap_or_else(|| {
            eprintln!("no table: pass --table or set table in the mapping");
            exit(2);
        });

    let id_col = mapping.columns.iter().find(|c| c.kind == "id");
    let key_cols: Vec<&Column> = mapping.columns.iter().filter(|c| c.key).collect();
    if id_col.is_none() && key_cols.is_empty() {
        eprintln!(
            "mapping must declare an `id` column or at least one key = true column \
             (writes must be deterministic to be idempotent)"
        );
        exit(2);
    }

    let db_path = PathBuf::from(&args.db_dir).join(&args.db);
    let db = Db::open(&db_path, None).unwrap_or_else(|e| {
        eprintln!("cannot open NEDB at {}: {e}", db_path.display());
        exit(1);
    });

    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&args.csv)
        .unwrap_or_else(|e| {
            eprintln!("cannot open csv {}: {e}", args.csv);
            exit(2);
        });
    let headers: Vec<String> = reader
        .headers()
        .unwrap_or_else(|e| {
            eprintln!("cannot read csv headers: {e}");
            exit(2);
        })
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
            eprintln!(
                "mapping column csv={:?} not present in csv headers {headers:?}",
                col.csv
            );
            exit(2);
        }
    }

    let started = Instant::now();
    let mut ops: Vec<(String, String, Value, Vec<String>, Option<String>, Option<String>)> =
        Vec::with_capacity(args.batch);
    let mut rows: u64 = 0;

    let flush = |db: &Db,
                 ops: &mut Vec<(String, String, Value, Vec<String>, Option<String>, Option<String>)>|
     -> Result<(), String> {
        if ops.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(ops);
        db.put_batch(batch).map_err(|e| e.to_string())?;
        Ok(())
    };

    for (lineno, record) in reader.records().enumerate() {
        let record = record.unwrap_or_else(|e| {
            eprintln!("csv line {}: {e}", lineno + 2);
            exit(1);
        });
        let mut doc = Map::new();
        let mut doc_id: Option<String> = None;
        let mut key_parts: Vec<String> = Vec::new();
        for col in &mapping.columns {
            let raw = record.get(col_index[&col.csv]).unwrap_or("");
            let value = convert(col, raw).unwrap_or_else(|e| {
                eprintln!("csv line {}: {e}", lineno + 2);
                exit(1);
            });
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
            eprintln!("csv line {}: empty document id", lineno + 2);
            exit(1);
        }
        ops.push((table.clone(), doc_id, Value::Object(doc), Vec::new(), None, None));
        rows += 1;
        if ops.len() >= args.batch {
            flush(&db, &mut ops).unwrap_or_else(|e| {
                eprintln!("write failed after {rows} rows: {e}");
                exit(1);
            });
            let secs = started.elapsed().as_secs_f64();
            eprintln!(
                "  ... {rows} rows into {table} ({:.0} rows/sec)",
                rows as f64 / secs
            );
        }
    }
    flush(&db, &mut ops).unwrap_or_else(|e| {
        eprintln!("write failed at final flush: {e}");
        exit(1);
    });
    db.flush_all();

    let secs = started.elapsed().as_secs_f64();
    println!(
        "EMIT_SUMMARY table={} rows={} seconds={:.3} rows_per_sec={:.1} db={}",
        table,
        rows,
        secs,
        rows as f64 / secs,
        db_path.display()
    );
}
