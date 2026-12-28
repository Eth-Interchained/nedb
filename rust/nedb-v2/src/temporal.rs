// SPDX-License-Identifier: BUSL-1.1

//! Candidate IDs that have held a value at or before a cutoff. A posting
//! cannot establish visibility: the executor resolves every ID through the
//! live/graveyard chain and rechecks the predicate on the visible version.
use crate::{Node, OrderedValue};
use parking_lot::{Mutex, RwLock};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

// Bound resident auxiliary state per database. The allowance includes a
// conservative charge per posting plus the key and id text. Large compound
// values decline the accelerator rather than changing their comparison.
const MAX_FIELDS: usize = 8;
const FIELD_BUDGET: usize = 4 << 20;

#[derive(Default)]
struct Postings {
    values: BTreeMap<OrderedValue, BTreeMap<String, u64>>,
    charge: usize,
}

struct Field {
    postings: Mutex<Option<Postings>>,
    building: Mutex<()>,
    complete: OnceLock<bool>,
}

impl Field {
    fn new() -> Self {
        Self {
            postings: Mutex::new(Some(Postings::default())),
            building: Mutex::new(()),
            complete: OnceLock::new(),
        }
    }

    fn record(&self, node: &Node, name: &str) -> bool {
        let mut state = self.postings.lock();
        let Some(postings) = state.as_mut() else { return false };
        let value = node.data.get(name).unwrap_or(&Value::Null);
        let text_len = match value {
            Value::String(s) => s.len(),
            Value::Array(_) => { *state = None; return false; }
            _ => 0,
        };
        let key = OrderedValue::from(value);
        let bucket = postings.values.entry(key).or_default();
        if let Some(first) = bucket.get_mut(&node.id) {
            *first = (*first).min(node.seq);
        } else {
            postings.charge = postings.charge.saturating_add(192 + text_len + node.id.len());
            if postings.charge > FIELD_BUDGET {
                *state = None;
                return false;
            }
            bucket.insert(node.id.clone(), node.seq);
        }
        true
    }
}

type Fields = HashMap<String, HashMap<String, Arc<Field>>>;

#[derive(Default)]
pub(crate) struct TemporalIndexes {
    // Untouched on live-only workloads. Installation precedes enumeration,
    // and each object write records its value before returning its hash.
    fields: OnceLock<RwLock<Fields>>,
}

pub(crate) enum Lookup<'a> {
    Values(&'a [Value]),
    Range(Bound<OrderedValue>, Bound<OrderedValue>),
}

impl TemporalIndexes {
    pub(crate) fn record(&self, node: &Node) {
        if let Some(fields) = self.fields.get() {
            if let Some(collection) = fields.read().get(&node.coll) {
                for (name, field) in collection { field.record(node, name); }
            }
        }
    }

    pub(crate) fn lookup(
        &self, coll: &str, name: &str, seq: u64, lookup: Lookup,
        build: impl FnOnce(&mut dyn FnMut(&Node) -> bool) -> anyhow::Result<()>,
    ) -> Option<Vec<String>> {
        if name.starts_with('_') { return None; }
        let fields = self.fields.get_or_init(Default::default);
        let existing = fields.read().get(coll).and_then(|c| c.get(name)).cloned();
        let field = match existing {
            Some(field) => field,
            None => {
                let mut fields = fields.write();
                if fields.values().map(HashMap::len).sum::<usize>() >= MAX_FIELDS { return None; }
                Arc::clone(fields.entry(coll.to_owned()).or_default().entry(name.to_owned())
                    .or_insert_with(|| Arc::new(Field::new())))
            }
        };
        if field.complete.get().is_none() {
            // The first reader builds the index. Concurrent readers can still
            // use the version chains instead of waiting on index I/O.
            let _build = field.building.try_lock()?;
            field.complete.get_or_init(|| {
                let ok = build(&mut |n| n.coll != coll || field.record(n, name)).is_ok();
                if !ok {
                    *field.postings.lock() = None;
                }
                ok
            });
        }
        if field.complete.get() != Some(&true) {
            return None;
        }
        let state = field.postings.lock();
        let values = &state.as_ref()?.values;
        let mut ids = BTreeSet::new();
        match lookup {
            Lookup::Values(keys) => {
                for key in keys {
                    if let Some(bucket) = values.get(&OrderedValue::from(key)) {
                        ids.extend(eligible_ids(bucket, seq));
                    }
                    // Equality equates signed zeros; the ordering distinguishes them.
                    if let Some(zero) = key.as_f64().filter(|v| *v == 0.0) {
                        if let Some(bucket) = values.get(&OrderedValue::Number(-zero)) {
                            ids.extend(eligible_ids(bucket, seq));
                        }
                    }
                }
            }
            Lookup::Range(lo, hi) => {
                // BTreeMap rejects reversed bounds and equal excluded ends.
                if let (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) = (&lo, &hi) {
                    if l > h || (l == h && (matches!(lo, Bound::Excluded(_)) || matches!(hi, Bound::Excluded(_)))) {
                        return Some(Vec::new());
                    }
                }
                for (_, bucket) in values.range((lo, hi)) {
                    ids.extend(eligible_ids(bucket, seq));
                }
            }
        }
        Some(ids.into_iter().cloned().collect())
    }
}


fn eligible_ids(bucket: &BTreeMap<String, u64>, seq: u64) -> impl Iterator<Item = &String> {
    bucket.iter().filter_map(move |(id, first)| (*first <= seq).then_some(id))
}
