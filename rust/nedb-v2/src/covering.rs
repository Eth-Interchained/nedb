// SPDX-License-Identifier: BUSL-1.1

//! Versioned column projections used by grouped primary-key joins. The journal
//! follows ID pointer publication, not object creation: failed writes can leave
//! authentic objects that never became visible.
use crate::db::Db;
use crate::sqlselect::{Expr, JoinKind, Select, TableRef};
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(not(target_arch = "wasm32"))]
use rayon::prelude::*;
#[cfg(target_arch = "wasm32")]
use crate::rayon_compat::prelude::*;

const MAX_TABLES: usize = 4;
// Share the same total resident allowance across uneven fact and dimension
// relations. A large fact table can use space left idle by small dimensions.
const MAX_BYTES: usize = 16 << 20;
const JOURNAL_EVENTS: usize = 256;

#[derive(Default)]
struct Journal {
    version: u64,
    events: VecDeque<String>,
}

impl Journal {
    fn advance(&mut self, id: &str) {
        self.version += 1;
        if id.len() > 1024 {
            self.events.clear();
            return;
        }
        if self.events.len() == JOURNAL_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(id.to_owned());
    }
}

#[derive(Default)]
pub(crate) struct PointerWatches(RwLock<HashMap<String, Arc<Mutex<Journal>>>>);

impl PointerWatches {
    fn watch(&self, coll: &str) -> Option<Arc<Mutex<Journal>>> {
        if let Some(j) = self.0.read().get(coll) {
            return Some(Arc::clone(j));
        }
        let mut watches = self.0.write();
        if watches.len() >= MAX_TABLES && !watches.contains_key(coll) { return None; }
        Some(Arc::clone(watches.entry(coll.into()).or_default()))
    }

    pub(crate) fn publish<T>(&self, coll: &str, id: &str,
                             publish: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
        // Registration waits for in-flight publications that started before
        // the watch. Once subscribed, the mutation and its event share an order.
        let watches = self.0.read();
        let Some(watch) = watches.get(coll) else { return publish() };
        let mut journal = watch.lock();
        let result = publish();
        if result.is_ok() {
            journal.advance(id);
        } else {
            journal.version += 1;
            journal.events.clear();
        }
        result
    }
}

struct Version {
    seq: u64,
    cells: Box<[Value]>,
}

#[derive(Default)]
struct Row {
    live: Vec<Version>,
    // Each closed era ends at its tombstone sequence (exclusive).
    grave: Vec<(u64, Vec<Version>)>,
    bytes: usize,
}

impl Row {
    fn versions(&self) -> impl Iterator<Item = &Version> {
        self.live.iter().chain(self.grave.iter().flat_map(|(_, era)| era))
    }

    fn at(&self, seq: Option<u64>) -> Option<&[Value]> {
        let Some(seq) = seq else { return self.live.last().map(|v| v.cells.as_ref()); };
        let newest = |chain: &[Version]| chain.partition_point(|v| v.seq <= seq).checked_sub(1);
        if let Some(i) = newest(&self.live) { return Some(&self.live[i].cells); }
        let i = self.grave.partition_point(|(end, _)| *end <= seq);
        let (_, era) = self.grave.get(i)?;
        Some(&era[newest(era)?].cells)
    }
}

fn reserve(budget: &AtomicUsize, bytes: usize) -> Option<()> {
    budget.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(bytes)).ok()?;
    Some(())
}

fn chain(db: &Db, coll: &str, id: &str, mut head: Option<String>,
         fields: &[String], bytes: &mut usize, budget: &AtomicUsize) -> Option<Vec<Version>> {
    let mut versions = Vec::new();
    let mut newer = None;
    while let Some(hash) = head {
        let node = db.objects.read(&hash).ok()?;
        if node.coll != coll || node.id != id || newer.is_some_and(|n| n <= node.seq) { return None; }
        let mut cells = Vec::with_capacity(fields.len());
        let mut cost = 128 + 64 * fields.len();
        for field in fields {
            let value = node.data.get(field).unwrap_or(&Value::Null);
            match value {
                Value::String(s) => cost += s.len(),
                Value::Array(_) | Value::Object(_) => return None,
                _ => {}
            }
            cells.push(value);
        }
        reserve(budget, cost)?;
        *bytes += cost;
        let cells = cells.into_iter().cloned().collect();
        versions.push(Version { seq: node.seq, cells });
        newer = Some(node.seq);
        head = node.prev;
    }
    versions.reverse();
    Some(versions)
}

type Heads = (Option<String>, Option<String>);

fn load_row(db: &Db, coll: &str, id: &str, live: Option<String>, mut deleted: Option<String>,
            fields: &[String], budget: &AtomicUsize) -> Option<Row> {
    let mut bytes = 224 + id.len();
    reserve(budget, bytes)?;
    let live = chain(db, coll, id, live, fields, &mut bytes, budget)?;
    let mut grave = Vec::new();
    let mut newer = None;
    while let Some(hash) = deleted {
        let tomb = db.objects.read(&hash).ok()?;
        if tomb.coll != coll || tomb.data.get("_deleted")?.as_str()? != id
            || newer.is_some_and(|n| n <= tomb.seq) { return None; }
        newer = Some(tomb.seq);
        deleted = match tomb.data.get("_previous_tombstone") {
            Some(value) => Some(value.as_str()?.to_owned()),
            None => None,
        };
        reserve(budget, 96)?;
        bytes += 96;
        grave.push((tomb.seq, chain(db, coll, id, tomb.prev, fields, &mut bytes, budget)?));
    }
    grave.reverse();
    Some(Row { live, grave, bytes })
}

struct Table {
    coll: String,
    fields: Vec<String>,
    filter_column: Option<usize>,
    // An ID can be a candidate for more than one historical value. Visibility
    // and the predicate are always checked again at the query's own cutoff.
    by_value: BTreeMap<String, BTreeSet<String>>,
    live: Arc<Mutex<Journal>>,
    grave: Arc<Mutex<Journal>>,
    stamp: Option<(u64, u64)>,
    rows: BTreeMap<String, Row>,
    bytes: usize,
    disabled: bool,
}

impl Table {
    fn current(&self) -> (u64, u64) {
        (self.live.lock().version, self.grave.lock().version)
    }

    fn delta(watch: &Mutex<Journal>, since: u64) -> Option<Vec<String>> {
        let journal = watch.lock();
        let count = usize::try_from(journal.version.checked_sub(since)?).ok()?;
        let start = journal.events.len().checked_sub(count)?;
        Some(journal.events.range(start..).cloned().collect())
    }

    fn remove_row(&mut self, id: &str) {
        if let Some(row) = self.rows.remove(id) {
            self.bytes -= row.bytes;
            if let Some(i) = self.filter_column {
                for version in row.versions() {
                    if let Some(term) = version.cells[i].as_str() {
                        if let Some(ids) = self.by_value.get_mut(term) {
                            ids.remove(id);
                            if ids.is_empty() { self.by_value.remove(term); }
                        }
                    }
                }
            }
        }
    }

    fn refresh(&mut self, db: &Db, allowance: usize) -> Option<()> {
        if self.disabled { return None; }
        let stamp = self.current();
        if self.stamp == Some(stamp) { return Some(()); }
        let changes = self.stamp.and_then(|(live, grave)| {
            Some((Self::delta(&self.live, live)?, Self::delta(&self.grave, grave)?))
        });
        // Discard the validity stamp before touching any cached cells. A race
        // or read error then forces a full rebuild before the next use.
        self.stamp = None;
        let mut heads = BTreeMap::<String, Heads>::new();
        if let Some((live, grave)) = changes {
            for id in live.into_iter().chain(grave).collect::<BTreeSet<_>>() {
                // Read both authoritative pointers. A delete changes both
                // indexes and recreating an ID may start a separate live era.
                let pair = (db.id_index.published_pointer(&self.coll, &id).ok()?,
                            db.del_index.published_pointer(&self.coll, &id).ok()?);
                heads.insert(id, pair);
            }
        } else {
            self.rows.clear();
            self.by_value.clear();
            self.bytes = 0;
            let Ok(live) = db.id_index.cover_snapshot(&self.coll) else { return self.decline() };
            for (id, hash) in live {
                heads.entry(id).or_default().0 = Some(hash);
            }
            let Ok(grave) = db.del_index.cover_snapshot(&self.coll) else { return self.decline() };
            for (id, hash) in grave {
                heads.entry(id).or_default().1 = Some(hash);
            }
        }
        for id in heads.keys() { self.remove_row(id); }
        let heads: Vec<_> = heads.into_iter().filter(|(_, (l, d))| l.is_some() || d.is_some()).collect();
        let available = allowance.checked_sub(self.bytes)?;
        let minimum: usize = heads.iter().map(|(id, (live, _))| {
            224 + id.len() + if live.is_some() { 128 + 64 * self.fields.len() } else { 0 }
        }).sum();
        if minimum > available { return self.decline(); }
        let budget = AtomicUsize::new(available);
        let load = |(id, (live, grave)): &(String, Heads)| {
            load_row(db, &self.coll, id, live.clone(), grave.clone(), &self.fields, &budget)
        };
        // Only independent document histories fan out. A single history is
        // read newest-to-oldest. Collection ordering and publication are serial.
        let rows: Option<Vec<_>> = if heads.len() >= 64 {
            heads.par_iter().map(load).collect()
        } else {
            heads.iter().map(load).collect()
        };
        let Some(rows) = rows else { return self.decline() };
        for ((id, _), mut row) in heads.into_iter().zip(rows) {
            let mut posting_bytes = 0;
            if let Some(i) = self.filter_column {
                for version in row.versions() {
                    let cell = &version.cells[i];
                    if cell.is_null() { continue; }
                    let Some(term) = cell.as_str() else { return self.decline() };
                    let ids = self.by_value.entry(term.to_owned()).or_default();
                    if ids.insert(id.clone()) {
                        posting_bytes += 160 + term.len() + id.len();
                        if self.bytes + row.bytes + posting_bytes > allowance { return self.decline(); }
                    }
                }
            }
            row.bytes += posting_bytes;
            self.bytes += row.bytes;
            if self.bytes > allowance { return self.decline(); }
            self.rows.insert(id, row);
        }
        if self.current() != stamp { return None; }
        self.stamp = Some(stamp);
        Some(())
    }

    fn decline(&mut self) -> Option<()> {
        self.disabled = true;
        self.rows.clear();
        self.by_value.clear();
        self.bytes = 0;
        None
    }
}

#[derive(Default)]
pub(crate) struct Projections(RwLock<Vec<Table>>);

impl Projections {
    fn position(tables: &[Table], coll: &str, fields: &[String], filter: Option<usize>) -> Option<usize> {
        tables.iter().position(|t| t.coll == coll && t.fields == fields && t.filter_column == filter)
    }

    fn prepare(tables: &mut Vec<Table>, db: &Db, coll: &str, fields: &[String], filter: Option<usize>) -> Option<()> {
        let i = match Self::position(tables, coll, fields, filter) {
            Some(i) => i,
            None => {
                if tables.len() >= MAX_TABLES { return None; }
                tables.push(Table {
                    coll: coll.into(), fields: fields.to_vec(), filter_column: filter, by_value: BTreeMap::new(), rows: BTreeMap::new(), bytes: 0,
                    live: db.id_index.watches.watch(coll)?, grave: db.del_index.watches.watch(coll)?,
                    stamp: None, disabled: false,
                });
                tables.len() - 1
            }
        };
        let occupied: usize = tables.iter().enumerate().filter(|(j, _)| *j != i)
            .map(|(_, table)| table.bytes).sum();
        tables[i].refresh(db, MAX_BYTES.checked_sub(occupied)?)
    }
}

pub(crate) struct GroupResult {
    pub columns: [String; 2],
    pub rows: Vec<Value>,
    pub facts: usize,
    pub dimensions: usize,
    pub matched: usize,
}

fn plain(t: &TableRef) -> bool {
    t.sub.is_none() && t.args.is_none() && t.col_aliases.is_empty() && !t.lateral
        && t.valid_as_of.is_none() && t.search.is_none() && t.trace.is_none() && t.traverse.is_none()
        && !t.name.contains('.') && !t.name.starts_with("pg_") && !crate::pgcatalog::is_catalog(&t.name)
}

fn column<'a>(expr: &'a Expr, binding: &str) -> Option<&'a str> {
    if let Expr::Column { qual: Some(q), name } = expr {
        if q.eq_ignore_ascii_case(binding) { return Some(name); }
    }
    None
}

fn data_column<'a>(expr: &'a Expr, binding: &str) -> Option<&'a str> {
    column(expr, binding).filter(|s| !s.starts_with('_') && *s != "id")
}

/// Fuse an inner primary-key join, optional fact-side equality, and grouped
/// reduction. All other clauses and dynamic value types retain normal execution.
pub(crate) fn grouped_join(db: &Db, sel: &Select, times: &HashMap<String, u64>) -> Option<GroupResult> {
    if !db.can_cover() || sel.distinct || sel.having.is_some() || !sel.order_by.is_empty()
        || sel.limit.is_some() || sel.offset.is_some() || !sel.set_ops.is_empty() { return None; }
    let fact = sel.from.as_ref()?;
    let [join] = sel.joins.as_slice() else { return None };
    let dim = &join.table;
    if join.kind != JoinKind::Inner || !plain(fact) || !plain(dim) || fact.as_of.is_none()
        || fact.name.eq_ignore_ascii_case(&dim.name) { return None; }
    let (fb, dbind) = (fact.binding(), dim.binding());
    if fb.eq_ignore_ascii_case(&dbind) { return None; }
    let Expr::Binary { op, left, right } = join.on.as_ref()? else { return None };
    if op != "=" { return None; }
    let fk = if column(left, &dbind) == Some("_id") { data_column(right, &fb)? }
        else if column(right, &dbind) == Some("_id") { data_column(left, &fb)? }
        else { return None };
    let [group] = sel.group_by.as_slice() else { return None };
    let [group_item, agg_item] = sel.items.as_slice() else { return None };
    if group_item.expr != *group { return None; }
    let group_field = data_column(group, &dbind)?;
    let Expr::Agg { name, args, distinct: false, order_by } = &agg_item.expr else { return None };
    if !order_by.is_empty() { return None; }
    let mut fields = vec![fk.to_owned()];
    match (name.as_str(), args.as_slice()) {
        ("sum" | "avg", [arg]) => fields.push(data_column(arg, &fb)?.to_owned()),
        ("count", [Expr::Star]) => {}
        _ => return None,
    }
    let filter = if let Some(Expr::Binary { op, left, right }) = &sel.where_ {
        if op != "=" { return None; }
        let Expr::Literal(Value::String(literal)) = right.as_ref() else { return None };
        fields.push(data_column(left, &fb)?.to_owned());
        Some((fields.len() - 1, literal.as_str()))
    } else if sel.where_.is_none() { None } else { return None };
    let dim_fields = [group_field.to_owned()];
    let names = [group_item.alias.clone().unwrap_or_else(|| group_field.into()),
                 agg_item.alias.clone().unwrap_or_else(|| name.clone())];
    if names[0] == names[1] { return None; }
    let fact_seq = *times.get(&fact.name.to_ascii_lowercase())?;
    let dim_seq = times.get(&dim.name.to_ascii_lowercase()).copied();
    let cache = &db.projections.0;
    let filter_column = filter.map(|(i, _)| i);
    let ready = |tables: &[Table], coll, columns: &[String], predicate| -> Option<usize> {
        let i = Projections::position(tables, coll, columns, predicate)?;
        let t = &tables[i];
        (t.stamp == Some(t.current())).then_some(i)
    };
    {
        let tables = cache.try_read()?;
        if ready(&tables, &fact.name, &fields, filter_column).is_none() || ready(&tables, &dim.name, &dim_fields, None).is_none() {
            drop(tables);
            let mut tables = cache.try_write()?;
            Projections::prepare(&mut tables, db, &fact.name, &fields, filter_column)?;
            Projections::prepare(&mut tables, db, &dim.name, &dim_fields, None)?;
        }
    }
    let tables = cache.try_read()?;
    let facts = &tables[ready(&tables, &fact.name, &fields, filter_column)?];
    let dims = &tables[ready(&tables, &dim.name, &dim_fields, None)?];
    if facts.rows.is_empty() || dims.rows.is_empty() { return None; }
    // First-seen group order is observable. Historical scans visit IDs in
    // key order; a lookup map finds buckets while a vector retains that order.
    let mut buckets: HashMap<Option<&str>, usize> = HashMap::new();
    let mut groups = Vec::<(Option<&str>, f64, usize)>::new();
    let mut scanned = 0;
    let mut matched = 0;
    let candidates: Box<dyn Iterator<Item = &Row> + '_> = match filter {
        Some((_, term)) => Box::new(facts.by_value.get(term).into_iter().flatten()
            .filter_map(|id| facts.rows.get(id))),
        None => Box::new(facts.rows.values()),
    };
    for row in candidates {
        let Some(cells) = row.at(Some(fact_seq)) else { continue };
        scanned += 1;
        if let Some((i, literal)) = filter {
            if cells[i].is_null() { continue; }
            if cells[i].as_str()? != literal { continue; }
        }
        if cells[0].is_null() { continue; }
        let id = cells[0].as_str()?;
        let Some(dim) = dims.rows.get(id).and_then(|r| r.at(dim_seq)) else { continue };
        let key = if dim[0].is_null() { None } else { Some(dim[0].as_str()?) };
        matched += 1;
        let i = *buckets.entry(key).or_insert_with(|| {
            groups.push((key, -0.0, 0)); groups.len() - 1
        });
        if name == "count" {
            groups[i].2 += 1;
        } else if let Some(v) = crate::sqlselect::num(&cells[1]) {
            groups[i].1 += v;
            groups[i].2 += 1;
        }
    }
    if !db.can_cover() || facts.stamp != Some(facts.current()) || dims.stamp != Some(dims.current()) {
        return None;
    }
    if groups.is_empty() { return None; } // preserve empty-result column inference
    let rows = groups.into_iter().map(|(key, sum, count)| {
        let value = match (name.as_str(), count) {
            ("count", _) => crate::sqlselect::from_f64(count as f64),
            (_, 0) => Value::Null,
            ("avg", _) => crate::sqlselect::from_f64(sum / count as f64),
            _ => crate::sqlselect::from_f64(sum),
        };
        let mut row = Map::new();
        row.insert(names[0].clone(), Value::from(key));
        row.insert(names[1].clone(), value);
        Value::Object(row)
    }).collect();
    Some(GroupResult { columns: names, rows, facts: scanned, dimensions: dims.rows.len(), matched })
}
