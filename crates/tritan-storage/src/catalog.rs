//! The catalog: tables (typed field lists) and series (a table plus a tag set).
//!
//! Changes are WAL records; a checkpoint writes a full snapshot, `catalog-NNNNNNNN.cat`,
//! published by the manifest.
//!
//! ```text
//! snapshot: magic "TRCT", version u16 (1), precision u8, n_tables u32, tables,
//!           n_series u64, series, CRC32C u32 of every preceding byte
//! table:    name str, n_fields u16, fields: name str, type u8
//! series:   id u64, table u32, n_tags u16, tags: key str, value str
//! ```

use crate::record::{Reader, put_str, put_u16, put_u32, put_u64};
use crate::{ColumnType, Error, Precision, Result, SeriesId, TableId};
use std::collections::HashMap;

const MAGIC: [u8; 4] = *b"TRCT";
const VERSION: u16 = 1;

/// A field of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDef {
    /// Field name, unique within the table.
    pub name: String,
    /// Value type.
    pub column_type: ColumnType,
}

/// A table: a name and its fields. A field's id is its position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDef {
    /// Table name, unique.
    pub name: String,
    /// Fields in id order.
    pub fields: Vec<FieldDef>,
}

/// A series: one table and one tag set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesDef {
    /// Series id.
    pub id: SeriesId,
    /// Table id.
    pub table: TableId,
    /// Tags sorted by key; keys are unique.
    pub tags: Vec<(String, String)>,
}

fn type_from_u8(b: u8) -> Result<ColumnType> {
    Ok(match b {
        1 => ColumnType::F64,
        2 => ColumnType::I64,
        3 => ColumnType::Bool,
        4 => ColumnType::Str,
        5 => ColumnType::Histogram,
        _ => return Err(Error::Corrupt("unknown column type".into())),
    })
}

impl TableDef {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_str(out, &self.name);
        self.encode_fields(out);
    }

    pub(crate) fn encode_fields(&self, out: &mut Vec<u8>) {
        put_u16(out, self.fields.len() as u16);
        for f in &self.fields {
            put_str(out, &f.name);
            out.push(f.column_type as u8);
        }
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<TableDef> {
        let name = r.str()?;
        let fields = TableDef::decode_fields(r)?;
        Ok(TableDef { name, fields })
    }

    pub(crate) fn decode_fields(r: &mut Reader<'_>) -> Result<Vec<FieldDef>> {
        let n = r.u16()?;
        let mut fields = Vec::with_capacity(usize::from(n).min(r.remaining()));
        for _ in 0..n {
            fields.push(FieldDef {
                name: r.str()?,
                column_type: type_from_u8(r.u8()?)?,
            });
        }
        Ok(fields)
    }
}

impl SeriesDef {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.id);
        put_u32(out, self.table);
        put_u16(out, self.tags.len() as u16);
        for (k, v) in &self.tags {
            put_str(out, k);
            put_str(out, v);
        }
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<SeriesDef> {
        let id = r.u64()?;
        let table = r.u32()?;
        let n = r.u16()?;
        let mut tags = Vec::with_capacity(usize::from(n).min(r.remaining()));
        for _ in 0..n {
            tags.push((r.str()?, r.str()?));
        }
        Ok(SeriesDef { id, table, tags })
    }
}

/// Sorts tags by key and checks them: keys non-empty and unique, at most `u16::MAX` tags.
pub(crate) fn normalize_tags(tags: &[(&str, &str)]) -> Result<Vec<(String, String)>> {
    let mut t: Vec<(String, String)> = tags
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    t.sort();
    check_tags(&t)?;
    Ok(t)
}

fn check_tags(t: &[(String, String)]) -> Result<()> {
    if t.len() > usize::from(u16::MAX) {
        return Err(Error::Invalid("too many tags".into()));
    }
    if t.iter().any(|(k, _)| k.is_empty()) {
        return Err(Error::Invalid("empty tag key".into()));
    }
    if t.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(Error::Invalid("duplicate tag key".into()));
    }
    Ok(())
}

/// A predicate on a series' tags, for [`crate::Db::find_series`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TagFilter {
    /// The tag `key` has this value.
    Eq(String, String),
    /// The tag `key` has one of these values.
    In(String, Vec<String>),
    /// The tag `key` is absent or has another value.
    Ne(String, String),
}

/// Tables and series, with postings: per table and per tag `(key, value)`, the sorted ids of
/// the series that have it (series ids only grow, so appending keeps them sorted).
#[derive(Debug, Clone)]
pub(crate) struct Catalog {
    pub(crate) precision: Precision,
    tables: Vec<TableDef>,
    by_name: HashMap<String, TableId>,
    series: Vec<SeriesDef>,
    by_key: HashMap<(TableId, Vec<(String, String)>), SeriesId>,
    by_table: Vec<Vec<SeriesId>>,
    postings: HashMap<(TableId, String, String), Vec<SeriesId>>,
}

/// Sorted intersection.
fn intersect(a: &[SeriesId], b: &[SeriesId]) -> Vec<SeriesId> {
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                (i, j) = (i + 1, j + 1);
            }
        }
    }
    out
}

impl Catalog {
    pub(crate) fn new(precision: Precision) -> Self {
        Catalog {
            precision,
            tables: Vec::new(),
            by_name: HashMap::new(),
            series: Vec::new(),
            by_key: HashMap::new(),
            by_table: Vec::new(),
            postings: HashMap::new(),
        }
    }

    /// The series of `table` matching every filter, in id order.
    pub(crate) fn find(&self, table: TableId, filters: &[TagFilter]) -> Vec<SeriesId> {
        let empty = Vec::new();
        let all = self.by_table.get(table as usize).unwrap_or(&empty);
        let posting = |k: &String, v: &String| {
            self.postings
                .get(&(table, k.clone(), v.clone()))
                .map_or(&[][..], Vec::as_slice)
        };
        let mut out: Option<Vec<SeriesId>> = None;
        // Equalities first: they are usually the most selective.
        let mut order: Vec<&TagFilter> = filters.iter().collect();
        order.sort_by_key(|f| match f {
            TagFilter::Eq(..) => 0,
            TagFilter::In(..) => 1,
            TagFilter::Ne(..) => 2,
        });
        for f in order {
            let cur = out.as_deref().unwrap_or(all);
            let next = match f {
                TagFilter::Eq(k, v) => intersect(cur, posting(k, v)),
                TagFilter::In(k, vs) => {
                    let mut any: Vec<SeriesId> = vs
                        .iter()
                        .flat_map(|v| posting(k, v).iter().copied())
                        .collect();
                    any.sort_unstable();
                    any.dedup();
                    intersect(cur, &any)
                }
                TagFilter::Ne(k, v) => {
                    let p = posting(k, v);
                    cur.iter()
                        .copied()
                        .filter(|id| p.binary_search(id).is_err())
                        .collect()
                }
            };
            out = Some(next);
        }
        out.unwrap_or_else(|| all.clone())
    }

    pub(crate) fn tables(&self) -> &[TableDef] {
        &self.tables
    }

    pub(crate) fn table(&self, id: TableId) -> Option<&TableDef> {
        self.tables.get(id as usize)
    }

    pub(crate) fn table_id(&self, name: &str) -> Option<TableId> {
        self.by_name.get(name).copied()
    }

    pub(crate) fn series(&self, id: SeriesId) -> Option<&SeriesDef> {
        usize::try_from(id).ok().and_then(|i| self.series.get(i))
    }

    pub(crate) fn series_id(&self, table: TableId, tags: &[(String, String)]) -> Option<SeriesId> {
        self.by_key.get(&(table, tags.to_vec())).copied()
    }

    pub(crate) fn n_series(&self) -> u64 {
        self.series.len() as u64
    }

    pub(crate) fn n_tables(&self) -> u32 {
        self.tables.len() as u32
    }

    /// Fields of the table of `series`.
    pub(crate) fn fields_of(&self, series: SeriesId) -> Option<&[FieldDef]> {
        let s = self.series(series)?;
        Some(&self.tables[s.table as usize].fields)
    }

    /// Checks a table definition (used both for new tables and for replayed ones).
    pub(crate) fn check_table(&self, t: &TableDef) -> Result<()> {
        if t.name.is_empty() {
            return Err(Error::Invalid("empty table name".into()));
        }
        if self.by_name.contains_key(&t.name) {
            return Err(Error::Invalid(format!("table {:?} exists", t.name)));
        }
        check_fields(t)
    }

    /// The table with `fields` appended, checked.
    pub(crate) fn with_fields(&self, table: TableId, fields: &[FieldDef]) -> Result<TableDef> {
        let mut t = self
            .table(table)
            .ok_or_else(|| Error::Invalid(format!("no table {table}")))?
            .clone();
        t.fields.extend_from_slice(fields);
        check_fields(&t)?;
        Ok(t)
    }

    /// Appends fields to a table (new field ids follow the existing ones).
    pub(crate) fn add_fields(&mut self, table: TableId, fields: &[FieldDef]) -> Result<()> {
        let t = self.with_fields(table, fields)?;
        self.tables[table as usize] = t;
        Ok(())
    }
}

/// Field names non-empty and unique, at most `u16::MAX` fields.
fn check_fields(t: &TableDef) -> Result<()> {
    if t.fields.len() > usize::from(u16::MAX) {
        return Err(Error::Invalid("too many fields".into()));
    }
    let mut names: Vec<&str> = t.fields.iter().map(|f| f.name.as_str()).collect();
    names.sort_unstable();
    if names.iter().any(|n| n.is_empty()) || names.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error::Invalid(
            "field names must be non-empty and unique".into(),
        ));
    }
    Ok(())
}

impl Catalog {
    pub(crate) fn add_table(&mut self, t: TableDef) -> Result<TableId> {
        self.check_table(&t)?;
        let id = self.tables.len() as TableId;
        self.by_name.insert(t.name.clone(), id);
        self.tables.push(t);
        self.by_table.push(Vec::new());
        Ok(id)
    }

    /// The series of a table, in id order.
    pub(crate) fn series_of(&self, table: TableId) -> &[SeriesId] {
        self.by_table.get(table as usize).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn add_series(&mut self, s: SeriesDef) -> Result<()> {
        if s.id != self.n_series() || self.table(s.table).is_none() {
            return Err(Error::Corrupt("series id or table out of sequence".into()));
        }
        check_tags(&s.tags)?;
        let key = (s.table, s.tags.clone());
        if self.by_key.contains_key(&key) {
            return Err(Error::Corrupt("duplicate series".into()));
        }
        self.by_key.insert(key, s.id);
        self.by_table[s.table as usize].push(s.id);
        for (k, v) in &s.tags {
            self.postings
                .entry((s.table, k.clone(), v.clone()))
                .or_default()
                .push(s.id);
        }
        self.series.push(s);
        Ok(())
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MAGIC);
        put_u16(&mut out, VERSION);
        out.push(match self.precision {
            Precision::Seconds => 0,
            Precision::Millis => 1,
            Precision::Micros => 2,
            Precision::Nanos => 3,
        });
        put_u32(&mut out, self.tables.len() as u32);
        for t in &self.tables {
            t.encode(&mut out);
        }
        put_u64(&mut out, self.series.len() as u64);
        for s in &self.series {
            s.encode(&mut out);
        }
        let crc = tritan_format::crc32c(&out);
        put_u32(&mut out, crc);
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Catalog> {
        let corrupt = |why: &str| Error::Corrupt(format!("catalog: {why}"));
        if bytes.len() < 4 {
            return Err(corrupt("too short"));
        }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if tritan_format::crc32c(body).to_le_bytes() != crc {
            return Err(corrupt("CRC mismatch"));
        }
        let mut r = Reader::new(body);
        if r.take(4)? != MAGIC || r.u16()? != VERSION {
            return Err(corrupt("bad magic or version"));
        }
        let precision = match r.u8()? {
            0 => Precision::Seconds,
            1 => Precision::Millis,
            2 => Precision::Micros,
            3 => Precision::Nanos,
            _ => return Err(corrupt("bad precision")),
        };
        let mut c = Catalog::new(precision);
        for _ in 0..r.u32()? {
            let t = TableDef::decode(&mut r)?;
            c.add_table(t).map_err(|_| corrupt("invalid table"))?;
        }
        for _ in 0..r.u64()? {
            let s = SeriesDef::decode(&mut r)?;
            c.add_series(s).map_err(|_| corrupt("invalid series"))?;
        }
        if !r.is_empty() {
            return Err(corrupt("trailing bytes"));
        }
        Ok(c)
    }
}
