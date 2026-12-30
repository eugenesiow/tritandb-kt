//! Day-close compaction, in three phases so the slow one can run without the database.
//!
//! A closed day (it ends a reorder window before the newest timestamp or the clock) whose
//! blocks number at least twice what its rows need is rewritten: per series, its blocks are
//! merged (last write wins) and re-cut into blocks spanning `k` whole hours aligned to multiples
//! of `k` in UTC, where `k` is the largest divisor of 24 whose blocks fit in `block_rows` (a
//! longer group is split at `block_rows`). Buckets that are multiples of `k` hours are then
//! still answered from block summaries alone. Late data seals into small blocks that overlap the
//! day's others; every read of them merges row by row, and each costs a full set of summaries.
//!
//! - [`Db::plan_compaction`] (quick, `&mut`): picks a day and reserves a file id.
//! - [`CompactionPlan::build`] (slow, no `Db`): reads the day's immutable segments and writes
//!   and syncs the new segment and index.
//! - [`Db::commit_compaction`] (quick, `&mut`): publishes a manifest that swaps the files, then
//!   deletes the old ones.
//!
//! Order: blocks merge in `(file_id, offset)` order, which is write order. A plan takes every
//! segment of its day, and only days without an open (unpublished) segment, whose data would
//! be newer than the reserved file id says. Writes during the build seal into segments with
//! later ids, so they still win over the compacted rows, and commit drops only planned files.
//!
//! Crash safety: until the manifest is stored, the new files are unlisted and recovery deletes
//! them; after it, recovery deletes any old file left.

use super::{Db, Result, Row, expand, merge_equal_timestamps, not_found};
use crate::catalog::FieldDef;
use crate::head::{Buffer, MAX_BUFFER_BYTES};
use crate::time::{hour_end, hour_of};
use crate::{CompactionMode, Error, Precision, SeriesId};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use tritan_format::index::{self, IndexEntry};
use tritan_format::io::{Clock, Io, IoFile};
use tritan_format::manifest::{FileEntry, FileKind, Manifest};
use tritan_format::segment::{self, SegmentReader, SegmentWriter};

/// Which days [`Db::plan_compaction`] may choose. Only closed days qualify: a day ends a
/// reorder window before the newest timestamp written, or the clock (which closes the days of
/// a backfill).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compaction {
    /// Days that are due: fragmented (at least twice the blocks their rows need), within the
    /// size ratio (once compacted, a day is rewritten only when the rows added since at least
    /// match the rows compaction wrote, which bounds compaction's writes to about twice the
    /// day's final size), and quiet (no write for [`Options::compaction_quiet`], so a day still
    /// being backfilled is not compacted over and over).
    ///
    /// [`Options::compaction_quiet`]: crate::Options::compaction_quiet
    Due,
    /// Like [`Due`](Self::Due), quiet or not: an explicit request.
    Now,
    /// Every closed day overlapping `[t0, t1]` with more blocks than its rows need.
    Range(i64, i64),
}

/// Per day: per series, (blocks, rows); per segment, rows.
#[derive(Debug, Default)]
struct DayStats {
    series: BTreeMap<SeriesId, (usize, u64)>,
    segments: BTreeMap<u32, u64>,
}

/// Marks a day as being compacted while a plan or its result is alive.
pub(super) type DayToken = Arc<()>;

/// A day chosen for compaction: everything [`build`](Self::build) needs, without the database.
#[derive(Debug)]
pub struct CompactionPlan<F: IoFile> {
    day: i32,
    file_id: u32,
    dir: PathBuf,
    old: BTreeSet<u32>,
    readers: HashMap<u32, Arc<SegmentReader<F>>>,
    /// Per series: its fields and its blocks in the day, oldest write first.
    series: Vec<(SeriesId, Vec<FieldDef>, Vec<IndexEntry>)>,
    block_rows: usize,
    precision: Precision,
    _token: DayToken,
}

/// A compacted day, written and synced, waiting for [`Db::commit_compaction`].
#[derive(Debug)]
pub struct CompactedDay {
    day: i32,
    file_id: u32,
    dir: PathBuf,
    old: BTreeSet<u32>,
    entries: Vec<IndexEntry>,
    segment_len: u64,
    index_len: u64,
    _token: DayToken,
}

impl CompactedDay {
    /// The UTC day (days since the epoch) that was compacted.
    pub fn day(&self) -> i32 {
        self.day
    }

    /// Bytes written: the new segment and its index.
    pub fn bytes(&self) -> u64 {
        self.segment_len + self.index_len
    }

    fn remove_files<I: Io>(&self, io: &I) -> Result<()> {
        for name in [
            segment::file_name(self.file_id),
            index::file_name(self.file_id),
        ] {
            match io.remove_file(&self.dir.join(name)) {
                Err(e) if !not_found(&e) => return Err(e.into()),
                _ => {}
            }
        }
        Ok(())
    }
}

impl<F: IoFile> CompactionPlan<F> {
    /// The UTC day (days since the epoch) to compact.
    pub fn day(&self) -> i32 {
        self.day
    }

    /// Merges the day's blocks into a new segment and index, and syncs both. Reads only
    /// immutable files, so it needs no access to the database: run it on any thread.
    pub fn build<I: Io<File = F>>(self, io: &I) -> Result<CompactedDay> {
        let path = self.dir.join(segment::file_name(self.file_id));
        let mut w = SegmentWriter::create(io, &path, self.file_id)?;
        let p = self.precision;
        for (s, fields, blocks) in &self.series {
            // Rows per hour (estimated from the blocks, a multi-hour block spread evenly).
            let mut per_hour: BTreeMap<i64, u64> = BTreeMap::new();
            for e in blocks {
                let (h0, h1) = (hour_of(e.meta.t_min, p), hour_of(e.meta.t_max, p));
                let share = u64::from(e.meta.n_rows).div_ceil((h1 - h0 + 1) as u64);
                for h in h0..=h1 {
                    *per_hour.entry(h).or_default() += share;
                }
            }
            let busiest = per_hour.values().copied().max().unwrap_or(1).max(1);
            let k = [24, 12, 8, 6, 4, 3, 2]
                .into_iter()
                .find(|&k| k * busiest <= self.block_rows as u64)
                .unwrap_or(1) as i64;
            let groups: BTreeSet<i64> = per_hour.keys().map(|h| h.div_euclid(k)).collect();
            // One block (or more, split at `block_rows`) per group of `k` hours.
            for g in groups {
                let (t0, t1) = (hour_end(g * k - 1, p), hour_end(g * k + k - 1, p) - 1);
                let mut rows = Vec::new();
                for e in blocks
                    .iter()
                    .filter(|e| e.meta.t_min <= t1 && e.meta.t_max >= t0)
                {
                    let reader = self.readers.get(&e.file_id).ok_or_else(|| {
                        Error::Corrupt(format!("compaction: no segment {}", e.file_id))
                    })?;
                    expand(
                        &reader.read_block(e, None)?,
                        fields.len(),
                        t0,
                        t1,
                        &mut rows,
                    )?;
                }
                // The stable sort keeps equal timestamps in write order (blocks oldest first).
                rows.sort_by_key(|r: &Row| r.ts);
                let mut buf = Buffer::new(fields, false);
                for r in merge_equal_timestamps(rows) {
                    buf.push(r.ts, &r.values);
                    if buf.len() >= self.block_rows || buf.bytes() >= MAX_BUFFER_BYTES {
                        w.append(&buf.to_block(*s)?)?;
                        buf = Buffer::new(fields, false);
                    }
                }
                if buf.len() > 0 {
                    w.append(&buf.to_block(*s)?)?;
                }
            }
        }
        let segment_len = w.len();
        let entries = w.finish()?;
        let bytes = index::encode(&entries)?;
        // Syncs the partition directory too, which covers the segment's entry.
        io.write_atomic(&self.dir.join(index::file_name(self.file_id)), &bytes)?;
        Ok(CompactedDay {
            day: self.day,
            file_id: self.file_id,
            dir: self.dir,
            old: self.old,
            entries,
            segment_len,
            index_len: bytes.len() as u64,
            _token: self._token,
        })
    }
}

impl<I: Io, C: Clock> Db<I, C> {
    /// Chooses the next day to compact, if any, and reserves its new file id (see
    /// [`Compaction`] for which days qualify). Days with unpublished segments wait for the next
    /// checkpoint, and a day already planned is skipped while its plan is alive.
    pub fn plan_compaction(
        &mut self,
        which: Compaction,
    ) -> Result<Option<CompactionPlan<I::File>>> {
        self.check()?;
        self.compacting.retain(|_, t| t.strong_count() > 0);
        let p = self.catalog.precision;
        let per_day = 86_400 * p.per_second();
        let now = self.clock.now_ms();
        let quiet = i64::try_from(self.opts.compaction_quiet.as_millis()).unwrap_or(i64::MAX);
        // Days quiet for long enough need no entry.
        self.written.retain(|_, t| t.saturating_add(quiet) > now);
        let open_days: BTreeSet<i32> = self.open.keys().copied().collect();
        let eligible = |day: i32| {
            let start = i64::from(day).saturating_mul(per_day);
            let end = start.saturating_add(per_day);
            self.closed(day)
                && !open_days.contains(&day)
                && !self.compacting.contains_key(&day)
                && day >= self.manifest.partition_floor
                && match which {
                    Compaction::Due => !self.written.contains_key(&day),
                    Compaction::Now => true,
                    Compaction::Range(t0, t1) => start <= t1 && end > t0,
                }
        };
        // Per day: per series, (blocks, rows); and per segment, rows.
        let mut days: BTreeMap<i32, DayStats> = BTreeMap::new();
        for s in self.index.series_ids() {
            for e in self.index.blocks(s) {
                // (No let chain: the MSRV, 1.85, predates them.)
                let Some(&(day, _)) = self.readers.get(&e.file_id) else {
                    continue;
                };
                if eligible(day) {
                    let d = days.entry(day).or_default();
                    let n = d.series.entry(s).or_default();
                    n.0 += 1;
                    n.1 += u64::from(e.meta.n_rows);
                    *d.segments.entry(e.file_id).or_default() += u64::from(e.meta.n_rows);
                }
            }
        }
        let block_rows = self.opts.block_rows as u64;
        let Some((day, stats)) = days.into_iter().find(|(_, d)| {
            let blocks = d.series.values().map(|n| n.0 as u64).sum::<u64>();
            let needed: u64 = d
                .series
                .values()
                .map(|n| n.1.div_ceil(block_rows).max(1))
                .sum();
            // The day's largest segment, if compaction wrote it, and the rows beside it.
            let (base, base_rows) = d
                .segments
                .iter()
                .max_by_key(|&(id, rows)| (*rows, *id))
                .map_or((0, 0), |(&id, &rows)| (id, rows));
            let rest: u64 = d.segments.values().sum::<u64>() - base_rows;
            let compacted = self.compacted.contains(&base);
            match which {
                // Fragmented, and (size ratio) rows added since the last compaction at least
                // match the rows it wrote: each rewrite at least doubles what it rewrites.
                Compaction::Due | Compaction::Now => {
                    blocks >= 2 * needed && (!compacted || rest >= base_rows)
                }
                // More blocks than needed, unless compaction wrote the day's only segment
                // (k-hour alignment can leave more blocks than the rows strictly need).
                Compaction::Range(..) => blocks > needed && !(compacted && rest == 0),
            }
        }) else {
            return Ok(None);
        };
        let series = stats.series;
        let readers: HashMap<u32, Arc<SegmentReader<I::File>>> = self
            .readers
            .iter()
            .filter(|(_, (d, _))| *d == day)
            .map(|(&id, (_, r))| (id, Arc::clone(r)))
            .collect();
        let old: BTreeSet<u32> = readers.keys().copied().collect();
        let mut ids: Vec<SeriesId> = series.into_keys().collect();
        ids.sort_unstable();
        let series = ids
            .into_iter()
            .filter_map(|s| {
                let fields = self.catalog.fields_of(s)?.to_vec();
                // Oldest write first, as `sources` orders them.
                let mut blocks: Vec<IndexEntry> = self
                    .index
                    .blocks(s)
                    .iter()
                    .filter(|e| old.contains(&e.file_id))
                    .cloned()
                    .collect();
                blocks.sort_by_key(|e| (e.file_id, e.offset));
                Some((s, fields, blocks))
            })
            .collect();
        let file_id = self.next_file_id;
        self.next_file_id += 1;
        let token = DayToken::default();
        self.compacting.insert(day, Arc::downgrade(&token));
        Ok(Some(CompactionPlan {
            day,
            file_id,
            dir: self.partition_dir(day),
            old,
            readers,
            series,
            block_rows: self.opts.block_rows,
            precision: p,
            _token: token,
        }))
    }

    /// Publishes a compacted day: a new manifest lists its files instead of the day's old
    /// ones, which are then deleted. Returns `false`, and deletes the new files, if the day
    /// changed under the build (dropped by retention, say).
    pub fn commit_compaction(&mut self, c: CompactedDay) -> Result<bool> {
        self.check()?;
        let listed: BTreeSet<u32> = self
            .manifest
            .files
            .iter()
            .filter(|f| f.kind == FileKind::Segment && f.partition == c.day)
            .map(|f| f.file_id)
            .collect();
        // Every planned file is still live, and no other segment of the day predates the new
        // one (it would be newer data ordered before the compacted rows).
        let intact = c.day >= self.manifest.partition_floor
            && c.old.iter().all(|id| listed.contains(id))
            && self
                .readers
                .iter()
                .all(|(id, (d, _))| *d != c.day || c.old.contains(id) || *id > c.file_id);
        if !intact {
            c.remove_files(&self.io)?;
            return Ok(false);
        }
        self.guard(|db| db.publish_compaction(c)).map(|()| true)
    }

    fn publish_compaction(&mut self, c: CompactedDay) -> Result<()> {
        let path = c.dir.join(segment::file_name(c.file_id));
        let reader = SegmentReader::open(&self.io, &path)?;
        if reader.len() != c.segment_len {
            return Err(Error::Corrupt(format!(
                "compacted segment {} has the wrong length",
                path.display()
            )));
        }
        let entry = FileEntry {
            kind: FileKind::Segment,
            file_id: c.file_id,
            partition: c.day,
            len: c.segment_len,
        };
        let (gone, mut files): (Vec<FileEntry>, Vec<FileEntry>) =
            self.manifest.files.iter().partition(|f| {
                f.kind != FileKind::Catalog && f.partition == c.day && c.old.contains(&f.file_id)
            });
        files.push(entry);
        files.push(FileEntry {
            kind: FileKind::Index,
            len: c.index_len,
            ..entry
        });
        let manifest = Manifest {
            generation: self.manifest.generation + 1,
            wal_lsn: self.manifest.wal_lsn,
            partition_floor: self.manifest.partition_floor,
            files,
        };
        manifest.store(&self.io, &self.dir)?;
        self.manifest = manifest;
        // Switch readers and the index to the new segment, then delete the old files.
        self.index.retain(|e| !c.old.contains(&e.file_id));
        self.index.extend(c.entries.iter().cloned());
        self.readers.insert(c.file_id, (c.day, Arc::new(reader)));
        self.compacted.insert(c.file_id);
        for id in &c.old {
            self.readers.remove(id);
            self.compacted.remove(id);
            self.cache.invalidate_file(*id);
        }
        for f in &gone {
            match self.io.remove_file(&self.file_path(f)) {
                Err(e) if !not_found(&e) => return Err(e.into()),
                _ => {}
            }
        }
        self.stats.segment_bytes_written += c.bytes();
        self.stats.compactions += 1;
        Ok(())
    }

    /// Checkpoints, then compacts every day that is due, quiet or not
    /// ([`Compaction::Now`]), on this thread. Returns the days compacted.
    pub fn compact(&mut self) -> Result<u64> {
        self.check()?;
        self.guard(|db| {
            db.checkpoint_inner()?;
            db.compact_due(Compaction::Now)
        })
    }

    /// Checkpoints, then compacts every closed day overlapping `[t0, t1]` that holds more
    /// blocks than its rows need. Returns the days compacted.
    pub fn compact_range(&mut self, t0: i64, t1: i64) -> Result<u64> {
        self.check()?;
        self.guard(|db| {
            db.checkpoint_inner()?;
            db.compact_due(Compaction::Range(t0, t1))
        })
    }

    /// Whether `day` is closed: it ends a reorder window before the newest timestamp written
    /// or the clock (which closes the days of a backfill).
    fn closed(&self, day: i32) -> bool {
        let p = self.catalog.precision;
        let now = i128::from(self.clock.now_ms()) * i128::from(p.per_second()) / 1000;
        let newest = self.max_ts.max(i64::try_from(now).unwrap_or(i64::MAX));
        let end = (i64::from(day) + 1).saturating_mul(86_400 * p.per_second());
        end.saturating_add(self.policy.window) <= newest
    }

    /// How long until a closed day written recently turns quiet and may be due
    /// ([`Compaction::Due`]); `None` if no day is waiting to turn quiet.
    pub fn compaction_due_in(&self) -> Option<std::time::Duration> {
        let now = self.clock.now_ms();
        let quiet = i64::try_from(self.opts.compaction_quiet.as_millis()).unwrap_or(i64::MAX);
        self.written
            .iter()
            .filter(|&(&d, _)| self.closed(d))
            .map(|(_, &t)| t.saturating_add(quiet).saturating_sub(now))
            .filter(|&ms| ms > 0)
            .min()
            .map(|ms| std::time::Duration::from_millis(ms as u64))
    }

    /// Records that `days` were written to now (for the quiet period).
    pub(super) fn note_written(&mut self, days: impl IntoIterator<Item = i32>) {
        if self.opts.compaction_quiet.is_zero() {
            return;
        }
        let now = self.clock.now_ms();
        for d in days {
            self.written.insert(d, now);
        }
    }

    /// Whether a closed day has an unpublished segment: it cannot be planned until the next
    /// checkpoint publishes it.
    pub fn compaction_waits_for_checkpoint(&self) -> bool {
        self.open.keys().any(|&d| self.closed(d))
    }

    /// Whether retention has dropped `day` (a plan's [`day`](CompactionPlan::day)). A build
    /// racing such a drop may fail on its missing files; that failure is harmless.
    pub fn day_dropped(&self, day: i32) -> bool {
        day < self.manifest.partition_floor
    }

    /// Whether checkpoints compact ([`CompactionMode::Auto`]).
    pub(super) fn auto_compaction(&self) -> bool {
        self.opts.compaction == CompactionMode::Auto
    }

    /// Plans, builds and commits days until none is due.
    pub(super) fn compact_due(&mut self, which: Compaction) -> Result<u64> {
        let mut n = 0;
        while let Some(plan) = self.plan_compaction(which)? {
            let built = plan.build(&self.io)?;
            if !self.commit_compaction(built)? {
                break;
            }
            n += 1;
        }
        Ok(n)
    }
}
