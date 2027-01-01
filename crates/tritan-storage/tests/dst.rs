//! Deterministic simulation test (M3 gate).
//!
//! Each seed runs a random workload (tables, series, out-of-order and late writes, syncs,
//! checkpoints, retention drops) on the simulated disk of `tritan-sim`, with injected write and
//! fsync failures and crashes at random I/O operations, including in the middle of checkpoints
//! and of recovery itself. After every recovery the database must
//! - have lost no write it reported durable (`durable_lsn`),
//! - hold exactly the state of the reference model after some WAL prefix `last_lsn`
//!   (no partial batch, no phantom or duplicated point),
//!
//! and between crashes every scan must match the model. Some seeds compact only when asked
//! (`CompactionMode::Manual`), in three phases with other operations and crashes in between.
//!
//! Seeds: `TRITAN_DST_SEEDS` (default 300), starting at `TRITAN_DST_SEED` (default 0).
//! With `TRITAN_DST_SECONDS` it also stops starting new seeds after that long (nightly runs).
//! A failure prints the seed; rerun it alone with `TRITAN_DST_SEED=<seed> TRITAN_DST_SEEDS=1`.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::collections::BTreeMap;
use std::time::Duration;
use tritan_sim::{Faults, Rng, SimClock, SimFile, SimIo};
use tritan_storage::{
    Batch, Buckets, ColumnType, CompactedDay, Compaction, CompactionMode, CompactionPlan, Db,
    Error, Histogram, Options, SyncMode, Value,
};

const DAY: i64 = 86_400_000;
const T0: i64 = 20_815 * DAY;

type SimDb = Db<SimIo, SimClock>;
type Point = (i64, Vec<Option<Value>>);

/// A compaction in progress, between its phases.
#[derive(Debug)]
enum Background {
    Planned(CompactionPlan<SimFile>),
    Built(CompactedDay),
}

#[derive(Debug, Clone)]
enum Op {
    Table,
    Series,
    Write(Vec<(u64, Point)>),
    /// Fields appended to a table (existing points read them as null).
    Fields,
}

/// The reference model: every logged operation by LSN, plus retention drops.
#[derive(Debug, Default)]
struct Model {
    ops: BTreeMap<u64, Op>,
    /// (applied after this LSN, first kept day)
    drops: Vec<(u64, i64)>,
}

#[derive(Debug, PartialEq)]
struct State {
    tables: u32,
    series: u64,
    points: BTreeMap<u64, Vec<Vec<u8>>>,
}

/// Bit-exact, order-independent encoding of a point (floats by bits, so NaN == NaN). Trailing
/// nulls are dropped: a point written before fields were added reads them as null.
fn key(p: &Point) -> Vec<u8> {
    let mut out = p.0.to_be_bytes().to_vec();
    let n = p.1.iter().rposition(Option::is_some).map_or(0, |i| i + 1);
    for v in &p.1[..n] {
        match v {
            None => out.push(0),
            Some(Value::F64(x)) => {
                out.push(1);
                out.extend_from_slice(&x.to_bits().to_be_bytes());
            }
            Some(Value::I64(x)) => {
                out.push(2);
                out.extend_from_slice(&x.to_be_bytes());
            }
            Some(Value::Bool(x)) => out.extend_from_slice(&[3, u8::from(*x)]),
            Some(Value::Str(s)) => {
                out.push(4);
                out.extend_from_slice(&(s.len() as u32).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            Some(Value::Histogram(h)) => {
                out.push(5);
                out.push(h.scale as u8);
                for x in [h.count, h.zero_count] {
                    out.extend_from_slice(&x.to_be_bytes());
                }
                for x in [h.sum, h.min, h.max, h.zero_threshold] {
                    out.extend_from_slice(&x.to_bits().to_be_bytes());
                }
                for b in [&h.positive, &h.negative] {
                    out.extend_from_slice(&b.offset.to_be_bytes());
                    out.extend_from_slice(&(b.counts.len() as u32).to_be_bytes());
                    for c in &b.counts {
                        out.extend_from_slice(&c.to_be_bytes());
                    }
                }
            }
        }
    }
    out
}

impl Model {
    fn state(&self, upto: u64, extra_drop: Option<i64>) -> State {
        let mut st = State {
            tables: 0,
            series: 0,
            points: BTreeMap::new(),
        };
        let mut drops: Vec<(u64, i64)> = self.drops.clone();
        if let Some(day) = extra_drop {
            drops.push((upto, day));
        }
        // Per series: timestamp -> merged values (last write wins per field; null keeps).
        let mut live: BTreeMap<u64, BTreeMap<i64, Vec<Option<Value>>>> = BTreeMap::new();
        let apply_drop = |live: &mut BTreeMap<u64, BTreeMap<i64, Vec<Option<Value>>>>, day: i64| {
            for pts in live.values_mut() {
                pts.retain(|ts, _| ts.div_euclid(DAY) >= day);
            }
        };
        let mut di = 0;
        drops.sort_by_key(|d| d.0);
        for (&lsn, op) in self.ops.range(..=upto) {
            while di < drops.len() && drops[di].0 < lsn {
                apply_drop(&mut live, drops[di].1);
                di += 1;
            }
            match op {
                Op::Table => st.tables += 1,
                Op::Fields => {}
                Op::Series => {
                    live.insert(st.series, BTreeMap::new());
                    st.series += 1;
                }
                Op::Write(rows) => {
                    for (s, (ts, values)) in rows {
                        let pts = live.get_mut(s).unwrap();
                        match pts.get_mut(ts) {
                            Some(old) => {
                                if old.len() < values.len() {
                                    old.resize(values.len(), None);
                                }
                                for (o, n) in old.iter_mut().zip(values) {
                                    if n.is_some() {
                                        *o = n.clone();
                                    }
                                }
                            }
                            None => {
                                pts.insert(*ts, values.clone());
                            }
                        }
                    }
                }
            }
        }
        for d in &drops[di..] {
            apply_drop(&mut live, d.1);
        }
        for (s, pts) in live {
            let keys = pts.into_iter().map(|p| key(&p)).collect();
            st.points.insert(s, keys);
        }
        st
    }
}

/// The database's full contents; `Err` if a read failed (e.g. a scheduled crash fired).
fn db_state(db: &SimDb) -> Result<State, Error> {
    let stats = db.stats();
    let mut points = BTreeMap::new();
    for s in 0..stats.series {
        let mut pts: Vec<Vec<u8>> = db
            .scan(s, i64::MIN, i64::MAX)?
            .into_iter()
            .map(|r| key(&(r.ts, r.values)))
            .collect();
        let sorted = pts.windows(2).all(|w| w[0][..8] < w[1][..8]);
        assert!(sorted, "scan is not one row per timestamp in order");
        pts.sort();
        points.insert(s, pts);
    }
    Ok(State {
        tables: stats.tables,
        series: stats.series,
        points,
    })
}

struct Sim {
    seed: u64,
    rng: Rng,
    io: SimIo,
    clock: SimClock,
    opts: Options,
    model: Model,
    /// Highest LSN the database reported durable.
    durable: u64,
    /// Highest LSN the database assigned (some may be lost in a crash).
    attempted: u64,
    /// A drop whose outcome is unknown (it failed with an I/O error): (after LSN, day).
    pending_drop: Option<(u64, i64)>,
    clock_ts: i64,
    crashes: u32,
    /// Day partitions compacted, over every open.
    compactions: u64,
    /// Injected-fault count when the current operation started.
    mark: u64,
    /// Recently written (series, timestamp) pairs, for rewrites.
    written: Vec<(u64, i64)>,
    background: Option<Background>,
    /// Background compactions committed, and refused because the day changed.
    committed: u64,
    refused: u64,
}

const TYPES: [ColumnType; 5] = [
    ColumnType::F64,
    ColumnType::I64,
    ColumnType::Bool,
    ColumnType::Str,
    ColumnType::Histogram,
];

impl Sim {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let sync = match rng.below(3) {
            0 => SyncMode::Always,
            1 => SyncMode::Never,
            _ => SyncMode::Interval(Duration::from_millis(rng.below(50))),
        };
        let opts = Options {
            sync,
            block_rows: if rng.chance(0.5) {
                1 + rng.below(40)
            } else {
                40 + rng.below(400)
            } as usize,
            head_chunk_rows: 1 + rng.below(32) as usize,
            reorder_window: Duration::from_secs(rng.below(7200)),
            checkpoint_bytes: 512 + rng.below(16 << 10),
            cache_bytes: rng.below(1 << 20) as usize,
            compaction: if rng.chance(0.3) {
                CompactionMode::Manual
            } else {
                CompactionMode::Auto
            },
            // Steps advance the clock 0-30 ms: up to a few hundred steps of quiet.
            compaction_quiet: Duration::from_millis(if rng.chance(0.5) {
                0
            } else {
                rng.below(3000)
            }),
            ..Options::default()
        };
        let io = SimIo::new(seed);
        if rng.chance(0.5) {
            io.set_faults(Faults {
                fsync_error: 0.01,
                write_error: 0.01,
            });
        }
        Sim {
            seed,
            rng,
            io,
            clock: SimClock::new(T0),
            opts,
            model: Model::default(),
            durable: 0,
            attempted: 0,
            pending_drop: None,
            clock_ts: T0,
            crashes: 0,
            compactions: 0,
            mark: 0,
            written: Vec::new(),
            background: None,
            committed: 0,
            refused: 0,
        }
    }

    /// True if the sim caused the current failure (a crash fired or a fault was injected).
    /// Any other I/O error is a bug: e.g. a file the manifest lists is missing.
    fn injected(&self) -> bool {
        self.io.has_crashed() || self.io.stats().faults > self.mark
    }

    /// Accepts an I/O failure only if the sim caused it.
    fn expect_injected(&self, e: &Error) {
        if !self.injected() {
            self.fail(&format!("unexpected error: {e}"));
        }
    }

    fn fail(&self, msg: &str) -> ! {
        let mut dump = String::new();
        if std::env::var_os("TRITAN_DST_TRACE").is_some() {
            use tritan_format::io::{Io, IoFile};
            dump = format!(
                "{:?}\n",
                tritan_format::manifest::Manifest::load(&self.io, std::path::Path::new("db"))
            );
            let mut stack = vec![std::path::PathBuf::from("db")];
            while let Some(d) = stack.pop() {
                for (n, is_dir) in self.io.list_dir(&d).unwrap_or_default() {
                    let p = d.join(&n);
                    if is_dir {
                        stack.push(p);
                    } else {
                        let len = self.io.open(&p).and_then(|f| f.len()).unwrap_or(0);
                        dump += &format!("  {} {len}\n", p.display());
                    }
                }
            }
        }
        panic!("seed {}: {msg} (opts {:?})\n{dump}", self.seed, self.opts);
    }

    /// Opens after a crash, retrying (with fresh crashes) while injected faults break recovery.
    fn recover(&mut self) -> SimDb {
        for attempt in 0..12 {
            let calm = attempt >= 8; // the last attempts run without faults or crashes
            if calm {
                self.io.set_faults(Faults::default());
            } else if self.rng.chance(0.3) {
                self.io.crash_after(self.rng.below(200)); // crash during recovery
            }
            self.mark = self.io.stats().faults;
            match Db::open(self.io.clone(), self.clock.clone(), "db", self.opts) {
                Ok(db) => return self.verify_recovered(db),
                Err(Error::Corrupt(why)) => self.fail(&format!("recovery found corruption: {why}")),
                Err(e) => {
                    self.expect_injected(&e);
                    if std::env::var_os("TRITAN_DST_TRACE").is_some() {
                        eprintln!("recovery attempt {attempt} failed: {e}");
                    }
                    self.power_or_process_crash();
                }
            }
        }
        unreachable!()
    }

    fn verify_recovered(&mut self, db: SimDb) -> SimDb {
        let k = db.last_lsn();
        if k < self.durable || k > self.attempted {
            self.fail(&format!(
                "recovered to LSN {k}, durable {}, attempted {}",
                self.durable, self.attempted
            ));
        }
        let got = match db_state(&db) {
            Ok(st) => st,
            Err(Error::Corrupt(why)) => self.fail(&format!("corruption: {why}")),
            Err(e) => {
                // A read failed (scheduled crash): crash again before judging the state.
                self.expect_injected(&e);
                drop(db);
                self.power_or_process_crash();
                return self.recover();
            }
        };
        let without = self.model.state(k, None);
        if got != without {
            let with = self
                .pending_drop
                .map(|(lsn, day)| (lsn, self.model.state(k, Some(day))));
            match with {
                Some((lsn, ref st)) if *st == got && lsn <= k => self.model.drops.push(self.pending_drop.unwrap()),
                _ => self.fail(&format!("state after recovery to LSN {k} differs from the model:\n got {got:?}\nwant {without:?}")),
            }
        }
        self.pending_drop = None;
        // Records after k are gone; their LSNs will be reused.
        self.model.ops.retain(|&lsn, _| lsn <= k);
        self.model.drops.retain(|&(lsn, _)| lsn <= k);
        self.attempted = k;
        self.durable = db.durable_lsn();
        db
    }

    /// Power loss or a process crash, at random.
    fn power_or_process_crash(&mut self) {
        if self.rng.chance(0.5) {
            self.io.crash();
        } else {
            self.io.restart();
        }
    }

    fn crash(&mut self, db: SimDb) -> SimDb {
        if std::env::var_os("TRITAN_DST_TRACE").is_some() {
            eprintln!("crash (scheduled: {})", self.io.has_crashed());
        }
        self.compactions += db.stats().compactions;
        drop(db);
        self.background = None; // its files are unlisted: recovery deletes them
        self.power_or_process_crash();
        self.crashes += 1;
        self.recover()
    }

    fn values(&mut self, db: &SimDb, series: u64) -> Vec<Option<Value>> {
        let def = db.series_def(series).unwrap();
        let table = db.stats().tables; // only for type checks below
        let _ = table;
        let fields = self.fields_of(db, def.table);
        fields
            .iter()
            .map(|t| {
                if self.rng.chance(0.2) {
                    return None;
                }
                Some(match t {
                    ColumnType::F64 => Value::F64(match self.rng.below(10) {
                        0 => f64::from_bits(self.rng.next_u64()),
                        _ => (self.rng.below(2000) as f64 - 1000.0) / 10.0,
                    }),
                    ColumnType::I64 => Value::I64(self.rng.next_u64() as i64 >> self.rng.below(64)),
                    ColumnType::Bool => Value::Bool(self.rng.chance(0.5)),
                    ColumnType::Str => Value::Str(format!("s{}", self.rng.below(20))),
                    ColumnType::Histogram => Value::from(self.histogram()),
                })
            })
            .collect()
    }

    fn histogram(&mut self) -> Histogram {
        if self.rng.chance(0.05) {
            return Histogram::stale();
        }
        let side = |rng: &mut Rng| {
            let offset = rng.below(40) as i32 - 20;
            let n = rng.below(8);
            let counts = (0..n)
                .map(|_| {
                    let bits = rng.below(40);
                    rng.below(1 << bits)
                })
                .collect();
            Buckets { offset, counts }
        };
        let (positive, negative) = (side(&mut self.rng), side(&mut self.rng));
        let zero_count = self.rng.below(5);
        Histogram {
            scale: self.rng.below(31) as i8 - 10,
            count: zero_count + positive.counts.iter().chain(&negative.counts).sum::<u64>(),
            sum: (self.rng.below(2000) as f64 - 1000.0) / 10.0,
            min: if self.rng.chance(0.5) { f64::NAN } else { -1.5 },
            max: f64::from_bits(self.rng.next_u64()),
            zero_threshold: 1e-9,
            zero_count,
            positive,
            negative,
        }
    }

    fn fields_of(&self, db: &SimDb, table: u32) -> Vec<ColumnType> {
        let name = format!("t{table}");
        db.table(&name)
            .unwrap()
            .fields
            .iter()
            .map(|f| f.column_type)
            .collect()
    }

    fn ts(&mut self) -> i64 {
        self.clock_ts += self.rng.below(120_000) as i64;
        match self.rng.below(20) {
            0 => {
                self.clock_ts - (self.rng.below(5) as i64) * DAY - self.rng.below(DAY as u64) as i64
            }
            1 => self.clock_ts + (self.rng.below(3) as i64) * DAY,
            2..=6 => self.clock_ts - self.rng.below(600_000) as i64,
            _ => self.clock_ts,
        }
    }

    /// Records the outcome of a logged operation; returns false if the database must crash.
    fn logged<T>(&mut self, db: &SimDb, r: &Result<T, Error>, before: u64, op: Op) -> bool {
        let lsn = db.last_lsn();
        if lsn > before {
            self.model.ops.insert(lsn, op);
            self.attempted = lsn;
        }
        match r {
            Ok(_) => {
                self.durable = self.durable.max(db.durable_lsn());
                true
            }
            Err(Error::Invalid(_)) => {
                if lsn > before {
                    self.fail("an invalid request reached the WAL");
                }
                true
            }
            Err(Error::Corrupt(why)) => self.fail(&format!("corruption: {why}")),
            Err(e) => {
                self.expect_injected(e);
                false
            }
        }
    }

    /// Advances a background compaction by one phase, or compacts inline.
    fn compact_step(&mut self, db: &mut SimDb) -> bool {
        let result = match self.background.take() {
            None if self.rng.chance(0.2) => {
                let r = if self.rng.chance(0.5) {
                    db.compact()
                } else {
                    let t0 = self.clock_ts - (self.rng.below(5) as i64) * DAY;
                    db.compact_range(t0, t0 + (self.rng.below(3) as i64) * DAY)
                };
                if r.is_ok() {
                    self.durable = self.durable.max(db.durable_lsn()); // it checkpoints
                }
                r.map(|_| ())
            }
            None => {
                let which = match self.rng.below(10) {
                    0..=2 => {
                        let t0 = self.clock_ts - (self.rng.below(5) as i64) * DAY;
                        Compaction::Range(t0, t0 + DAY)
                    }
                    3..=4 => Compaction::Now,
                    _ => Compaction::Due,
                };
                db.plan_compaction(which)
                    .map(|p| self.background = p.map(Background::Planned))
            }
            Some(Background::Planned(plan)) => {
                let day = plan.day();
                match plan.build(&self.io.clone()) {
                    Ok(built) => {
                        self.background = Some(Background::Built(built));
                        Ok(())
                    }
                    // The build touches only its own new files: the database carries on.
                    Err(e) => {
                        if !db.day_dropped(day) {
                            self.expect_injected(&e);
                        }
                        return !self.io.has_crashed();
                    }
                }
            }
            Some(Background::Built(built)) => db.commit_compaction(built).map(|ok| {
                self.committed += u64::from(ok);
                self.refused += u64::from(!ok);
            }),
        };
        match result {
            Ok(()) => true,
            Err(Error::Corrupt(why)) => self.fail(&format!("compaction: {why}")),
            Err(e) => {
                self.expect_injected(&e);
                false
            }
        }
    }

    fn run(&mut self, steps: usize) {
        let mut db = self.recover();
        for _ in 0..steps {
            self.clock.advance_ms(self.rng.below(30));
            let before = db.last_lsn();
            let stats = db.stats();
            let choice = self.rng.below(100);
            self.mark = self.io.stats().faults;
            if std::env::var_os("TRITAN_DST_TRACE").is_some() {
                eprintln!("op {choice} lsn {} stats {:?}", db.last_lsn(), db.stats());
            }
            let ok = match choice {
                0..=4 if stats.tables < 3 => {
                    let n = self.rng.below(5) as usize;
                    let names: Vec<String> = (0..n).map(|i| format!("f{i}")).collect();
                    let fields: Vec<(&str, ColumnType)> = names
                        .iter()
                        .map(|n| (n.as_str(), TYPES[self.rng.below(4) as usize]))
                        .collect();
                    let r = db.create_table(&format!("t{}", stats.tables), &fields);
                    self.logged(&db, &r, before, Op::Table)
                }
                5 if stats.tables > 0 => {
                    // Sometimes a name the table has: refused, nothing logged.
                    let t = self.rng.below(u64::from(stats.tables));
                    let n = self.fields_of(&db, t as u32).len();
                    let first = if self.rng.chance(0.1) { 0 } else { n };
                    let names: Vec<String> = (first..first + 1 + self.rng.below(2) as usize)
                        .map(|i| format!("f{i}"))
                        .collect();
                    let fields: Vec<(&str, ColumnType)> = names
                        .iter()
                        .map(|n| (n.as_str(), TYPES[self.rng.below(4) as usize]))
                        .collect();
                    let r = db.add_fields(&format!("t{t}"), &fields);
                    if first < n && !matches!(r, Err(Error::Invalid(_))) {
                        self.fail("a duplicate field was accepted");
                    }
                    self.logged(&db, &r, before, Op::Fields)
                }
                6..=14 if stats.tables > 0 => {
                    let t = self.rng.below(u64::from(stats.tables));
                    let tag = format!("{}", self.rng.below(8));
                    let r = db.series(&format!("t{t}"), &[("host", &tag)]);
                    let op = Op::Series;
                    if r.as_ref().is_ok_and(|&id| id < stats.series) {
                        true // existing series: nothing logged
                    } else {
                        self.logged(&db, &r, before, op)
                    }
                }
                15..=69 if stats.series > 0 => {
                    let mut batch = Batch::new();
                    let mut rows = Vec::new();
                    let bad = self.rng.chance(0.03);
                    for _ in 0..1 + self.rng.below(24) {
                        // Some rows rewrite an earlier point (maybe sealed long ago).
                        let (s, ts) = match self.written.len() {
                            // (A crash may have lost the series since: then pick afresh.)
                            n if n > 0 && self.rng.chance(0.2) => {
                                match self.written[self.rng.below(n as u64) as usize] {
                                    (s, ts) if s < stats.series => (s, ts),
                                    _ => (self.rng.below(stats.series), self.ts()),
                                }
                            }
                            _ => (self.rng.below(stats.series), self.ts()),
                        };
                        if self.written.len() < 256 {
                            self.written.push((s, ts));
                        } else {
                            let i = self.rng.below(256) as usize;
                            self.written[i] = (s, ts);
                        }
                        let mut v = self.values(&db, s);
                        if !bad && self.rng.chance(0.1) {
                            // A writer that has not seen the latest fields: trailing nulls.
                            v.truncate(self.rng.below(v.len() as u64 + 1) as usize);
                        }
                        if bad {
                            v.push(None); // wrong arity: the whole batch is refused
                        }
                        batch.push(s, ts, &v);
                        rows.push((s, (ts, v)));
                    }
                    let r = db.write(&batch);
                    if bad && !matches!(r, Err(Error::Invalid(_))) {
                        self.fail("invalid batch accepted");
                    }
                    self.logged(&db, &r, before, Op::Write(rows))
                }
                70..=74 => {
                    let r = db.sync();
                    self.logged(&db, &r, before, Op::Table)
                }
                75..=79 => {
                    let r = db.checkpoint();
                    self.logged(&db, &r, before, Op::Table)
                }
                80..=81 => {
                    let ts = self.clock_ts - (self.rng.below(6) as i64) * DAY;
                    let day = ts.div_euclid(DAY);
                    let r = db.drop_before(ts);
                    let lsn = db.last_lsn();
                    match &r {
                        Ok(()) => {
                            self.model.drops.push((lsn, day));
                            self.durable = self.durable.max(db.durable_lsn());
                        }
                        Err(e) => {
                            self.expect_injected(e);
                            self.pending_drop = Some((lsn, day));
                        }
                    }
                    r.is_ok()
                }
                82..=89 => match db_state(&db) {
                    Ok(got) => {
                        let want = self.model.state(db.last_lsn(), None);
                        if got != want {
                            self.fail(&format!("live state differs:\n got {got:?}\nwant {want:?}"));
                        }
                        true
                    }
                    Err(Error::Corrupt(why)) => self.fail(&format!("corruption: {why}")),
                    Err(e) => {
                        self.expect_injected(&e);
                        false
                    }
                },
                90..=93 => {
                    self.io.crash_after(self.rng.below(40));
                    true
                }
                94..=96 => {
                    db = self.crash(db);
                    true
                }
                97..=99 => self.compact_step(&mut db),
                _ => true,
            };
            if !ok {
                db = self.crash(db);
            }
        }
        // A clean close must make everything durable.
        let last = db.last_lsn();
        self.mark = self.io.stats().faults;
        self.compactions += db.stats().compactions; // before close's own checkpoint
        match db.close() {
            Ok(()) => self.durable = self.durable.max(last),
            Err(e) => self.expect_injected(&e),
        }
        self.io.set_faults(Faults::default());
        self.io.crash();
        let db = self.recover();
        drop(db);
    }
}

#[test]
fn simulation() {
    let env = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let first = env("TRITAN_DST_SEED", 0);
    let n = env("TRITAN_DST_SEEDS", 300);
    // Wall time only decides when to stop starting seeds; each seed itself stays deterministic.
    let budget = std::time::Duration::from_secs(env("TRITAN_DST_SECONDS", u64::MAX / 4));
    let start = std::time::Instant::now();
    let (mut ran, mut crashes, mut compactions, mut committed, mut refused) = (0u64, 0, 0, 0, 0);
    for seed in first..first.saturating_add(n) {
        if start.elapsed() >= budget {
            break;
        }
        let mut sim = Sim::new(seed);
        let steps = 100 + sim.rng.below(300) as usize;
        sim.run(steps);
        crashes += sim.crashes;
        compactions += sim.compactions;
        committed += sim.committed;
        refused += sim.refused;
        ran += 1;
    }
    assert!(ran == 0 || crashes > 0);
    assert!(ran < 50 || compactions > 0, "no day was ever compacted");
    assert!(
        ran < 300 || committed > 0,
        "no background compaction was committed"
    );
    println!(
        "{ran} seeds from {first}, {crashes} crashes, {compactions} compactions \
         ({committed} committed in the background, {refused} refused)"
    );
}
