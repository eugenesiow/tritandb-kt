//! Day-close compaction off the writer's thread.
//!
//! The server opens its database with `CompactionMode::Manual`, so checkpoints (on the writer
//! thread) never compact. A compactor thread instead calls [`Db::compact_next`], which holds
//! the database only to choose a day and to publish it; the merge runs while writes and queries
//! carry on. It runs after every checkpoint (it polls the checkpoint count each second) and at
//! a fixed interval, so a quiet database compacts too. `POST /api/v1/admin/compact` runs it on
//! demand.

use crate::metrics::Metrics;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tritan::Db;

/// How often the compactor looks for a new checkpoint.
const POLL: Duration = Duration::from_secs(1);

/// A running compactor thread.
pub struct Compactor {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Compactor {
    /// Starts compacting `db` after each checkpoint and every `interval`.
    pub fn start(db: Db, interval: Duration, metrics: Arc<Metrics>) -> io::Result<Compactor> {
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let handle = std::thread::Builder::new()
            .name("tritan-compact".into())
            .spawn(move || {
                let mut seen = None;
                let mut due = Instant::now();
                while !stop2.load(Ordering::SeqCst) {
                    let checkpoints = db.stats().ok().map(|s| s.checkpoints);
                    if checkpoints != seen || Instant::now() >= due {
                        seen = checkpoints;
                        due = Instant::now() + interval;
                        let _ = run(&db, None, &metrics, &stop2);
                    }
                    std::thread::park_timeout(POLL);
                }
            })?;
        Ok(Compactor {
            stop,
            handle: Some(handle),
        })
    }

    /// Stops the thread, waiting for a day being compacted to finish.
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

/// Compacts days until none is due (or `stop` is set), each holding the database only to plan
/// and to publish. `range` forces closed days overlapping `[t0, t1]` (database units). Returns
/// the days compacted, or the first error, which is counted and logged.
pub fn run(
    db: &Db,
    range: Option<(i64, i64)>,
    metrics: &Metrics,
    stop: &AtomicBool,
) -> Result<Vec<i32>, tritan::Error> {
    let mut days = Vec::new();
    while !stop.load(Ordering::SeqCst) {
        let start = Instant::now();
        let r = match range {
            None => db.compact_next(),
            Some((t0, t1)) => db.compact_next_within(t0, t1),
        };
        metrics.add(
            &metrics.compaction_micros,
            start.elapsed().as_micros() as u64,
        );
        match r {
            Ok(Some(day)) => days.push(day),
            Ok(None) => break,
            Err(e) => {
                metrics.inc(&metrics.compaction_failures);
                eprintln!("tritan-server: compaction failed: {e}");
                return Err(e);
            }
        }
    }
    Ok(days)
}
