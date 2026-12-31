//! Opening a database from a language binding: one shared handle per directory and process.
//!
//! The engine's directory lock refuses a second open of a directory, even from the same
//! process, but notebooks re-run cells and tests reconnect. So a binding opens through
//! [`connect`], which hands back the live handle when the directory is already open here.
//!
//! Every open and close of the engine happens under the registry's lock, so a `connect` racing
//! a close never finds the directory still locked by the handle going away.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use tritan::{Error, Options, Precision, Result, SyncMode};

/// One open database, shared by every binding handle on its directory. Dropping the last
/// reference closes it.
#[derive(Debug)]
pub struct Shared {
    /// The database.
    pub db: tritan::Db,
    /// Its canonical path.
    pub path: PathBuf,
    /// Its timestamp unit.
    pub precision: Precision,
    closed: AtomicBool,
}

impl Shared {
    /// Units per second.
    pub fn per_second(&self) -> i64 {
        self.precision.per_second()
    }

    /// Closes the database (once; later calls do nothing). Handles still referring to it get
    /// errors from then on.
    pub fn close(&self) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        let _open = registry()?;
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.db.close()
    }

    /// True once [`Shared::close`] has run.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        // The last handle went away. Under the registry lock: close (without close() before,
        // this checkpoints; losing that is harmless, the next open replays the log, so an error
        // is ignored), then remove this entry. Until then `connect` waits for the directory.
        let open = registry();
        if !self.closed.swap(true, Ordering::SeqCst) {
            let _ = self.db.close();
        }
        if let Ok(mut open) = open {
            let me: *const Shared = self;
            open.retain(|(_, w)| !std::ptr::eq(w.as_ptr(), me));
        }
    }
}

/// Databases opened here, by canonical path. An entry whose handle is gone is still closing:
/// its `Drop` removes it once the directory is free.
static OPEN: Mutex<Registry> = Mutex::new(Vec::new());

type Registry = Vec<(PathBuf, Weak<Shared>)>;

fn registry() -> Result<MutexGuard<'static, Registry>> {
    OPEN.lock()
        .map_err(|_| Error::Invalid("the handle registry is poisoned".into()))
}

/// The name of a precision: `s`, `ms`, `us` or `ns`.
pub fn precision_name(p: Precision) -> &'static str {
    match p {
        Precision::Seconds => "s",
        Precision::Millis => "ms",
        Precision::Micros => "us",
        Precision::Nanos => "ns",
    }
}

/// A precision from its name.
pub fn precision_of(s: &str) -> Result<Precision> {
    Ok(match s {
        "s" => Precision::Seconds,
        "ms" => Precision::Millis,
        "us" => Precision::Micros,
        "ns" => Precision::Nanos,
        _ => {
            return Err(Error::Invalid(format!(
                "precision {s:?}: expected \"s\", \"ms\", \"us\" or \"ns\""
            )));
        }
    })
}

/// Opens (or creates) the database in `path`, or returns the handle this process already has
/// on it. `precision` applies when the database is created; a different one is an error.
/// `sync` and `retention_days` apply only when this call opens the directory.
pub fn connect(
    path: &Path,
    precision: Option<Precision>,
    sync: Option<SyncMode>,
    retention_days: Option<u32>,
) -> Result<Arc<Shared>> {
    // Handles upgraded below are dropped after the registry guard (declared later, dropped
    // first): a last handle's Drop takes the registry lock.
    let mut seen: Vec<Arc<Shared>>;
    let mut open = loop {
        seen = Vec::new();
        let open = registry()?;
        let mut closing = false;
        if let Ok(canon) = std::fs::canonicalize(path) {
            for (_, w) in open.iter().filter(|(p, _)| *p == canon) {
                match w.upgrade() {
                    Some(s) => seen.push(s),
                    None => closing = true,
                }
            }
        }
        if let Some(shared) = seen.iter().find(|s| !s.is_closed()) {
            if let Some(p) = precision
                && p != shared.precision
            {
                return Err(Error::Invalid(format!(
                    "{} is open with precision {:?}, not {:?}",
                    path.display(),
                    precision_name(shared.precision),
                    precision_name(p)
                )));
            }
            return Ok(Arc::clone(shared));
        }
        if !closing {
            break open;
        }
        // The last handle on this directory is closing in another thread: let it finish.
        drop(open);
        std::thread::sleep(Duration::from_millis(1));
    };
    let mut opts = Options::default();
    if let Some(p) = precision {
        opts.precision = p;
    }
    if let Some(s) = sync {
        opts.sync = s;
    }
    opts.retention_days = retention_days;
    let db = tritan::Db::open(path, opts)?;
    let actual = db.precision()?;
    if let Some(p) = precision
        && p != actual
    {
        let _ = db.close();
        return Err(Error::Invalid(format!(
            "{} was created with precision {:?}, not {:?}",
            path.display(),
            precision_name(actual),
            precision_name(p)
        )));
    }
    let canon = std::fs::canonicalize(path)?;
    let shared = Arc::new(Shared {
        db,
        path: canon.clone(),
        precision: actual,
        closed: AtomicBool::new(false),
    });
    open.push((canon, Arc::downgrade(&shared)));
    Ok(shared)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    /// Threads reconnect, close and drop handles on one directory at once. A connect racing a
    /// close or a last drop must never find the directory still locked.
    #[test]
    fn connect_races_close_and_drop() {
        let dir = std::env::temp_dir().join(format!("tritan-handle-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        connect(&dir, Some(Precision::Millis), None, None)
            .unwrap()
            .close()
            .unwrap();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let dir = dir.clone();
                std::thread::spawn(move || {
                    for i in 0..25 {
                        let db = connect(&dir, None, None, None).unwrap();
                        // A write gives the close a checkpoint to do, widening its window.
                        // Another thread may have closed the shared handle already.
                        let line = format!("m v={i} {}", t * 1000 + i);
                        let _ = crate::ingest::write_lp(&db.db, line.as_bytes(), 1, 0);
                        // Half the rounds close explicitly, half only drop the handle.
                        if (t + i) % 2 == 0 {
                            db.close().unwrap();
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let db = connect(&dir, Some(Precision::Millis), None, None).unwrap();
        assert!(!db.is_closed());
        db.close().unwrap();
        drop(db);
        assert!(registry().unwrap().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
