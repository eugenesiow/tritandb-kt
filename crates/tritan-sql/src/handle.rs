//! Opening a database from a language binding: one shared handle per directory and process.
//!
//! The engine's directory lock refuses a second open of a directory, even from the same
//! process, but notebooks re-run cells and tests reconnect. So a binding opens through
//! [`connect`], which hands back the live handle when the directory is already open here.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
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
        // The last handle went away without close(): checkpoint now. Losing this is harmless
        // (the next open replays the log), so an error is ignored.
        let _ = self.close();
    }
}

/// Open databases by canonical path.
static OPEN: Mutex<Vec<(PathBuf, Weak<Shared>)>> = Mutex::new(Vec::new());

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
    let mut open = OPEN
        .lock()
        .map_err(|_| Error::Invalid("the handle registry is poisoned".into()))?;
    open.retain(|(_, w)| w.strong_count() > 0);
    if let Ok(canon) = std::fs::canonicalize(path)
        && let Some(shared) = open
            .iter()
            .find(|(p, _)| *p == canon)
            .and_then(|(_, w)| w.upgrade())
            .filter(|s| !s.is_closed())
    {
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
        return Ok(shared);
    }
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
