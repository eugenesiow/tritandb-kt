//! Deterministic simulation for TritanDB (`wiki/concepts/deterministic-simulation-testing.md`).
//!
//! [`SimIo`] is an in-memory file system that models exactly what POSIX promises about
//! durability, and nothing more:
//! - written data lives in a "page cache" until [`IoFile::sync_data`]; at a crash
//!   ([`SimIo::crash`]) each unsynced write independently survives, is lost, or is torn;
//! - directory entries (create, rename, remove, mkdir) become durable only at
//!   [`Io::sync_dir`] of their directory; at a crash a random prefix of the unsynced ones
//!   survives (metadata journals keep order);
//! - an fsync can fail, after which the unsynced data is partly lost even though reads still
//!   return it (the "fsyncgate" behaviour of Linux);
//! - a crash can be scheduled after any number of operations, so every crash point of a
//!   multi-step protocol (e.g. a checkpoint) is reachable;
//! - a process crash ([`SimIo::restart`]) keeps the page cache: recovery may read data that is
//!   not yet durable, so it must sync before claiming durability.
//!
//! Every random choice comes from one seeded generator, so a failing seed replays exactly,
//! provided the code under test issues I/O in a deterministic order.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tritan_format::io::{Clock, Io, IoFile, parent};

/// SplitMix64: small, fast, good enough for test-case generation.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// A generator for `seed`.
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    /// Next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`0` when `n == 0`).
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }

    /// True with probability `p`.
    pub fn chance(&mut self, p: f64) -> bool {
        p > 0.0 && ((self.next_u64() >> 11) as f64) < p * (1u64 << 53) as f64
    }
}

/// Fault probabilities per operation.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Faults {
    /// Probability that a `sync_data` fails.
    pub fsync_error: f64,
    /// Probability that a write fails after writing a strict prefix of its bytes.
    pub write_error: f64,
}

/// Counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimStats {
    /// Operations issued.
    pub ops: u64,
    /// Bytes passed to writes.
    pub bytes_written: u64,
    /// File and directory syncs.
    pub syncs: u64,
    /// Injected write and fsync errors.
    pub faults: u64,
}

#[derive(Debug, Clone)]
enum Pending {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Debug, Default)]
struct Inode {
    data: Vec<u8>,
    durable: Vec<u8>,
    pending: Vec<Pending>,
}

fn write_into(data: &mut Vec<u8>, offset: u64, bytes: &[u8]) {
    let start = offset as usize;
    if data.len() < start + bytes.len() {
        data.resize(start + bytes.len(), 0);
    }
    data[start..start + bytes.len()].copy_from_slice(bytes);
}

/// Directory id; the root is 0. Directories are inodes: removing a directory and creating
/// another with the same name yields a different directory, as on a real file system.
type DirId = u64;

#[derive(Debug, Clone)]
enum NsOp {
    Link(DirId, String, usize),
    Unlink(DirId, String),
    Rename(DirId, String, DirId, String),
    Mkdir(DirId, String, DirId),
    Rmdir(DirId, String),
}

impl NsOp {
    /// The directory whose sync makes this operation durable.
    fn dir(&self) -> DirId {
        match self {
            NsOp::Link(d, ..) | NsOp::Unlink(d, _) | NsOp::Mkdir(d, ..) | NsOp::Rmdir(d, _) => *d,
            NsOp::Rename(_, _, to, _) => *to,
        }
    }
}

fn is_root(p: &Path) -> bool {
    p.as_os_str().is_empty() || p == Path::new(".")
}

#[derive(Debug, Default, Clone)]
struct Namespace {
    files: BTreeMap<(DirId, String), usize>,
    dirs: BTreeMap<(DirId, String), DirId>,
}

impl Namespace {
    /// The directory at `path`, if it exists.
    fn resolve(&self, path: &Path) -> Option<DirId> {
        let mut id = 0;
        for c in path.components() {
            match c {
                std::path::Component::Normal(n) => {
                    id = *self.dirs.get(&(id, n.to_str()?.to_owned()))?;
                }
                std::path::Component::CurDir => {}
                _ => return None,
            }
        }
        Some(id)
    }

    /// (parent directory, name) of `path`, if the parent exists.
    fn split(&self, path: &Path) -> Option<(DirId, String)> {
        let name = path.file_name()?.to_str()?.to_owned();
        Some((self.resolve(parent(path))?, name))
    }

    fn apply(&mut self, op: &NsOp) {
        match op {
            NsOp::Link(d, n, ino) => {
                self.files.insert((*d, n.clone()), *ino);
            }
            NsOp::Unlink(d, n) => {
                self.files.remove(&(*d, n.clone()));
            }
            NsOp::Rename(fd, fname, td, tname) => {
                if let Some(ino) = self.files.remove(&(*fd, fname.clone())) {
                    self.files.insert((*td, tname.clone()), ino);
                }
            }
            NsOp::Mkdir(d, n, id) => {
                self.dirs.insert((*d, n.clone()), *id);
            }
            NsOp::Rmdir(d, n) => {
                // Contents become unreachable along with the directory.
                self.dirs.remove(&(*d, n.clone()));
            }
        }
    }

    /// Inodes of the files reachable under directory `id`.
    fn files_under(&self, id: DirId, out: &mut Vec<usize>) {
        out.extend(
            self.files
                .iter()
                .filter(|((d, _), _)| *d == id)
                .map(|(_, &i)| i),
        );
        for (_, &sub) in self.dirs.iter().filter(|((d, _), _)| *d == id) {
            self.files_under(sub, out);
        }
    }
}

#[derive(Debug)]
struct State {
    rng: Rng,
    faults: Faults,
    inodes: Vec<Inode>,
    ns: Namespace,
    durable_ns: Namespace,
    pending_ns: Vec<NsOp>,
    crash_after: Option<u64>,
    crashed: bool,
    next_dir: DirId,
    stats: SimStats,
    /// Paths locked by [`Io::try_lock`]: held in memory, like OS locks, so a crash (the
    /// process dying) releases them once their holders are dropped.
    locks: BTreeSet<PathBuf>,
}

/// A held simulated lock.
#[derive(Debug)]
struct SimLock {
    state: Arc<Mutex<State>>,
    path: PathBuf,
}

impl Drop for SimLock {
    fn drop(&mut self) {
        lock(&self.state).locks.remove(&self.path);
    }
}

fn err(kind: io::ErrorKind, msg: &str) -> io::Error {
    io::Error::new(kind, msg.to_owned())
}

impl State {
    fn tick(&mut self) -> io::Result<()> {
        if self.crashed {
            return Err(io::Error::other("simulated crash"));
        }
        if let Some(n) = &mut self.crash_after {
            if *n == 0 {
                self.crashed = true;
                return Err(io::Error::other("simulated crash"));
            }
            *n -= 1;
        }
        self.stats.ops += 1;
        Ok(())
    }

    fn ns_op(&mut self, op: NsOp) {
        self.ns.apply(&op);
        self.pending_ns.push(op);
    }

    fn split(&self, p: &Path) -> io::Result<(DirId, String)> {
        self.ns
            .split(p)
            .ok_or_else(|| err(io::ErrorKind::NotFound, "parent directory does not exist"))
    }

    fn exists(&self, key: &(DirId, String)) -> bool {
        self.ns.files.contains_key(key) || self.ns.dirs.contains_key(key)
    }
}

/// The simulated file system. Clones share state.
#[derive(Debug, Clone)]
pub struct SimIo {
    state: Arc<Mutex<State>>,
}

/// An open simulated file.
#[derive(Debug)]
pub struct SimFile {
    state: Arc<Mutex<State>>,
    ino: usize,
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SimIo {
    /// An empty file system whose random choices come from `seed`.
    pub fn new(seed: u64) -> Self {
        SimIo {
            state: Arc::new(Mutex::new(State {
                rng: Rng::new(seed ^ 0xD1B5_4A32_D192_ED03),
                faults: Faults::default(),
                inodes: Vec::new(),
                ns: Namespace::default(),
                durable_ns: Namespace::default(),
                pending_ns: Vec::new(),
                crash_after: None,
                crashed: false,
                next_dir: 1,
                stats: SimStats::default(),
                locks: BTreeSet::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// Sets fault probabilities.
    pub fn set_faults(&self, faults: Faults) {
        self.lock().faults = faults;
    }

    /// Schedules a crash: the next `n` operations succeed, then every operation fails until
    /// [`crash`](Self::crash) is called.
    pub fn crash_after(&self, n: u64) {
        self.lock().crash_after = Some(n);
    }

    /// True once a scheduled crash has fired.
    pub fn has_crashed(&self) -> bool {
        self.lock().crashed
    }

    /// Simulates power loss: unsynced data and directory entries are partly lost or torn, as
    /// described in the crate docs. Clears scheduled crashes; faults stay configured.
    pub fn crash(&self) {
        let mut guard = self.lock();
        let st = &mut *guard;
        for ino in &mut st.inodes {
            let mut d = std::mem::take(&mut ino.durable);
            for p in std::mem::take(&mut ino.pending) {
                if !st.rng.chance(0.5) {
                    continue;
                }
                match p {
                    Pending::Write(off, bytes) => {
                        let n = if st.rng.chance(0.25) {
                            st.rng.below(bytes.len() as u64) as usize
                        } else {
                            bytes.len()
                        };
                        write_into(&mut d, off, &bytes[..n]);
                    }
                    Pending::SetLen(len) => d.resize(len as usize, 0),
                }
            }
            ino.data.clone_from(&d);
            ino.durable = d;
        }
        let keep = st.rng.below(st.pending_ns.len() as u64 + 1) as usize;
        for op in std::mem::take(&mut st.pending_ns).iter().take(keep) {
            st.durable_ns.apply(op);
        }
        st.ns = st.durable_ns.clone();
        st.crash_after = None;
        st.crashed = false;
    }

    /// Simulates a process crash without power loss: open handles die and scheduled crashes
    /// clear, but the page cache survives, so unsynced data stays readable and stays at risk
    /// until synced (a later [`crash`](Self::crash) can still lose it).
    pub fn restart(&self) {
        let mut st = self.lock();
        st.crash_after = None;
        st.crashed = false;
    }

    /// Counters since creation.
    pub fn stats(&self) -> SimStats {
        self.lock().stats
    }

    /// Sum of the current sizes of all files under `dir` (recursively).
    pub fn disk_usage(&self, dir: &Path) -> u64 {
        let st = self.lock();
        let mut inodes = Vec::new();
        if let Some(id) = st.ns.resolve(dir) {
            st.ns.files_under(id, &mut inodes);
        }
        inodes.iter().map(|&i| st.inodes[i].data.len() as u64).sum()
    }
}

impl IoFile for SimFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let mut st = lock(&self.state);
        st.tick()?;
        let data = &st.inodes[self.ino].data;
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        match start
            .checked_add(buf.len())
            .and_then(|end| data.get(start..end))
        {
            Some(src) => {
                buf.copy_from_slice(src);
                Ok(())
            }
            None => Err(err(io::ErrorKind::UnexpectedEof, "read past end of file")),
        }
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut guard = lock(&self.state);
        let st = &mut *guard;
        st.tick()?;
        st.stats.bytes_written += buf.len() as u64;
        let (n, fail) = if st.rng.chance(st.faults.write_error) {
            st.stats.faults += 1;
            (st.rng.below(buf.len() as u64) as usize, true)
        } else {
            (buf.len(), false)
        };
        let ino = &mut st.inodes[self.ino];
        write_into(&mut ino.data, offset, &buf[..n]);
        ino.pending.push(Pending::Write(offset, buf[..n].to_vec()));
        if fail {
            Err(io::Error::other("injected write error"))
        } else {
            Ok(())
        }
    }

    fn sync_data(&self) -> io::Result<()> {
        let mut guard = lock(&self.state);
        let st = &mut *guard;
        st.tick()?;
        st.stats.syncs += 1;
        if st.rng.chance(st.faults.fsync_error) {
            st.stats.faults += 1;
            // The kernel drops the dirty pages it failed to write: some unsynced writes are lost
            // for good even though reads still return them.
            let pending = std::mem::take(&mut st.inodes[self.ino].pending);
            let mut d = std::mem::take(&mut st.inodes[self.ino].durable);
            for p in pending {
                if st.rng.chance(0.5) {
                    match p {
                        Pending::Write(off, bytes) => write_into(&mut d, off, &bytes),
                        Pending::SetLen(len) => d.resize(len as usize, 0),
                    }
                }
            }
            st.inodes[self.ino].durable = d;
            return Err(io::Error::other("injected fsync error"));
        }
        let ino = &mut st.inodes[self.ino];
        ino.durable.clone_from(&ino.data);
        ino.pending.clear();
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        let mut st = lock(&self.state);
        st.tick()?;
        Ok(st.inodes[self.ino].data.len() as u64)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut st = lock(&self.state);
        st.tick()?;
        let ino = &mut st.inodes[self.ino];
        ino.data.resize(len as usize, 0);
        ino.pending.push(Pending::SetLen(len));
        Ok(())
    }
}

impl Io for SimIo {
    type File = SimFile;

    fn try_lock(&self, path: &Path) -> io::Result<Option<tritan_format::io::LockGuard>> {
        if !self.lock().locks.insert(path.to_path_buf()) {
            return Ok(None);
        }
        Ok(Some(Box::new(SimLock {
            state: Arc::clone(&self.state),
            path: path.to_path_buf(),
        })))
    }

    fn create_new(&self, path: &Path) -> io::Result<SimFile> {
        let mut st = self.lock();
        st.tick()?;
        let key = st.split(path)?;
        if st.exists(&key) {
            return Err(err(io::ErrorKind::AlreadyExists, "file exists"));
        }
        st.inodes.push(Inode::default());
        let ino = st.inodes.len() - 1;
        st.ns_op(NsOp::Link(key.0, key.1, ino));
        Ok(SimFile {
            state: Arc::clone(&self.state),
            ino,
        })
    }

    fn open(&self, path: &Path) -> io::Result<SimFile> {
        let mut st = self.lock();
        st.tick()?;
        match st.ns.split(path).and_then(|k| st.ns.files.get(&k).copied()) {
            Some(ino) => Ok(SimFile {
                state: Arc::clone(&self.state),
                ino,
            }),
            None => Err(err(io::ErrorKind::NotFound, "no such file")),
        }
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.tick()?;
        let src = st.split(from)?;
        if !st.ns.files.contains_key(&src) {
            return Err(err(io::ErrorKind::NotFound, "no such file"));
        }
        let dst = st.split(to)?;
        if st.ns.dirs.contains_key(&dst) {
            return Err(err(io::ErrorKind::AlreadyExists, "target is a directory"));
        }
        st.ns_op(NsOp::Rename(src.0, src.1, dst.0, dst.1));
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.tick()?;
        let key = st.split(path)?;
        if !st.ns.files.contains_key(&key) {
            return Err(err(io::ErrorKind::NotFound, "no such file"));
        }
        st.ns_op(NsOp::Unlink(key.0, key.1));
        Ok(())
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.tick()?;
        if is_root(path) {
            return Err(err(io::ErrorKind::AlreadyExists, "directory exists"));
        }
        let key = st.split(path)?;
        if st.exists(&key) {
            return Err(err(io::ErrorKind::AlreadyExists, "directory exists"));
        }
        let id = st.next_dir;
        st.next_dir += 1;
        st.ns_op(NsOp::Mkdir(key.0, key.1, id));
        Ok(())
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.tick()?;
        let key = st.split(path)?;
        if is_root(path) || !st.ns.dirs.contains_key(&key) {
            return Err(err(io::ErrorKind::NotFound, "no such directory"));
        }
        st.ns_op(NsOp::Rmdir(key.0, key.1));
        Ok(())
    }

    fn list_dir(&self, path: &Path) -> io::Result<Vec<(String, bool)>> {
        let mut st = self.lock();
        st.tick()?;
        let id = st
            .ns
            .resolve(path)
            .ok_or_else(|| err(io::ErrorKind::NotFound, "no such directory"))?;
        let mut out: Vec<(String, bool)> = st
            .ns
            .files
            .keys()
            .filter(|(d, _)| *d == id)
            .map(|(_, n)| (n.clone(), false))
            .chain(
                st.ns
                    .dirs
                    .keys()
                    .filter(|(d, _)| *d == id)
                    .map(|(_, n)| (n.clone(), true)),
            )
            .collect();
        out.sort();
        Ok(out)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut guard = self.lock();
        let st = &mut *guard;
        st.tick()?;
        st.stats.syncs += 1;
        let id = st
            .ns
            .resolve(dir)
            .ok_or_else(|| err(io::ErrorKind::NotFound, "no such directory"))?;
        let (now, later): (Vec<NsOp>, Vec<NsOp>) = std::mem::take(&mut st.pending_ns)
            .into_iter()
            .partition(|op| op.dir() == id);
        for op in &now {
            st.durable_ns.apply(op);
        }
        st.pending_ns = later;
        Ok(())
    }
}

/// A manual clock. Clones share state.
#[derive(Debug, Clone, Default)]
pub struct SimClock {
    now_ms: Arc<AtomicI64>,
    mono_ns: Arc<AtomicU64>,
}

impl SimClock {
    /// A clock reading `now_ms` (wall) and 0 (monotonic).
    pub fn new(now_ms: i64) -> Self {
        SimClock {
            now_ms: Arc::new(AtomicI64::new(now_ms)),
            mono_ns: Arc::default(),
        }
    }

    /// Moves both clocks forward by `ms` milliseconds.
    pub fn advance_ms(&self, ms: u64) {
        self.now_ms
            .fetch_add(i64::try_from(ms).unwrap_or(i64::MAX), Ordering::Relaxed);
        self.mono_ns
            .fetch_add(ms.saturating_mul(1_000_000), Ordering::Relaxed);
    }
}

impl Clock for SimClock {
    fn now_ms(&self) -> i64 {
        self.now_ms.load(Ordering::Relaxed)
    }

    fn monotonic_ns(&self) -> u64 {
        self.mono_ns.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn unsynced_data_and_entries_can_be_lost() {
        let mut lost_entry = false;
        let mut lost_data = false;
        for seed in 0..64 {
            let io = SimIo::new(seed);
            let f = io.create_new(Path::new("a")).unwrap();
            f.write_all_at(b"hello", 0).unwrap();
            io.crash();
            match io.open(Path::new("a")) {
                Err(_) => lost_entry = true,
                Ok(f) => lost_data |= f.len().unwrap() < 5,
            }
        }
        assert!(lost_entry && lost_data);
    }

    #[test]
    fn synced_data_and_entries_survive() {
        for seed in 0..64 {
            let io = SimIo::new(seed);
            io.create_dir(Path::new("d")).unwrap();
            io.sync_dir(Path::new(".")).unwrap();
            io.write_atomic(Path::new("d/m"), b"v1").unwrap();
            let f = io.open(Path::new("d/m")).unwrap();
            f.write_all_at(b"xx", 2).unwrap(); // unsynced extension
            drop(f);
            io.crash();
            let data = io.read(Path::new("d/m")).unwrap();
            assert!(data.starts_with(b"v1"), "seed {seed}");
            assert_eq!(
                io.list_dir(Path::new("d")).unwrap(),
                [("m".to_owned(), false)]
            );
        }
    }

    #[test]
    fn directories_are_inodes() {
        // Removing a directory and creating another with the same name must not let the old
        // removal wipe files made durable in the new one.
        for seed in 0..32 {
            let io = SimIo::new(seed);
            io.create_dir(Path::new("d")).unwrap();
            io.sync_dir(Path::new(".")).unwrap();
            io.remove_dir_all(Path::new("d")).unwrap();
            io.create_dir(Path::new("d")).unwrap();
            io.write_atomic(Path::new("d/f"), b"x").unwrap();
            io.sync_dir(Path::new(".")).unwrap();
            io.crash();
            assert_eq!(io.read(Path::new("d/f")).unwrap(), b"x", "seed {seed}");
        }
    }

    #[test]
    fn restart_keeps_the_page_cache_at_risk() {
        let mut lost = false;
        for seed in 0..64 {
            let io = SimIo::new(seed);
            io.write_atomic(Path::new("f"), b"").unwrap();
            io.open(Path::new("f"))
                .unwrap()
                .write_all_at(b"abc", 0)
                .unwrap();
            io.restart();
            assert_eq!(io.read(Path::new("f")).unwrap(), b"abc"); // still readable
            io.crash();
            lost |= io.read(Path::new("f")).unwrap() != b"abc"; // but never synced
        }
        assert!(lost);
    }

    #[test]
    fn scheduled_crash_fails_everything_until_crash() {
        let io = SimIo::new(1);
        io.crash_after(1);
        assert!(io.create_dir(Path::new("x")).is_ok());
        assert!(io.create_dir(Path::new("y")).is_err());
        assert!(io.list_dir(Path::new(".")).is_err());
        assert!(io.has_crashed());
        io.crash();
        assert!(io.list_dir(Path::new(".")).is_ok());
    }
}
