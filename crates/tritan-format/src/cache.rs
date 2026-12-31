//! Bounded LRU cache of decoded blocks, keyed by `(file_id, offset, columns)`: a block decoded
//! with only some columns (a projection) is cached apart from the whole block.
//!
//! Memory stays predictable: entries are charged by
//! [`Block::heap_size`](crate::Block::heap_size) and the least recently used are evicted past
//! the byte budget. Loads run outside the lock, so a slow read never blocks other readers.
//!
//! A large cache is split into shards, each with its own lock, LRU list and share of the
//! budget, so parallel scans do not queue on one mutex. Eviction is least recently used within
//! a shard.

use crate::{Block, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

/// Cache key: segment file id, block offset, and the decoded columns as a bit mask of field ids
/// ([`ALL_COLUMNS`] for the whole block).
pub type Key = (u32, u64, u64);

/// The column mask of a whole block.
pub const ALL_COLUMNS: u64 = u64::MAX;

/// The column mask of a projection, or [`ALL_COLUMNS`] when a field id does not fit the mask.
pub fn column_mask(fields: &[u16]) -> u64 {
    fields
        .iter()
        .try_fold(0u64, |m, &f| (f < 63).then(|| m | 1 << f))
        .unwrap_or(ALL_COLUMNS)
}

#[derive(Debug, Default)]
struct Inner {
    map: HashMap<Key, (Arc<Block>, usize, u64)>,
    lru: BTreeMap<u64, Key>,
    tick: u64,
    used: usize,
    hits: u64,
    misses: u64,
}

/// Cache statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Bytes currently charged.
    pub used: usize,
    /// Entries currently cached.
    pub entries: usize,
    /// Lookups served from the cache.
    pub hits: u64,
    /// Lookups that loaded.
    pub misses: u64,
}

/// A thread-safe, byte-bounded LRU block cache.
#[derive(Debug)]
pub struct BlockCache {
    shards: Box<[Shard]>,
}

/// Smallest share of the budget a shard gets: a few typical blocks.
const MIN_SHARD_BYTES: usize = 4 << 20;
/// Most shards.
const MAX_SHARDS: usize = 16;

impl BlockCache {
    /// A cache holding at most `capacity` bytes of decoded blocks.
    pub fn new(capacity: usize) -> Self {
        let n = (capacity / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS);
        let shards = (0..n)
            .map(|i| Shard {
                // The remainder goes to the first shards, so the shares add up to `capacity`.
                capacity: capacity / n + usize::from(i < capacity % n),
                inner: Mutex::new(Inner::default()),
            })
            .collect();
        Self { shards }
    }

    fn shard(&self, key: &Key) -> &Shard {
        // Fibonacci hashing of the block's position; projections of a block share its shard.
        let h = (key.1 ^ (u64::from(key.0) << 40)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        &self.shards[(h >> 32) as usize % self.shards.len()]
    }

    /// The block for `key`, from the cache or else from `load` (whose errors are returned and
    /// not cached). A block larger than its shard's budget is returned but not kept.
    pub fn get_or_load(
        &self,
        key: Key,
        load: impl FnOnce() -> Result<Block>,
    ) -> Result<Arc<Block>> {
        self.shard(&key).get_or_load(key, load)
    }

    /// Drops every block of a segment file (after compaction replaces it).
    pub fn invalidate_file(&self, file_id: u32) {
        for s in &self.shards {
            s.invalidate_file(file_id);
        }
    }

    /// Usage and hit counts, summed over the shards.
    pub fn stats(&self) -> CacheStats {
        self.shards.iter().map(Shard::stats).fold(
            CacheStats {
                used: 0,
                entries: 0,
                hits: 0,
                misses: 0,
            },
            |a, b| CacheStats {
                used: a.used + b.used,
                entries: a.entries + b.entries,
                hits: a.hits + b.hits,
                misses: a.misses + b.misses,
            },
        )
    }
}

#[derive(Debug)]
struct Shard {
    capacity: usize,
    inner: Mutex<Inner>,
}

impl Shard {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // The cache holds no invariants a panicking thread could break mid-update that matter
        // for correctness beyond accounting, so recover from poisoning.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get_or_load(&self, key: Key, load: impl FnOnce() -> Result<Block>) -> Result<Arc<Block>> {
        {
            let mut g = self.lock();
            g.tick += 1;
            let tick = g.tick;
            if let Some((block, _, last)) = g.map.get_mut(&key) {
                let (block, old) = (Arc::clone(block), *last);
                *last = tick;
                g.lru.remove(&old);
                g.lru.insert(tick, key);
                g.hits += 1;
                return Ok(block);
            }
            g.misses += 1;
        }
        let block = Arc::new(load()?);
        let size = block.heap_size();
        if size > self.capacity {
            return Ok(block);
        }
        let mut g = self.lock();
        if let Some((existing, _, _)) = g.map.get(&key) {
            return Ok(Arc::clone(existing)); // another thread loaded it meanwhile
        }
        while g.used + size > self.capacity {
            let Some((_, victim)) = g.lru.pop_first() else {
                break;
            };
            if let Some((_, vsize, _)) = g.map.remove(&victim) {
                g.used -= vsize;
            }
        }
        g.tick += 1;
        let tick = g.tick;
        g.map.insert(key, (Arc::clone(&block), size, tick));
        g.lru.insert(tick, key);
        g.used += size;
        Ok(block)
    }

    /// Drops every cached block of `file_id` (e.g. after the file is deleted).
    fn invalidate_file(&self, file_id: u32) {
        let mut g = self.lock();
        let victims: Vec<(Key, usize, u64)> = g
            .map
            .iter()
            .filter(|(k, _)| k.0 == file_id)
            .map(|(k, v)| (*k, v.1, v.2))
            .collect();
        for (k, size, tick) in victims {
            g.map.remove(&k);
            g.lru.remove(&tick);
            g.used -= size;
        }
    }

    /// Current statistics.
    fn stats(&self) -> CacheStats {
        let g = self.lock();
        CacheStats {
            used: g.used,
            entries: g.map.len(),
            hits: g.hits,
            misses: g.misses,
        }
    }
}
