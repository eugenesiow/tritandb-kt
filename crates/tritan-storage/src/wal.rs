//! Write-ahead log: files of 32 KiB pages holding CRC-protected record fragments.
//!
//! ```text
//! file:     wal/NNNNNNNNNNNNNNNN.wal, sequence numbers increasing
//! page:     32 KiB; a fragment never crosses a page; < 7 bytes left in a page are zero padding
//! fragment: crc u32 (CRC32C of len, type and data), len u16, type u8, data
//! type:     1 full | 2 first | 3 middle | 4 last (a record split across pages)
//! ```
//!
//! A reader stops at the first fragment that is incomplete, fails its CRC, or breaks the
//! first/middle/last sequence. That point is the end of the log: everything after it is a torn
//! write, which recovery truncates before appending anything new. Records carry consecutive
//! LSNs (see `record`), so a gap is detected as corruption rather than silently skipped.

use std::io;
use std::path::Path;
use tritan_format::io::{Io, IoFile};

pub(crate) const PAGE: usize = 32 << 10;
const HEADER: usize = 7;
const FULL: u8 = 1;
const FIRST: u8 = 2;
const MIDDLE: u8 = 3;
const LAST: u8 = 4;

pub(crate) fn file_name(seq: u64) -> String {
    format!("{seq:016}.wal")
}

pub(crate) fn parse_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".wal")?;
    if digits.len() == 16 && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

/// Appends `payload` as fragments to `out`, for a file currently `pos` bytes long.
fn frame(payload: &[u8], mut pos: usize, out: &mut Vec<u8>) {
    let mut rest = payload;
    let mut first = true;
    loop {
        let in_page = PAGE - pos % PAGE;
        if in_page < HEADER {
            out.resize(out.len() + in_page, 0);
            pos += in_page;
            continue;
        }
        let n = rest.len().min(in_page - HEADER);
        let last = n == rest.len();
        let ty = match (first, last) {
            (true, true) => FULL,
            (true, false) => FIRST,
            (false, true) => LAST,
            (false, false) => MIDDLE,
        };
        let start = out.len();
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.push(ty);
        out.extend_from_slice(&rest[..n]);
        let crc = tritan_format::crc32c(&out[start + 4..]);
        out[start..start + 4].copy_from_slice(&crc.to_le_bytes());
        pos += HEADER + n;
        rest = &rest[n..];
        first = false;
        if last {
            return;
        }
    }
}

/// Incremental WAL reader. Fragments never cross a page, so the file can be fed in chunks of
/// whole pages (the last chunk may end early) without holding it in memory.
#[derive(Debug, Default)]
pub(crate) struct Parser {
    /// File offset of the next chunk.
    pos: usize,
    /// End of the last complete record.
    valid: usize,
    partial: Option<Vec<u8>>,
    done: bool,
}

impl Parser {
    /// End of the last complete record seen so far.
    pub(crate) fn valid_len(&self) -> u64 {
        self.valid as u64
    }

    /// Feeds the next chunk; calls `f` with each complete record, without copying records that
    /// fit in one fragment. After the end of the log is found, further chunks are ignored.
    pub(crate) fn feed<E>(
        &mut self,
        chunk: &[u8],
        mut f: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        debug_assert!(
            self.done || self.pos.is_multiple_of(PAGE),
            "chunks must be whole pages"
        );
        let mut at = 0usize;
        while !self.done && at < chunk.len() {
            let pos = self.pos + at;
            let in_page = PAGE - pos % PAGE;
            if in_page < HEADER {
                at += in_page;
                continue;
            }
            let Some(h) = chunk.get(at..at + HEADER) else {
                self.done = true;
                break;
            };
            let len = usize::from(u16::from_le_bytes([h[4], h[5]]));
            let ty = h[6];
            let end = at + HEADER + len;
            if len > in_page - HEADER
                || end > chunk.len()
                || tritan_format::crc32c(&chunk[at + 4..end]).to_le_bytes() != h[..4]
            {
                self.done = true;
                break;
            }
            let body = &chunk[at + HEADER..end];
            match (ty, self.partial.as_mut()) {
                (FULL, None) => {
                    f(body)?;
                    self.valid = self.pos + end;
                }
                (FIRST, None) => self.partial = Some(body.to_vec()),
                (MIDDLE, Some(p)) => p.extend_from_slice(body),
                (LAST, Some(p)) => {
                    p.extend_from_slice(body);
                    if let Some(rec) = self.partial.take() {
                        f(&rec)?;
                    }
                    self.valid = self.pos + end;
                }
                _ => {
                    self.done = true;
                    break;
                }
            }
            at = end;
        }
        self.pos += chunk.len();
        Ok(())
    }
}

/// Parses a whole WAL image; see [`Parser`]. Returns the end of the last complete record.
#[cfg(test)]
fn parse<E>(data: &[u8], f: impl FnMut(&[u8]) -> Result<(), E>) -> Result<u64, E> {
    let mut p = Parser::default();
    p.feed(data, f)?;
    Ok(p.valid_len())
}

/// Appends records to one WAL file.
#[derive(Debug)]
pub(crate) struct WalWriter<F: IoFile> {
    file: F,
    len: u64,
    buf: Vec<u8>,
}

impl<F: IoFile> WalWriter<F> {
    /// Creates `dir/<seq>.wal` and makes its directory entry durable.
    pub(crate) fn create<I: Io<File = F>>(io: &I, dir: &Path, seq: u64) -> io::Result<Self> {
        let file = io.create_new(&dir.join(file_name(seq)))?;
        io.sync_dir(dir)?;
        Ok(WalWriter {
            file,
            len: 0,
            buf: Vec::new(),
        })
    }

    /// Appends one record (not durable until [`sync`](Self::sync)).
    pub(crate) fn append(&mut self, payload: &[u8]) -> io::Result<()> {
        self.buf.clear();
        frame(payload, self.len as usize, &mut self.buf);
        self.file.write_all_at(&self.buf, self.len)?;
        self.len += self.buf.len() as u64;
        Ok(())
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    struct Parsed {
        records: Vec<Vec<u8>>,
        valid_len: u64,
    }

    fn parse(data: &[u8]) -> Parsed {
        let mut records = Vec::new();
        let valid_len = super::parse(data, |r| {
            records.push(r.to_vec());
            Ok::<(), ()>(())
        })
        .unwrap();
        Parsed { records, valid_len }
    }

    fn log(records: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        for r in records {
            let pos = out.len();
            frame(r, pos, &mut out);
        }
        out
    }

    #[test]
    fn round_trip_across_pages_and_every_truncation() {
        let records: Vec<Vec<u8>> = [0usize, 1, 100, PAGE - 7, PAGE - 8, PAGE, 3 * PAGE + 5, 10]
            .iter()
            .enumerate()
            .map(|(i, &n)| (0..n).map(|j| (i * 31 + j) as u8).collect())
            .collect();
        let data = log(&records);
        let p = parse(&data);
        assert_eq!(p.records, records);
        assert_eq!(p.valid_len, data.len() as u64);
        // Every truncation yields a prefix of the records, ending exactly at a record end.
        let ends: Vec<usize> = (0..=records.len())
            .map(|k| log(&records[..k]).len())
            .collect();
        for cut in (0..data.len()).step_by(97).chain(ends.iter().copied()) {
            let p = parse(&data[..cut]);
            let k = p.records.len();
            assert_eq!(p.records, records[..k]);
            assert_eq!(p.valid_len as usize, ends[k]);
            assert!(ends[k] <= cut && (k == records.len() || ends[k + 1] > cut));
        }
    }

    #[test]
    fn corruption_stops_the_log() {
        let records: Vec<Vec<u8>> = (0..50).map(|i| vec![i as u8; 1000 + i * 100]).collect();
        let data = log(&records);
        for at in (0..data.len()).step_by(503) {
            let mut d = data.clone();
            d[at] ^= 0x10;
            let p = parse(&d);
            let k = p.records.len();
            assert_eq!(p.records, records[..k]);
            // Unless the flip hit page padding (never read), the log ends before the damage.
            assert!(p.valid_len as usize <= at || k == records.len());
        }
        assert!(parse(&vec![0u8; 3 * PAGE]).records.is_empty());
    }

    #[test]
    fn chunked_feeding_matches_whole() {
        let records: Vec<Vec<u8>> = (0..300)
            .map(|i| vec![i as u8; (i * 977) % (3 * PAGE)])
            .collect();
        let data = log(&records);
        for pages in [1, 2, 7] {
            for cut in [data.len(), data.len() - 5, data.len() / 2 + 3] {
                let mut p = Parser::default();
                let mut got = Vec::new();
                for chunk in data[..cut].chunks(pages * PAGE) {
                    p.feed(chunk, |r| {
                        got.push(r.to_vec());
                        Ok::<(), ()>(())
                    })
                    .unwrap();
                }
                let whole = parse(&data[..cut]);
                assert_eq!(got, whole.records);
                assert_eq!(p.valid_len(), whole.valid_len);
            }
        }
    }

    #[test]
    fn names() {
        assert_eq!(parse_name(&file_name(42)), Some(42));
        assert_eq!(parse_name("0000000000000042.wal.tmp"), None);
        assert_eq!(parse_name("42.wal"), None);
    }
}
