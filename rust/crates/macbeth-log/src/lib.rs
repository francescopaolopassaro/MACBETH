//! Append-only segmented log. One directory, segment files named by their first offset (`00000000000000000000.log`).
//! Standard library only, so the same code runs on Linux and Windows.

use macbeth_core::{decode_frame, encode_frame, Envelope, Record};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

pub struct Log {
    dir: PathBuf,
    segment_max_bytes: u64,
    active: File,
    active_base: i64,
    active_size: u64,
    next_offset: i64,
}

fn segment_name(base: i64) -> String {
    format!("{base:020}.log")
}

impl Log {
    /// Opens (or creates) the log in `dir`, recovering the tail of the newest segment.
    pub fn open(dir: impl AsRef<Path>, segment_max_bytes: u64) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let mut bases: Vec<i64> = fs::read_dir(&dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_suffix(".log").map(str::to_owned)))
            .filter_map(|n| n.parse::<i64>().ok())
            .collect();
        bases.sort_unstable();

        let (active_base, next_offset, valid_len) = match bases.last() {
            None => (0, 0, 0),
            Some(&base) => {
                let (next, valid) = scan_segment(&dir.join(segment_name(base)), base)?;
                (base, next, valid)
            }
        };

        let path = dir.join(segment_name(active_base));
        // Drop a torn tail left by a crash. Truncation needs a write handle (append-only handles cannot truncate on Windows).
        if path.exists() && fs::metadata(&path)?.len() != valid_len {
            OpenOptions::new().write(true).open(&path)?.set_len(valid_len)?;
        }
        let active = OpenOptions::new().create(true).append(true).read(true).open(&path)?;
        Ok(Self { dir, segment_max_bytes, active, active_base, active_size: valid_len, next_offset })
    }

    pub fn next_offset(&self) -> i64 {
        self.next_offset
    }

    /// Appends a record and returns its offset.
    pub fn append(&mut self, envelope: &Envelope) -> io::Result<i64> {
        let offset = self.next_offset;
        let frame = encode_frame(offset, envelope).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        if self.active_size > 0 && self.active_size + frame.len() as u64 > self.segment_max_bytes {
            self.roll(offset)?;
        }
        self.active.write_all(&frame)?;
        self.active.flush()?;
        self.active_size += frame.len() as u64;
        self.next_offset += 1;
        Ok(offset)
    }

    /// Reads up to `max` records starting at `from` (inclusive).
    pub fn read(&self, from: i64, max: usize) -> io::Result<Vec<Record>> {
        let mut bases: Vec<i64> = fs::read_dir(&self.dir)?
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_suffix(".log").map(str::to_owned)))
            .filter_map(|n| n.parse::<i64>().ok())
            .collect();
        bases.sort_unstable();
        let mut out = Vec::new();
        for (i, base) in bases.iter().enumerate() {
            let next_base = bases.get(i + 1).copied().unwrap_or(i64::MAX);
            if next_base <= from {
                continue;
            }
            let mut bytes = Vec::new();
            File::open(self.dir.join(segment_name(*base)))?.read_to_end(&mut bytes)?;
            let mut pos = 0;
            while pos < bytes.len() && out.len() < max {
                let (record, used) = decode_frame(&bytes[pos..]).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                pos += used;
                if record.offset >= from {
                    out.push(record);
                }
            }
            if out.len() >= max {
                break;
            }
        }
        Ok(out)
    }

    fn roll(&mut self, base: i64) -> io::Result<()> {
        self.active = OpenOptions::new().create(true).append(true).read(true).open(self.dir.join(segment_name(base)))?;
        self.active_base = base;
        self.active_size = 0;
        Ok(())
    }
}

/// Returns (next offset, valid byte length). Stops at the first torn or corrupt frame.
fn scan_segment(path: &Path, base: i64) -> io::Result<(i64, u64)> {
    let mut bytes = Vec::new();
    File::open(path)?.read_to_end(&mut bytes)?;
    let mut pos = 0usize;
    let mut next = base;
    while pos < bytes.len() {
        match decode_frame(&bytes[pos..]) {
            Ok((record, used)) if record.offset == next => {
                pos += used;
                next += 1;
            }
            _ => break,
        }
    }
    Ok((next, pos as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("macbeth-log-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn append_read_and_reopen() {
        let dir = temp_dir("reopen");
        {
            let mut log = Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap();
            assert_eq!(log.append(&Envelope::new("a/b", b"1".to_vec(), 1)).unwrap(), 0);
            assert_eq!(log.append(&Envelope::new("a/c", b"2".to_vec(), 2)).unwrap(), 1);
        }
        let mut log = Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap();
        assert_eq!(log.next_offset(), 2);
        assert_eq!(log.append(&Envelope::new("a/d", b"3".to_vec(), 3)).unwrap(), 2);
        let records = log.read(1, 10).unwrap();
        assert_eq!(records.iter().map(|r| r.offset).collect::<Vec<_>>(), vec![1, 2]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn rolls_segments_and_reads_across_them() {
        let dir = temp_dir("roll");
        let mut log = Log::open(&dir, 64).unwrap();
        for i in 0..10 {
            log.append(&Envelope::new("t", vec![b'x'; 20], i)).unwrap();
        }
        let all = log.read(0, 100).unwrap();
        assert_eq!(all.len(), 10);
        assert_eq!(all.last().unwrap().offset, 9);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn torn_tail_is_truncated_on_open() {
        let dir = temp_dir("torn");
        {
            let mut log = Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap();
            log.append(&Envelope::new("t", b"ok".to_vec(), 1)).unwrap();
        }
        let path = dir.join(segment_name(0));
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0x10, 0x00, 0x00]).unwrap();
        drop(f);
        let mut log = Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap();
        assert_eq!(log.next_offset(), 1);
        assert_eq!(log.append(&Envelope::new("t", b"next".to_vec(), 2)).unwrap(), 1);
        assert_eq!(log.read(0, 10).unwrap().len(), 2);
        fs::remove_dir_all(&dir).unwrap();
    }
}
