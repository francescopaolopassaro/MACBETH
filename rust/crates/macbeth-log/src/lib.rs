//! Append-only segmented log. One directory, segment files named by their first offset (`00000000000000000000.log`).
//! Standard library only, so the same code runs on Linux and Windows.

pub mod partitioned;
pub mod groups;

use macbeth_core::{decode_frame, encode_frame, Envelope, Record};
use std::sync::Arc;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

pub struct Log {
    dir: PathBuf,
    segment_max_bytes: u64,
    /// The open active segment. None only while `compact_in_place` swaps the directory.
    active: Option<File>,
    active_base: i64,
    active_size: u64,
    next_offset: i64,
    flusher: Option<(i64, Arc<File>)>,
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
        Ok(Self { dir, segment_max_bytes, active: Some(active), active_base, active_size: valid_len, next_offset, flusher: None })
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
        self.active_file()?.write_all(&frame)?;
        self.active_file()?.flush()?;
        self.active_size += frame.len() as u64;
        self.next_offset += 1;
        Ok(offset)
    }

    /// Appends with an explicit offset (used by compaction). The offset must not be below the next offset.
    pub fn append_at(&mut self, offset: i64, envelope: &Envelope) -> io::Result<()> {
        if offset < self.next_offset {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "offset is below the next offset"));
        }
        let frame = encode_frame(offset, envelope).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        if self.active_size > 0 && self.active_size + frame.len() as u64 > self.segment_max_bytes {
            self.roll(offset)?;
        }
        self.active_file()?.write_all(&frame)?;
        self.active_file()?.flush()?;
        self.active_size += frame.len() as u64;
        self.next_offset = offset + 1;
        Ok(())
    }

    /// Makes the next offset `next` by starting an empty segment at it. Used after compaction so that offsets are never reused.
    pub fn pad_to(&mut self, next: i64) -> io::Result<()> {
        if next > self.next_offset {
            self.roll(next)?;
            self.next_offset = next;
        }
        Ok(())
    }

    /// Drops every record from `offset` on (what a replica appended after its last snapshot).
    pub fn truncate_to(&mut self, offset: i64) -> io::Result<()> {
        if offset >= self.next_offset {
            return if offset == self.next_offset { Ok(()) } else { Err(io::Error::new(io::ErrorKind::InvalidData, "the log ends before that offset")) };
        }
        let dir = self.dir.clone();
        let segment_max_bytes = self.segment_max_bytes;
        let bases = segment_bases(&dir)?;
        self.active = None;
        self.flusher = None;
        // Whole segments from that offset on go; one stays, so that the numbering goes on.
        let keep = bases.iter().rposition(|&base| base < offset).unwrap_or(0);
        for &base in &bases[keep + 1..] {
            fs::remove_file(dir.join(segment_name(base)))?;
        }
        let path = dir.join(segment_name(bases[keep]));
        let mut bytes = Vec::new();
        File::open(&path)?.read_to_end(&mut bytes)?;
        let mut pos = 0;
        while pos < bytes.len() {
            match decode_frame(&bytes[pos..]) {
                Ok((record, used)) if record.offset < offset => pos += used,
                _ => break,
            }
        }
        OpenOptions::new().write(true).open(&path)?.set_len(pos as u64)?;
        *self = Log::open(&dir, segment_max_bytes)?;
        Ok(())
    }

    /// Forces to disk every segment that holds records from `offset` on.
    pub fn sync_from(&self, offset: i64) -> io::Result<()> {
        let bases = segment_bases(&self.dir)?;
        for (i, &base) in bases.iter().enumerate() {
            if bases.get(i + 1).is_none_or(|&next| next > offset) {
                OpenOptions::new().write(true).open(self.dir.join(segment_name(base)))?.sync_data()?;
            }
        }
        Ok(())
    }

    /// Records from `from`, at most `max`, of the one segment that holds it (so the memory used stays bounded).
    pub fn read_segment(&self, from: i64, max: usize) -> io::Result<Vec<Record>> {
        let next_base = segment_bases(&self.dir)?.into_iter().find(|&base| base > from);
        let limit = next_base.map_or(max, |next| max.min((next - from) as usize));
        self.read(from, limit)
    }

    /// First stored offset whose record time is at or after `timestamp_ms`. Timestamps are the server clock at write
    /// time, so they are non-decreasing: a binary search over the segments finds where to start, then one is scanned.
    pub fn first_offset_at_or_after(&self, timestamp_ms: i64) -> io::Result<Option<i64>> {
        let bases = segment_bases(&self.dir)?;
        let (mut low, mut high) = (0, bases.len());
        while low < high {
            let middle = (low + high) / 2;
            match self.read(bases[middle], 1)?.first() {
                Some(first) if first.envelope.timestamp_ms < timestamp_ms => low = middle + 1,
                _ => high = middle,
            }
        }
        // The last segment that starts before the time may still hold it.
        let Some(&start) = bases.get(low.saturating_sub(1)) else { return Ok(None) };
        let mut from = start;
        loop {
            let batch = self.read(from, 4096)?;
            if batch.is_empty() {
                return Ok(None);
            }
            if let Some(hit) = batch.iter().find(|r| r.envelope.timestamp_ms >= timestamp_ms) {
                return Ok(Some(hit.offset));
            }
            from = batch[batch.len() - 1].offset + 1;
        }
    }

    /// First offset still stored (0 for an empty log that never had segments).
    pub fn earliest_offset(&self) -> io::Result<i64> {
        Ok(segment_bases(&self.dir)?.first().copied().unwrap_or(self.next_offset))
    }

    /// Retention by size: deletes the oldest whole segments while the total size exceeds `max_total_bytes`.
    /// The active segment is never deleted. Returns the number of segments removed.
    pub fn retain_bytes(&mut self, max_total_bytes: u64) -> io::Result<usize> {
        let mut bases = segment_bases(&self.dir)?;
        let mut sizes: Vec<u64> = Vec::with_capacity(bases.len());
        for base in &bases {
            sizes.push(fs::metadata(self.dir.join(segment_name(*base)))?.len());
        }
        let mut total: u64 = sizes.iter().sum();
        let mut removed = 0;
        while bases.len() > 1 && total > max_total_bytes {
            let base = bases.remove(0);
            total -= sizes.remove(0);
            if base != self.active_base {
                fs::remove_file(self.dir.join(segment_name(base)))?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Retention by age: deletes the oldest whole segments whose last record is older than `max_age_ms` at `now_ms`.
    /// The active segment is never deleted. Returns the number of segments removed.
    pub fn retain_age(&mut self, now_ms: i64, max_age_ms: i64) -> io::Result<usize> {
        let bases = segment_bases(&self.dir)?;
        let cutoff = now_ms - max_age_ms;
        let mut removed = 0;
        for (i, base) in bases.iter().enumerate() {
            if *base == self.active_base || i + 1 == bases.len() {
                break;
            }
            let last = last_timestamp(&self.dir.join(segment_name(*base)))?;
            match last {
                Some(ts) if ts < cutoff => {
                    fs::remove_file(self.dir.join(segment_name(*base)))?;
                    removed += 1;
                }
                _ => break,
            }
        }
        Ok(removed)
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

    /// Refuses every further append until the log is opened again (a change was left half done).
    pub fn fault(&mut self) {
        self.active = None;
        self.flusher = None;
    }

    fn active_file(&mut self) -> io::Result<&mut File> {
        self.active.as_mut().ok_or_else(|| io::Error::other("log is closed: a compaction did not reopen it"))
    }

    /// Forces appended records to the disk. `append` alone survives a process crash; this also survives power loss.
    pub fn sync(&mut self) -> io::Result<()> {
        self.active_file()?.sync_data()
    }

    /// A handle to flush the active segment without holding the log. Earlier segments are flushed when the log rolls,
    /// so flushing this one makes every record appended so far durable. It is opened on its own, not duplicated:
    /// Windows serialises the operations of one open file, so a duplicate would make appends wait for the flush.
    pub fn sync_handle(&mut self) -> io::Result<Arc<File>> {
        self.active_file()?;
        if let Some((base, file)) = &self.flusher {
            if *base == self.active_base {
                return Ok(Arc::clone(file));
            }
        }
        let file = Arc::new(OpenOptions::new().write(true).open(self.dir.join(segment_name(self.active_base)))?);
        self.flusher = Some((self.active_base, Arc::clone(&file)));
        Ok(file)
    }

    /// Total size of all segment files, in bytes.
    pub fn total_bytes(&self) -> io::Result<u64> {
        let mut total = 0;
        for base in segment_bases(&self.dir)? {
            total += fs::metadata(self.dir.join(segment_name(base)))?.len();
        }
        Ok(total)
    }

    /// Compaction by key on this open log: closes the active segment, compacts the directory (see `compact`) and reopens it.
    /// Offsets are kept, so consumer groups and queued offsets stay valid. The log is reopened even when compaction fails.
    pub fn compact_in_place(&mut self) -> io::Result<()> {
        let dir = self.dir.clone();
        let segment_max_bytes = self.segment_max_bytes;
        self.active = None;
        self.flusher = None; // release the segment file so the directory can be swapped on every platform
        let result = compact(&dir, segment_max_bytes);
        *self = Log::open(&dir, segment_max_bytes)?;
        result
    }

    fn sync_all_segments(&self) -> io::Result<()> {
        for base in segment_bases(&self.dir)? {
            OpenOptions::new().write(true).open(self.dir.join(segment_name(base)))?.sync_all()?;
        }
        Ok(())
    }

    fn roll(&mut self, base: i64) -> io::Result<()> {
        // The segment being left is made durable here: `sync` only reaches the active one.
        if let Some(active) = &self.active {
            active.sync_data()?;
        }
        self.active = Some(OpenOptions::new().create(true).append(true).read(true).open(self.dir.join(segment_name(base)))?);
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
            // Offsets must increase; gaps are allowed (left behind by compaction).
            Ok((record, used)) if record.offset >= next => {
                pos += used;
                next = record.offset + 1;
            }
            _ => break,
        }
    }
    Ok((next, pos as u64))
}

/// Sorted first offsets of the segment files in `dir`.
fn segment_bases(dir: &Path) -> io::Result<Vec<i64>> {
    let mut bases: Vec<i64> = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_suffix(".log").map(str::to_owned)))
        .filter_map(|n| n.parse::<i64>().ok())
        .collect();
    bases.sort_unstable();
    Ok(bases)
}

/// Timestamp of the last complete record of a segment file, or None when it has no records.
fn last_timestamp(path: &Path) -> io::Result<Option<i64>> {
    let mut bytes = Vec::new();
    File::open(path)?.read_to_end(&mut bytes)?;
    let mut pos = 0usize;
    let mut last = None;
    while pos < bytes.len() {
        match decode_frame(&bytes[pos..]) {
            Ok((record, used)) => {
                last = Some(record.envelope.timestamp_ms);
                pos += used;
            }
            Err(_) => break,
        }
    }
    Ok(last)
}

/// Compaction by key: keeps the latest record of each key, drops keys whose latest record is a tombstone (empty payload),
/// keeps records without a key, and preserves offsets. The log is read in batches. The new log is built in a sibling
/// directory and then swapped in. Do not run it while readers use the same directory.
pub fn compact(dir: impl AsRef<Path>, segment_max_bytes: u64) -> io::Result<()> {
    let dir = dir.as_ref().to_path_buf();
    let next = {
        let src = Log::open(&dir, segment_max_bytes)?;
        let next = src.next_offset();
        let mut latest: HashMap<String, i64> = HashMap::new();
        let mut from = 0;
        loop {
            let batch = src.read(from, 4096)?;
            if batch.is_empty() {
                break;
            }
            for r in &batch {
                if let Some(key) = &r.envelope.key {
                    latest.insert(key.clone(), r.offset);
                }
            }
            from = batch[batch.len() - 1].offset + 1;
        }

        let tmp = PathBuf::from(format!("{}.compacting", dir.display()));
        let _ = fs::remove_dir_all(&tmp);
        {
            let mut out = Log::open(&tmp, segment_max_bytes)?;
            let mut from = 0;
            loop {
                let batch = src.read(from, 4096)?;
                if batch.is_empty() {
                    break;
                }
                for r in &batch {
                    let keep = match &r.envelope.key {
                        None => true,
                        Some(key) => latest.get(key) == Some(&r.offset) && !r.envelope.payload.is_empty(),
                    };
                    if keep {
                        out.append_at(r.offset, &r.envelope)?;
                    }
                }
                from = batch[batch.len() - 1].offset + 1;
            }
            out.pad_to(next)?;
            out.sync_all_segments()?;
        }
        next
    };
    let _ = next;

    let tmp = PathBuf::from(format!("{}.compacting", dir.display()));
    let old = PathBuf::from(format!("{}.old", dir.display()));
    let _ = fs::remove_dir_all(&old);
    fs::rename(&dir, &old)?;
    fs::rename(&tmp, &dir)?;
    fs::remove_dir_all(&old)?;
    Ok(())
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
    fn finds_the_first_offset_of_a_time_across_segments() {
        let dir = temp_dir("by-time");
        let mut log = Log::open(&dir, 64).unwrap();
        assert_eq!(log.first_offset_at_or_after(0).unwrap(), None);
        for i in 0..10 {
            // Two records for each time, so that equal times span segments.
            log.append(&Envelope::new("t", vec![b'x'; 20], 100 + i / 2 * 10)).unwrap();
        }
        assert!(segment_bases(&dir).unwrap().len() > 3);
        for (time, offset) in [(0, Some(0)), (100, Some(0)), (101, Some(2)), (110, Some(2)), (140, Some(8)), (141, None)] {
            assert_eq!(log.first_offset_at_or_after(time).unwrap(), offset, "time {time}");
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn truncates_to_an_offset_and_goes_on() {
        let dir = temp_dir("truncate-to");
        let mut log = Log::open(&dir, 64).unwrap();
        for i in 0..10 {
            log.append(&Envelope::new("t", vec![b'x'; 20], i)).unwrap();
        }
        log.sync_from(3).unwrap();
        assert!(log.truncate_to(11).is_err());
        for offset in [10, 7, 4, 0] {
            log.truncate_to(offset).unwrap();
            assert_eq!((log.next_offset(), log.read(0, 100).unwrap().len() as i64), (offset, offset));
        }
        assert_eq!(log.append(&Envelope::new("t", b"new".to_vec(), 1)).unwrap(), 0);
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

    #[test]
    fn retention_by_size_removes_oldest_segments_only() {
        let dir = temp_dir("ret-bytes");
        let mut log = Log::open(&dir, 64).unwrap();
        for i in 0..20 {
            log.append(&Envelope::new("t", vec![b'x'; 20], i)).unwrap();
        }
        let removed = log.retain_bytes(200).unwrap();
        assert!(removed > 0);
        assert!(log.earliest_offset().unwrap() > 0);
        assert_eq!(log.next_offset(), 20);
        assert_eq!(log.read(19, 1).unwrap()[0].offset, 19);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn retention_by_age_removes_old_segments() {
        let dir = temp_dir("ret-age");
        let mut log = Log::open(&dir, 64).unwrap();
        for i in 0..20 {
            log.append(&Envelope::new("t", vec![b'x'; 20], 1_000 + i)).unwrap();
        }
        let removed = log.retain_age(1_000 + 10_000, 5_000).unwrap();
        assert!(removed > 0);
        assert!(log.earliest_offset().unwrap() > 0);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn compaction_keeps_latest_per_key_and_never_reuses_offsets() {
        let dir = temp_dir("compact");
        {
            let mut log = Log::open(&dir, 128).unwrap();
            for i in 0..30 {
                let mut e = Envelope::new("state/t", format!("v{i}").into_bytes(), i);
                e.key = Some(format!("k{}", i % 3));
                log.append(&e).unwrap();
            }
            let mut tomb = Envelope::new("state/t", Vec::new(), 100);
            tomb.key = Some("k0".to_string());
            log.append(&tomb).unwrap();
        }

        compact(&dir, 128).unwrap();

        let log = Log::open(&dir, 128).unwrap();
        let all = log.read(0, 1000).unwrap();
        let keys: Vec<String> = all.iter().filter_map(|r| r.envelope.key.clone()).collect();
        assert!(!keys.iter().any(|k| k == "k0"), "tombstoned key must be gone");
        assert_eq!(all.iter().filter(|r| r.envelope.key.as_deref() == Some("k1")).last().unwrap().envelope.payload, b"v28".to_vec());
        assert_eq!(log.next_offset(), 31, "the next offset must survive compaction");
        fs::remove_dir_all(&dir).unwrap();
    }
}
