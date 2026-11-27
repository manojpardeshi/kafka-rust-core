//! One partition's append-only Kafka magic-2 record batches. The owner serializes writers.
//! The batch index is derived from the segment files and can be rebuilt on every restart.
pub(crate) mod batch;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use batch::Summary;

#[derive(Debug)]
struct Entry {
    base: i64,
    segment: i64,
    position: u64,
    bytes: usize,
    max_timestamp: i64,
}

#[derive(Debug)]
pub struct Log {
    dir: PathBuf,
    segment_bytes: u64,
    active: File,
    active_base: i64,
    active_size: u64,
    index: Vec<Entry>,
    end: i64,
    poisoned: bool,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn segment_path(dir: &Path, base: i64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

pub(crate) fn ensure_directory(dir: &Path) -> io::Result<()> {
    if dir.as_os_str().is_empty() || dir.is_dir() {
        return Ok(());
    }
    let parent = dir.parent().unwrap_or_else(|| Path::new("."));
    ensure_directory(parent)?;
    match fs::create_dir(dir) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && dir.is_dir() => (),
        Err(e) => return Err(e),
    }
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    File::open(parent)?.sync_all()
}

fn new_segment(dir: &Path, base: i64) -> io::Result<File> {
    let file = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(segment_path(dir, base))?;
    File::open(dir)?.sync_all()?;
    Ok(file)
}

fn next_offset(base: i64, count: i32) -> io::Result<i64> {
    base.checked_add(i64::from(count))
        .ok_or_else(|| invalid("partition offset overflow"))
}

struct PreparedBatch<'a> {
    base: i64,
    raw: &'a [u8],
    max_timestamp: i64,
}

fn prepare_batches(mut batches: &[u8], mut end: i64) -> io::Result<(Vec<PreparedBatch<'_>>, i64)> {
    if batches.is_empty() {
        return Err(invalid("empty record set"));
    }
    let mut prepared = Vec::new();
    while !batches.is_empty() {
        let length = batch::length(batches)?;
        let (raw, rest) = batches
            .split_at_checked(length)
            .ok_or_else(|| invalid("truncated record batch"))?;
        let summary = batch::validate(raw, |_, _| ())?;
        prepared.push(PreparedBatch {
            base: end,
            raw,
            max_timestamp: summary.max_timestamp,
        });
        end = next_offset(end, summary.count)?;
        batches = rest;
    }
    Ok((prepared, end))
}

/// Validate the entire record set at the intended partition offset before replication.
pub(crate) fn validate_append(batches: &[u8], end: i64) -> io::Result<()> {
    prepare_batches(batches, end).map(|_| ())
}

impl Log {
    pub fn open(dir: &Path, segment_bytes: u64) -> io::Result<Self> {
        if segment_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment size must be positive",
            ));
        }
        ensure_directory(dir)?;
        let mut segments = Vec::new();
        for item in fs::read_dir(dir)? {
            let path = item?.path();
            if path.extension().is_none_or(|ext| ext != "log") {
                continue;
            }
            let base = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or_else(|| invalid("invalid segment name"))?;
            if base < 0 || segment_path(dir, base) != path {
                return Err(invalid("invalid segment name"));
            }
            segments.push(base);
        }
        segments.sort_unstable();
        let mut index = Vec::new();
        let mut end = 0;
        let (active_base, active_size, active) = if let Some(&active_base) = segments.last() {
            let mut active_size = 0;
            for base in segments {
                if base != end {
                    return Err(invalid("gap or overlap between segments"));
                }
                let is_active = base == active_base;
                let size = recover_segment(dir, base, is_active, &mut index, &mut end)?;
                if is_active {
                    active_size = size;
                } else if size == 0 {
                    return Err(invalid("empty sealed segment"));
                }
            }
            let active = OpenOptions::new()
                .append(true)
                .open(segment_path(dir, active_base))?;
            (active_base, active_size, active)
        } else {
            (0, 0, new_segment(dir, 0)?)
        };
        Ok(Self {
            dir: dir.to_owned(),
            segment_bytes,
            active,
            active_base,
            active_size,
            index,
            end,
            poisoned: false,
        })
    }

    pub fn end_offset(&self) -> i64 {
        self.end
    }

    fn healthy(&self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "partition write failed; reopen for recovery",
            ));
        }
        Ok(())
    }

    pub fn append(&mut self, batches: &[u8]) -> io::Result<i64> {
        self.append_at_epoch(batches, 0)
    }

    pub(crate) fn append_at_epoch(&mut self, batches: &[u8], epoch: i32) -> io::Result<i64> {
        self.healthy()?;
        let first = self.end;
        let (prepared, end) = prepare_batches(batches, first)?;
        let mut entries = Vec::with_capacity(prepared.len());
        let write_result = (|| -> io::Result<()> {
            for PreparedBatch {
                base,
                raw,
                max_timestamp,
            } in prepared
            {
                let size = raw.len() as u64;
                if self.active_size > 0
                    && size > self.segment_bytes.saturating_sub(self.active_size)
                {
                    self.active.sync_all()?;
                    self.active = new_segment(&self.dir, base)?;
                    self.active_base = base;
                    self.active_size = 0;
                }
                // Kafka's CRC starts at attributes (byte 21). Assign the offset and
                // partition leader epoch while preserving the batch length and checksum.
                let mut header = [0; 16];
                header[..8].copy_from_slice(&base.to_be_bytes());
                header[8..12].copy_from_slice(&raw[8..12]);
                header[12..].copy_from_slice(&epoch.to_be_bytes());
                self.active.write_all(&header)?;
                self.active.write_all(&raw[16..])?;
                entries.push(Entry {
                    base,
                    segment: self.active_base,
                    position: self.active_size,
                    bytes: raw.len(),
                    max_timestamp,
                });
                self.active_size += size;
            }
            self.active.sync_all()
        })();
        if let Err(error) = write_result {
            // A write or fsync can fail with an unknown number of bytes on disk. Recovery
            // reconciles the physical tail before this partition can accept another append.
            self.poisoned = true;
            return Err(error);
        }
        self.index.extend(entries);
        self.end = end;
        Ok(first)
    }

    /// Return complete batches, including the batch containing the requested offset.
    /// The first batch may exceed a positive byte budget so consumers can make progress.
    pub fn fetch(&self, offset: i64, max_bytes: usize) -> io::Result<Vec<u8>> {
        self.healthy()?;
        if !(0..=self.end).contains(&offset) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "offset out of range",
            ));
        }
        if offset == self.end || max_bytes == 0 {
            return Ok(Vec::new());
        }
        let start = self.index.partition_point(|entry| entry.base <= offset) - 1;
        let mut records = Vec::new();
        let mut reader = None;
        for entry in &self.index[start..] {
            if !records.is_empty() && entry.bytes > max_bytes.saturating_sub(records.len()) {
                break;
            }
            if reader
                .as_ref()
                .is_none_or(|(base, _)| *base != entry.segment)
            {
                let mut file = File::open(segment_path(&self.dir, entry.segment))?;
                file.seek(SeekFrom::Start(entry.position))?;
                reader = Some((entry.segment, file));
            }
            let start = records.len();
            records.resize(start + entry.bytes, 0);
            reader
                .as_mut()
                .unwrap()
                .1
                .read_exact(&mut records[start..])?;
        }
        Ok(records)
    }

    /// Kafka ListOffsets returns (timestamp, offset), with sentinel timestamps for bounds.
    pub fn offset_at(&self, timestamp: i64) -> io::Result<(i64, i64)> {
        self.healthy()?;
        let target = match timestamp {
            -2 => return Ok((-1, 0)),
            -1 => return Ok((-1, self.end)),
            -3 => match self.index.iter().map(|e| e.max_timestamp).max() {
                Some(max) => max,
                None => return Ok((-1, -1)),
            },
            t if t >= 0 => t,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unsupported timestamp",
                ));
            }
        };
        let Some(entry) = self.index.iter().find(|e| e.max_timestamp >= target) else {
            return Ok((-1, -1));
        };
        let mut file = File::open(segment_path(&self.dir, entry.segment))?;
        file.seek(SeekFrom::Start(entry.position))?;
        let mut raw = vec![0; entry.bytes];
        file.read_exact(&mut raw)?;
        let mut found = None;
        batch::validate(&raw, |delta, ts| {
            if ts >= target && found.is_none() {
                found = Some((ts, entry.base + i64::from(delta)));
            }
        })?;
        found.ok_or_else(|| invalid("timestamp index disagrees with segment"))
    }
}

fn recover_segment(
    dir: &Path,
    base: i64,
    active: bool,
    index: &mut Vec<Entry>,
    end: &mut i64,
) -> io::Result<u64> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(active)
        .open(segment_path(dir, base))?;
    let size = file.metadata()?.len();
    let mut position = 0;
    while position < size {
        let remaining = size - position;
        if remaining < batch::PREFIX as u64 {
            break;
        }
        let mut prefix = [0_u8; batch::PREFIX];
        file.read_exact(&mut prefix)?;
        if i64::from_be_bytes(prefix[..8].try_into().unwrap()) != *end {
            return Err(invalid("noncontiguous batch base offset"));
        }
        let bytes = batch::length(&prefix)?;
        if bytes as u64 > remaining {
            // A partial payload may be discarded only from the final segment.
            break;
        }
        let mut raw = vec![0; bytes];
        raw[..batch::PREFIX].copy_from_slice(&prefix);
        file.read_exact(&mut raw[batch::PREFIX..])?;
        let Summary {
            count,
            max_timestamp,
        } = batch::validate(&raw, |_, _| ())?;
        index.push(Entry {
            base: *end,
            segment: base,
            position,
            bytes,
            max_timestamp,
        });
        *end = next_offset(*end, count)?;
        position += bytes as u64;
    }
    if position != size {
        if !active {
            return Err(invalid("incomplete batch in sealed segment"));
        }
        file.set_len(position)?;
        file.sync_all()?;
    }
    Ok(position)
}

#[cfg(test)]
mod tests;
