use super::command::Command;
use crate::broker::Topic;
use crate::storage::Log;
use std::collections::{BTreeMap, btree_map::Entry};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

/// The broker holds the exclusive lock on the cluster- and node-identified data directory.
/// Only reset the segment tree in a cache with the ownership marker we created.
fn cache_path(data_dir: &Path, node: i32) -> io::Result<PathBuf> {
    let root = data_dir.join("replica-cache-v1");
    match fs::create_dir(&root) {
        Ok(()) => (),
        Err(e)
            if e.kind() == io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&root)?.is_dir() => {}
        Err(e) => return Err(e),
    }
    let marker = root.join(format!("managed-by-kafka-rust-node-{node}"));
    match fs::symlink_metadata(&marker) {
        Ok(meta) if meta.is_dir() => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound && fs::read_dir(&root)?.next().is_none() => {
            fs::create_dir(marker)?;
            // Establish ownership durably before creating any disposable segments.
            File::open(&root)?.sync_all()?;
            File::open(data_dir)?.sync_all()?;
        }
        _ => return Err(io::Error::other("unrecognized replica cache ownership")),
    }
    Ok(root.join("segments"))
}

struct LocalTopic {
    metadata: Topic,
    logs: BTreeMap<i32, Log>,
}

pub(super) struct Projection {
    dir: PathBuf,
    segment_bytes: u64,
    topics: BTreeMap<String, LocalTopic>,
    pub(super) applied: u64,
    pub(super) dirty: bool,
}

impl Projection {
    pub(super) fn open(data_dir: &Path, node: i32, segment_bytes: u64) -> io::Result<Self> {
        let mut projection = Self {
            dir: cache_path(data_dir, node)?,
            segment_bytes,
            topics: BTreeMap::new(),
            applied: 0,
            dirty: true,
        };
        projection.reset()?;
        Ok(projection)
    }

    pub(super) fn reset(&mut self) -> io::Result<()> {
        self.dirty = true;
        self.topics.clear();
        self.applied = 0;
        match fs::symlink_metadata(&self.dir) {
            Ok(meta) if meta.is_dir() => fs::remove_dir_all(&self.dir)?,
            Ok(_) => return Err(io::Error::other("invalid replica segments directory")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        fs::create_dir(&self.dir)?;
        self.dirty = false;
        Ok(())
    }

    pub(super) fn topics(&self) -> Vec<Topic> {
        self.topics.values().map(|t| t.metadata.clone()).collect()
    }

    pub(super) fn contains_topic(&self, name: &str) -> bool {
        self.topics.contains_key(name)
    }

    pub(super) fn partition(&mut self, name: &str, n: i32) -> io::Result<&mut Log> {
        let topic = self
            .topics
            .get_mut(name)
            .filter(|t| (0..t.metadata.partitions).contains(&n))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "unknown topic or partition")
            })?;
        // Valid topics can contain thousands of empty partitions. Open files on first access.
        Ok(match topic.logs.entry(n) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let dir = self
                    .dir
                    .join(topic.metadata.id.to_string())
                    .join(n.to_string());
                entry.insert(Log::open(&dir, self.segment_bytes)?)
            }
        })
    }

    pub(super) fn apply(&mut self, index: u64, term: u64, bytes: &[u8]) -> io::Result<()> {
        // On any error a partial append may exist on disk. A full replay from Raft
        // replaces that cache before another request can see or extend it.
        self.dirty = true;
        if self.applied.checked_add(1) != Some(index) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "gap in committed Raft history",
            ));
        }
        if !bytes.is_empty() {
            match Command::decode(bytes)? {
                Command::Create(metadata) => {
                    if self.topics.values().any(|t| t.metadata.id == metadata.id)
                        || self.contains_topic(&metadata.name)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "duplicate topic in committed history",
                        ));
                    }
                    self.topics.insert(
                        metadata.name.clone(),
                        LocalTopic {
                            metadata,
                            logs: BTreeMap::new(),
                        },
                    );
                }
                Command::Append {
                    name,
                    partition,
                    batches,
                } => {
                    let epoch = i32::try_from(term).unwrap_or(i32::MAX);
                    self.partition(name, partition)?
                        .append_at_epoch(batches, epoch)?;
                }
            }
        }
        self.applied = index;
        self.dirty = false;
        Ok(())
    }
}
