//! The atomic hard-state file names the durable WAL prefix. Writes outside that prefix
//! were never acknowledged and are discarded on recovery. Committed-prefix damage is fatal.
use super::{Entry, MAX_COMMAND, invalid};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Identity {
    version: u8,
    cluster: String,
    node: i32,
    peers: BTreeMap<i32, SocketAddr>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Hard {
    pub term: u64,
    pub vote: Option<i32>,
    pub commit: u64,
    end: u64,
}

pub(super) struct Journal {
    dir: PathBuf,
    wal: File,
    _lock: File,
}

fn save(dir: &Path, name: &str, value: &impl Serialize) -> io::Result<()> {
    let data = serde_json::to_vec(value)?;
    let tmp = dir.join("writing");
    let mut f = File::create(&tmp)?;
    f.write_all(&crc32c::crc32c(&data).to_be_bytes())?;
    f.write_all(&data)?;
    f.sync_all()?;
    fs::rename(tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn load<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<T> {
    let bytes = fs::read(path)?;
    if bytes.len() < 4 || bytes[..4] != crc32c::crc32c(&bytes[4..]).to_be_bytes() {
        return Err(invalid("Raft state checksum mismatch"));
    }
    Ok(serde_json::from_slice(&bytes[4..])?)
}

impl Journal {
    pub fn open(
        root: &Path,
        node: i32,
        cluster: &str,
        peers: &BTreeMap<i32, SocketAddr>,
    ) -> io::Result<(Self, Hard, Vec<Entry>)> {
        fs::create_dir_all(root)?;
        let dir = root.join("raft");
        fs::create_dir_all(&dir)?;
        File::open(root)?.sync_all()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("lock"))?;
        FileExt::try_lock_exclusive(&lock)?;
        let identity = Identity {
            version: 1,
            cluster: cluster.into(),
            node,
            peers: peers.clone(),
        };
        let wal_path = dir.join("entries.wal");
        let state_path = dir.join("state");
        let hard = if dir.join("identity").try_exists()? {
            if load::<Identity>(&dir.join("identity"))? != identity {
                return Err(invalid(
                    "Raft cluster, node or static voters differ from disk",
                ));
            }
            load(&state_path)?
        } else {
            // Publish identity last. Only an empty, never-started journal is legal here.
            if wal_path.try_exists()? && fs::metadata(&wal_path)?.len() != 0
                || state_path.try_exists()? && {
                    let s: Hard = load(&state_path)?;
                    s.term != 0 || s.end != 0 || s.commit != 0 || s.vote.is_some()
                }
            {
                return Err(invalid("Raft identity missing from existing journal"));
            }
            File::create(&wal_path)?.sync_all()?;
            let hard = Hard::default();
            save(&dir, "state", &hard)?;
            save(&dir, "identity", &identity)?;
            hard
        };
        if hard.vote.is_some_and(|id| !peers.contains_key(&id)) {
            return Err(invalid("unknown persisted Raft vote"));
        }
        let mut wal = OpenOptions::new().read(true).write(true).open(&wal_path)?;
        if wal.metadata()?.len() < hard.end {
            return Err(invalid("Raft WAL shorter than durable state"));
        }
        let mut log = Vec::new();
        let mut consumed = 0;
        while consumed < hard.end {
            let mut header = [0; 24];
            wal.read_exact(&mut header)?;
            let index = u64::from_be_bytes(header[..8].try_into().unwrap());
            let term = u64::from_be_bytes(header[8..16].try_into().unwrap());
            let size = u32::from_be_bytes(header[16..20].try_into().unwrap()) as usize;
            let sum = u32::from_be_bytes(header[20..].try_into().unwrap());
            if size > MAX_COMMAND
                || hard.end - consumed < 24 + size as u64
                || index == 0
                || index > log.len() as u64 + 1
                || term == 0
                || term > hard.term
            {
                return Err(invalid("invalid durable Raft entry"));
            }
            let mut data = vec![0; size];
            wal.read_exact(&mut data)?;
            if sum != crc32c::crc32c_append(crc32c::crc32c(&header[..20]), &data) {
                return Err(invalid("Raft entry checksum mismatch"));
            }
            log.truncate(index as usize - 1);
            log.push(Entry {
                term,
                data: data.into(),
            });
            consumed += 24 + size as u64;
        }
        if hard.commit > log.len() as u64 || log.windows(2).any(|pair| pair[0].term > pair[1].term)
        {
            return Err(invalid("inconsistent durable Raft history"));
        }
        wal.set_len(hard.end)?;
        wal.seek(SeekFrom::Start(hard.end))?;
        Ok((
            Self {
                dir,
                wal,
                _lock: lock,
            },
            hard,
            log,
        ))
    }

    pub fn write(&mut self, hard: &mut Hard, from: u64, entries: &[Entry]) -> io::Result<()> {
        for (offset, entry) in entries.iter().enumerate() {
            let mut header = [0; 24];
            header[..8].copy_from_slice(&(from + offset as u64).to_be_bytes());
            header[8..16].copy_from_slice(&entry.term.to_be_bytes());
            header[16..20].copy_from_slice(&(entry.data.len() as u32).to_be_bytes());
            let sum = crc32c::crc32c_append(crc32c::crc32c(&header[..20]), &entry.data);
            header[20..].copy_from_slice(&sum.to_be_bytes());
            self.wal.write_all(&header)?;
            self.wal.write_all(&entry.data)?;
            hard.end += 24 + entry.data.len() as u64;
        }
        if !entries.is_empty() {
            self.wal.sync_data()?;
        }
        save(&self.dir, "state", hard)
    }
}
