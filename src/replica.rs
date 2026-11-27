//! Apply committed commands in Raft index order to the node's Kafka segment cache.
//! One mutex serializes projection updates, offset assignment and write acknowledgments.
mod command;
mod projection;

use crate::broker::{MAX_PARTITIONS, Topic, valid_name};
use crate::raft::Raft;
use crate::storage::{Log, validate_append};
use command::Command;
use projection::Projection;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::Duration;
use uuid::Uuid;

const NOT_LEADER: i16 = 6;
const NOT_CONTROLLER: i16 = 41;
const STORAGE_ERROR: i16 = 56;

pub struct Replica {
    raft: Arc<Raft>,
    node_id: i32,
    min_isr: usize,
    state: Mutex<Projection>,
}

fn storage_error(error: io::Error) -> i16 {
    eprintln!("replica storage error: {error}");
    STORAGE_ERROR
}

fn partition<'a>(state: &'a mut Projection, name: &str, n: i32) -> Result<&'a mut Log, i16> {
    state.partition(name, n).map_err(|e| {
        if e.kind() == io::ErrorKind::InvalidInput {
            3
        } else {
            storage_error(e)
        }
    })
}

impl Replica {
    pub fn open(
        data_dir: &Path,
        segment_bytes: u64,
        raft: Arc<Raft>,
        node_id: i32,
        min_isr: usize,
    ) -> io::Result<Arc<Self>> {
        let mut state = Projection::open(data_dir, node_id, segment_bytes)?;
        Self::refresh(&raft, &mut state)?;
        let replica = Arc::new(Self {
            raft,
            node_id,
            min_isr,
            state: Mutex::new(state),
        });
        let weak = Arc::downgrade(&replica);
        thread::Builder::new()
            .name("replica-apply".into())
            .spawn(move || {
                let mut delay = Duration::from_millis(100);
                let mut failures = 0;
                loop {
                    thread::sleep(delay);
                    let Some(replica) = weak.upgrade() else { break };
                    if replica.local_state().is_err() {
                        failures += 1;
                        if failures >= 3 {
                            // This node can still vote and win elections even if its local
                            // store cannot serve the committed state. Allow a healthy leader.
                            eprintln!(
                                "broker {} stopping after {failures} consecutive replica recovery failures",
                                replica.node_id
                            );
                            std::process::exit(1);
                        }
                        delay = Duration::from_secs(1);
                    } else {
                        failures = 0;
                        delay = Duration::from_millis(100);
                    }
                }
            })?;
        Ok(replica)
    }

    fn refresh(raft: &Raft, state: &mut Projection) -> io::Result<()> {
        if state.dirty {
            state.reset()?;
        }
        for (index, term, entry) in raft.committed_since(state.applied) {
            state.apply(index, term, &entry)?;
        }
        Ok(())
    }

    fn local_state(&self) -> Result<MutexGuard<'_, Projection>, i16> {
        let mut state = self.state.lock().map_err(|_| STORAGE_ERROR)?;
        Self::refresh(&self.raft, &mut state).map_err(storage_error)?;
        Ok(state)
    }

    fn leader_state(&self) -> Result<MutexGuard<'_, Projection>, i16> {
        self.raft.read_barrier().map_err(|err| match err {
            19 | 20 => NOT_LEADER,
            _ => err,
        })?;
        self.local_state()
    }

    fn propose(&self, state: &mut Projection, command: Command<'_>, min: usize) -> Result<(), i16> {
        // A failed proposal from this or a prior leader may still be in the Raft
        // tail. Append only if the prefix used for validation is still the entire log.
        let index = self
            .raft
            .propose_after(command.encode(), min, state.applied)?;
        Self::refresh(&self.raft, state).map_err(storage_error)?;
        if state.applied < index {
            return Err(STORAGE_ERROR);
        }
        Ok(())
    }

    /// Metadata can be served by any broker once the controller's commit reaches it.
    pub fn topics(&self) -> Vec<Topic> {
        self.local_state().map(|s| s.topics()).unwrap_or_default()
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        let view = self.raft.view();
        if view.leader != Some(self.node_id) {
            return Err(NOT_CONTROLLER);
        }
        if !valid_name(name) {
            return Err(17);
        }
        let partitions = if partitions == -1 { 1 } else { partitions };
        if !(1..=MAX_PARTITIONS).contains(&partitions) {
            return Err(37);
        }
        let controller_error = |e| if e == NOT_LEADER { NOT_CONTROLLER } else { e };
        let mut state = self.leader_state().map_err(controller_error)?;
        if state.contains_topic(name) {
            return Err(36);
        }
        let topic = Topic {
            name: name.to_owned(),
            partitions,
            id: Uuid::new_v4(),
        };
        if !validate_only {
            self.propose(&mut state, Command::Create(topic.clone()), 1)
                .map_err(controller_error)?;
        }
        Ok(topic)
    }

    pub fn append(&self, name: &str, n: i32, batches: &[u8], acks: i16) -> Result<i64, i16> {
        if !matches!(acks, -1..=1) {
            return Err(21);
        }
        let view = self.raft.view();
        if view.leader != Some(self.node_id) {
            return Err(NOT_LEADER);
        }
        let min = if acks == -1 { self.min_isr } else { 1 };
        if view.isr.len() < min {
            return Err(19);
        }
        let mut state = self.local_state()?;
        let offset = partition(&mut state, name, n)?.end_offset();
        validate_append(batches, offset).map_err(|e| match e.kind() {
            io::ErrorKind::Unsupported => 76,
            io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput => 2,
            _ => storage_error(e),
        })?;
        self.propose(
            &mut state,
            Command::Append {
                name,
                partition: n,
                batches,
            },
            min,
        )?;
        Ok(offset)
    }

    pub fn fetch(
        &self,
        name: &str,
        n: i32,
        offset: i64,
        max_bytes: usize,
    ) -> Result<(i64, Vec<u8>), i16> {
        let mut state = self.leader_state()?;
        let log = partition(&mut state, name, n)?;
        let data = log.fetch(offset, max_bytes).map_err(|e| {
            if e.kind() == io::ErrorKind::InvalidInput {
                1
            } else {
                storage_error(e)
            }
        })?;
        Ok((log.end_offset(), data))
    }

    pub fn end_offset(&self, name: &str, n: i32) -> Result<i64, i16> {
        let mut state = self.leader_state()?;
        Ok(partition(&mut state, name, n)?.end_offset())
    }

    pub fn offset_at(&self, name: &str, n: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        let mut state = self.leader_state()?;
        partition(&mut state, name, n)?
            .offset_at(timestamp)
            .map_err(storage_error)
    }
}

#[cfg(test)]
mod tests;
