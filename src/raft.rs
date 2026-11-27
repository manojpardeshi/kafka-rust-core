//! A single static voter group orders both metadata and partition commands.
//! Peers exchange RequestVote and AppendEntries over a dedicated TCP listener.
mod journal;
mod transport;

use journal::{Hard, Journal};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};
use transport::{Op, Reply, Request};

const MAX_COMMAND: usize = 512 * 1024 * 1024;
const CONTACT_WINDOW: Duration = Duration::from_millis(850);
const OP_TIMEOUT: Duration = Duration::from_secs(4);
const HEARTBEAT: Duration = Duration::from_millis(85);
const WRONG_LEADER: i16 = 6;
const TIMEOUT: i16 = 7;
const STORAGE: i16 = 56;

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}

fn election_deadline() -> Instant {
    let random = uuid::Uuid::new_v4();
    let bytes = random.as_bytes();
    Instant::now()
        + Duration::from_millis(1000 + u64::from(u16::from_ne_bytes([bytes[0], bytes[1]])) % 650)
}

#[derive(Clone)]
struct Entry {
    term: u64,
    data: Arc<[u8]>,
}

#[derive(Debug, Clone)]
pub struct View {
    pub leader: Option<i32>,
    pub term: u64,
    pub isr: Vec<i32>,
}

struct Peer {
    next: u64,
    matched: u64,
    seen: Option<Instant>,
}

struct State {
    journal: Journal,
    hard: Hard,
    log: Vec<Entry>,
    leader: Option<i32>,
    deadline: Instant,
    quorum_contact: Instant,
    progress: BTreeMap<i32, Peer>,
    advertised_isr: Vec<i32>,
    failed: bool,
}

impl State {
    fn last(&self) -> u64 {
        self.log.len() as u64
    }
    fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            0
        } else {
            self.log[index as usize - 1].term
        }
    }
    fn store(&mut self, mut hard: Hard, from: u64, entries: &[Entry]) -> io::Result<()> {
        if self.failed {
            return Err(invalid("Raft journal unavailable"));
        }
        if let Err(error) = self.journal.write(&mut hard, from, entries) {
            eprintln!("Raft durability failed: {error}");
            self.failed = true;
            self.leader = None;
            return Err(error);
        }
        self.hard = hard;
        if !entries.is_empty() {
            self.log.truncate(from as usize - 1);
            self.log.extend_from_slice(entries);
        }
        Ok(())
    }
    fn observe_term(&mut self, term: u64) -> io::Result<()> {
        if term > self.hard.term {
            let mut hard = self.hard.clone();
            hard.term = term;
            hard.vote = None;
            self.store(hard, 0, &[])?;
            self.leader = None;
            self.advertised_isr.clear();
            self.progress.clear();
        }
        Ok(())
    }
    fn leader_term(&self, id: i32) -> Result<u64, i16> {
        if self.failed {
            return Err(STORAGE);
        }
        if self.leader != Some(id) || self.quorum_contact.elapsed() >= CONTACT_WINDOW {
            return Err(WRONG_LEADER);
        }
        Ok(self.hard.term)
    }
    fn isr(&self, id: i32) -> Vec<i32> {
        let mut members = vec![id];
        for (&node, p) in &self.progress {
            if p.matched >= self.hard.commit && p.seen.is_some_and(|t| t.elapsed() < CONTACT_WINDOW)
            {
                members.push(node);
            }
        }
        members.sort_unstable();
        members
    }
}

pub struct Raft {
    id: i32,
    cluster: String,
    peers: BTreeMap<i32, SocketAddr>,
    voters: u32,
    state: Mutex<State>,
    // Serialize outgoing rounds so delayed replies cannot overwrite newer match indexes.
    rounds: Mutex<()>,
}

impl Raft {
    pub fn start(
        dir: &Path,
        node_id: i32,
        cluster_id: &str,
        peers: BTreeMap<i32, SocketAddr>,
    ) -> io::Result<Arc<Self>> {
        if peers.len() != 3
            || peers.values().collect::<BTreeSet<_>>().len() != 3
            || !peers.contains_key(&node_id)
            || peers.keys().any(|&id| id < 0)
            || peers.values().any(|a| a.port() == 0)
            || cluster_id.is_empty()
        {
            return Err(invalid(
                "Raft requires three distinct static voters and a cluster ID",
            ));
        }
        let listener = TcpListener::bind(peers[&node_id])?;
        listener.set_nonblocking(true)?;
        let (journal, hard, log) = Journal::open(dir, node_id, cluster_id, &peers)?;
        let voters = crc32c::crc32c(&serde_json::to_vec(&peers)?);
        let raft = Arc::new(Self {
            id: node_id,
            cluster: cluster_id.into(),
            peers,
            voters,
            state: Mutex::new(State {
                journal,
                hard,
                log,
                leader: None,
                deadline: election_deadline(),
                quorum_contact: Instant::now(),
                progress: BTreeMap::new(),
                advertised_isr: vec![],
                failed: false,
            }),
            rounds: Mutex::new(()),
        });
        let weak = Arc::downgrade(&raft);
        thread::Builder::new()
            .name("raft-peer".into())
            .spawn(move || Self::listen(weak, listener))?;
        let weak = Arc::downgrade(&raft);
        thread::Builder::new()
            .name("raft-tick".into())
            .spawn(move || {
                loop {
                    thread::sleep(HEARTBEAT);
                    let Some(r) = weak.upgrade() else { break };
                    if let Ok(_round) = r.rounds.try_lock() {
                        r.tick();
                    }
                }
            })?;
        Ok(raft)
    }

    fn listen(weak: Weak<Self>, listener: TcpListener) {
        let active = Arc::new(AtomicUsize::new(0));
        while weak.strong_count() > 0 {
            match listener.accept() {
                Ok((stream, _)) => {
                    if active.load(Ordering::Relaxed) >= 12 {
                        continue;
                    }
                    let Some(raft) = weak.upgrade() else { break };
                    let counter = active.clone();
                    active.fetch_add(1, Ordering::Relaxed);
                    if thread::Builder::new()
                        .name("raft-rpc".into())
                        .spawn(move || {
                            let _ = transport::serve(&raft, stream);
                            counter.fetch_sub(1, Ordering::Relaxed);
                        })
                        .is_err()
                    {
                        active.fetch_sub(1, Ordering::Relaxed);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(4))
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    eprintln!("Raft peer listener failed: {e}");
                    break;
                }
            }
        }
    }

    pub fn view(&self) -> View {
        let s = self.state.lock().unwrap();
        let current = if s.leader == Some(self.id) {
            s.leader_term(self.id).is_ok()
        } else {
            Instant::now() < s.deadline && !s.failed
        };
        let leader = s.leader.filter(|_| current);
        let isr = match leader {
            Some(id) if id == self.id => s.isr(self.id),
            Some(_) => s.advertised_isr.clone(),
            None => vec![],
        };
        View {
            leader,
            term: s.hard.term,
            isr,
        }
    }

    pub fn committed_since(&self, after: u64) -> Vec<(u64, u64, Vec<u8>)> {
        let s = self.state.lock().unwrap();
        if after >= s.hard.commit {
            return vec![];
        }
        s.log[after as usize..s.hard.commit as usize]
            .iter()
            .enumerate()
            .map(|(i, e)| (after + i as u64 + 1, e.term, e.data.to_vec()))
            .collect()
    }

    fn request(&self, term: u64, op: Op) -> Request {
        Request {
            from: self.id,
            cluster: self.cluster.clone(),
            voters: self.voters,
            term,
            op,
        }
    }

    fn handle(&self, request: Request, entries: &[Entry]) -> io::Result<Reply> {
        let mut s = self.state.lock().unwrap();
        if s.failed {
            return Err(invalid("Raft journal unavailable"));
        }
        s.observe_term(request.term)?;
        let mut reply = Reply {
            term: s.hard.term,
            ok: false,
            next: s.last() + 1,
        };
        if request.term < s.hard.term {
            return Ok(reply);
        }
        match request.op {
            Op::Vote { last, last_term } => {
                if s.hard.vote.is_none_or(|v| v == request.from)
                    && (last_term, last) >= (s.term_at(s.last()), s.last())
                {
                    if s.hard.vote != Some(request.from) {
                        let mut hard = s.hard.clone();
                        hard.vote = Some(request.from);
                        s.store(hard, 0, &[])?;
                    }
                    s.deadline = election_deadline();
                    reply.ok = true;
                }
            }
            Op::Append {
                prev,
                prev_term,
                commit,
                isr,
                ..
            } => {
                s.deadline = election_deadline();
                s.leader = Some(request.from);
                s.advertised_isr = isr;
                if prev > s.last() {
                    return Ok(reply);
                }
                if s.term_at(prev) != prev_term {
                    let conflict = s.term_at(prev);
                    let mut index = prev;
                    while index > 1 && s.term_at(index - 1) == conflict {
                        index -= 1;
                    }
                    reply.next = index.max(1);
                    return Ok(reply);
                }
                let matched = prev + entries.len() as u64;
                let mut offset = 0;
                while offset < entries.len() {
                    let index = prev + offset as u64 + 1;
                    if index > s.last() || s.term_at(index) != entries[offset].term {
                        break;
                    }
                    if s.log[index as usize - 1].data != entries[offset].data {
                        return Err(invalid("Raft log matching violation"));
                    }
                    offset += 1;
                }
                let from = prev + offset as u64 + 1;
                let suffix = &entries[offset..];
                if !suffix.is_empty() && from <= s.hard.commit {
                    return Err(invalid("attempt to replace committed Raft history"));
                }
                // Only the prefix covered by this RPC is known to match the leader.
                let next_commit = s.hard.commit.max(commit.min(matched));
                if !suffix.is_empty() || next_commit > s.hard.commit {
                    let mut hard = s.hard.clone();
                    hard.commit = next_commit;
                    s.store(hard, from, suffix)?;
                }
                reply.ok = true;
                reply.next = matched + 1;
            }
        }
        Ok(reply)
    }

    fn tick(&self) {
        let mut s = self.state.lock().unwrap();
        if s.failed {
            return;
        }
        if s.leader == Some(self.id) && s.leader_term(self.id).is_err() {
            s.leader = None;
            s.deadline = election_deadline();
            s.advertised_isr.clear();
        }
        if s.leader == Some(self.id) {
            let term = s.hard.term;
            drop(s);
            let _ = self.replicate(term);
        } else if Instant::now() >= s.deadline {
            drop(s);
            let _ = self.campaign();
        }
    }

    fn campaign(&self) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        if Instant::now() < s.deadline || s.failed {
            return Ok(());
        }
        let mut hard = s.hard.clone();
        hard.term = hard
            .term
            .checked_add(1)
            .ok_or_else(|| invalid("Raft term exhausted"))?;
        hard.vote = Some(self.id);
        let term = hard.term;
        s.store(hard, 0, &[])?;
        s.leader = None;
        s.advertised_isr.clear();
        s.deadline = election_deadline();
        let req = self.request(
            term,
            Op::Vote {
                last: s.last(),
                last_term: s.term_at(s.last()),
            },
        );
        drop(s);
        let replies = thread::scope(|scope| {
            let jobs: Vec<_> = self
                .peers
                .iter()
                .filter(|&(&id, _)| id != self.id)
                .map(|(_, addr)| scope.spawn(|| transport::rpc(*addr, &req, &[])))
                .collect();
            jobs.into_iter()
                .filter_map(|job| job.join().ok()?.ok())
                .collect::<Vec<_>>()
        });
        let mut s = self.state.lock().unwrap();
        let highest = replies.iter().map(|r| r.term).max().unwrap_or(term);
        s.observe_term(highest)?;
        if s.failed
            || s.hard.term != term
            || s.leader.is_some()
            || !replies.iter().any(|r| r.term == term && r.ok)
        {
            return Ok(());
        }
        let next = s.last() + 1;
        let hard = s.hard.clone();
        s.store(
            hard,
            next,
            &[Entry {
                term,
                data: Arc::from([]),
            }],
        )?;
        s.progress = self
            .peers
            .keys()
            .filter(|&&id| id != self.id)
            .map(|&id| {
                (
                    id,
                    Peer {
                        next,
                        matched: 0,
                        seen: None,
                    },
                )
            })
            .collect();
        s.leader = Some(self.id);
        s.quorum_contact = Instant::now();
        drop(s);
        let _ = self.replicate(term);
        Ok(())
    }

    /// Send one fresh append/heartbeat to each follower. A successful response certifies
    /// the exact prefix from this request, never a follower's independent log end.
    fn replicate(&self, term: u64) -> Result<usize, i16> {
        let s = self.state.lock().unwrap();
        if s.leader_term(self.id)? != term {
            return Err(WRONG_LEADER);
        }
        let isr = s.isr(self.id);
        let mut work = Vec::new();
        for (&id, peer) in &s.progress {
            let prev = peer.next - 1;
            let mut size = 0usize;
            let mut entries = Vec::new();
            for e in s.log[prev as usize..].iter().take(64) {
                if !entries.is_empty() && size + e.data.len() > 1024 * 1024 {
                    break;
                }
                entries.push(e.clone());
                size += e.data.len();
            }
            let matched = prev + entries.len() as u64;
            let req = self.request(
                term,
                Op::Append {
                    prev,
                    prev_term: s.term_at(prev),
                    commit: s.hard.commit,
                    isr: isr.clone(),
                    entries: entries.iter().map(|e| (e.term, e.data.len())).collect(),
                },
            );
            work.push((id, self.peers[&id], matched, req, entries));
        }
        drop(s);
        let replies = thread::scope(|scope| {
            let jobs: Vec<_> = work
                .into_iter()
                .map(|(id, addr, matched, req, entries)| {
                    scope.spawn(move || (id, matched, transport::rpc(addr, &req, &entries)))
                })
                .collect();
            jobs.into_iter()
                .filter_map(|job| job.join().ok())
                .collect::<Vec<_>>()
        });
        let mut s = self.state.lock().unwrap();
        for (_, _, reply) in &replies {
            if let Ok(r) = reply {
                s.observe_term(r.term).map_err(|_| STORAGE)?;
            }
        }
        if s.failed {
            return Err(STORAGE);
        }
        if s.hard.term != term || s.leader != Some(self.id) {
            return Err(WRONG_LEADER);
        }
        let now = Instant::now();
        let mut successes = 1;
        for (id, matched, reply) in replies {
            if let Ok(r) = reply
                && r.term == term
                && (!r.ok || r.next == matched + 1)
            {
                // Even a prefix rejection confirms current-term contact with this
                // voter. It grants time for repair, but certifies no log entries.
                s.quorum_contact = now;
                let p = s.progress.get_mut(&id).unwrap();
                if r.ok {
                    p.matched = matched;
                    p.next = matched + 1;
                    p.seen = Some(now);
                    successes += 1;
                } else {
                    p.next = r.next.clamp(1, p.next.saturating_sub(1).max(1));
                    // A voter with a mismatching prefix must prove its durable position again.
                    p.matched = p.matched.min(p.next - 1);
                    p.seen = None;
                }
            }
        }
        // In a three-voter cluster the highest follower match plus the leader forms a majority.
        let quorum = s.progress.values().map(|p| p.matched).max().unwrap_or(0);
        if quorum > s.hard.commit && s.term_at(quorum) == term {
            let mut hard = s.hard.clone();
            hard.commit = quorum;
            s.store(hard, 0, &[]).map_err(|_| STORAGE)?;
        }
        Ok(successes)
    }

    pub fn read_barrier(&self) -> Result<(), i16> {
        let _round = self.rounds.lock().unwrap();
        let term = self.state.lock().unwrap().leader_term(self.id)?;
        let until = Instant::now() + OP_TIMEOUT;
        loop {
            let fresh = self.replicate(term)?;
            let s = self.state.lock().unwrap();
            if s.leader_term(self.id)? != term {
                return Err(WRONG_LEADER);
            }
            if fresh >= 2 && s.term_at(s.hard.commit) == term {
                return Ok(());
            }
            drop(s);
            if Instant::now() >= until {
                return Err(TIMEOUT);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    #[allow(dead_code)]
    pub fn propose(&self, command: Vec<u8>, min_replicas: usize) -> Result<u64, i16> {
        self.propose_inner(command, min_replicas, None)
    }

    /// Fence validations made by a state machine at a particular applied log index.
    pub fn propose_after(
        &self,
        command: Vec<u8>,
        min_replicas: usize,
        applied: u64,
    ) -> Result<u64, i16> {
        self.propose_inner(command, min_replicas, Some(applied))
    }

    fn propose_inner(
        &self,
        command: Vec<u8>,
        min_replicas: usize,
        applied: Option<u64>,
    ) -> Result<u64, i16> {
        if command.len() > MAX_COMMAND {
            return Err(10);
        }
        if command.is_empty() {
            return Err(42);
        }
        let _round = self.rounds.lock().unwrap();
        let mut s = self.state.lock().unwrap();
        let term = s.leader_term(self.id)?;
        if min_replicas > s.isr(self.id).len() {
            return Err(19);
        }
        if applied.is_some_and(|a| a != s.last() || a != s.hard.commit) {
            return Err(TIMEOUT);
        }
        let index = s.last() + 1;
        let hard = s.hard.clone();
        s.store(
            hard,
            index,
            &[Entry {
                term,
                data: command.into(),
            }],
        )
        .map_err(|_| STORAGE)?;
        drop(s);
        let until = Instant::now() + OP_TIMEOUT;
        loop {
            let fresh = self.replicate(term)?;
            let s = self.state.lock().unwrap();
            if s.leader_term(self.id)? != term {
                return Err(WRONG_LEADER);
            }
            // Advancing commit removes lagging followers from ISR until their durable match catches up.
            if fresh >= 2 && s.hard.commit >= index {
                if s.isr(self.id).len() >= min_replicas {
                    return Ok(index);
                }
                return Err(20);
            }
            drop(s);
            if Instant::now() >= until {
                return Err(TIMEOUT);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

#[cfg(test)]
mod tests;
