use super::{Entry, MAX_COMMAND, Raft, invalid};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

const MAX_HEADER: usize = 65536;
pub(super) const RPC: Duration = Duration::from_millis(400);

#[derive(Serialize, Deserialize)]
pub(super) enum Op {
    Vote {
        last: u64,
        last_term: u64,
    },
    Append {
        prev: u64,
        prev_term: u64,
        commit: u64,
        isr: Vec<i32>,
        entries: Vec<(u64, usize)>,
    },
}

#[derive(Serialize, Deserialize)]
pub(super) struct Request {
    pub cluster: String,
    pub voters: u32,
    pub from: i32,
    pub term: u64,
    pub op: Op,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Reply {
    pub term: u64,
    pub ok: bool,
    /// First index to retry on a rejected append.
    pub next: u64,
}

fn configure(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(RPC))?;
    stream.set_write_timeout(Some(RPC))
}

fn send<T: Serialize>(s: &mut TcpStream, value: &T) -> io::Result<()> {
    let header = serde_json::to_vec(value)?;
    if header.len() > MAX_HEADER {
        return Err(invalid("oversized Raft header"));
    }
    s.write_all(&(header.len() as u32).to_be_bytes())?;
    s.write_all(&header)
}

fn receive<T: DeserializeOwned>(s: &mut TcpStream) -> io::Result<T> {
    let mut size = [0; 4];
    s.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    if size > MAX_HEADER {
        return Err(invalid("oversized Raft header"));
    }
    let mut bytes = vec![0; size];
    s.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub(super) fn rpc(addr: SocketAddr, request: &Request, entries: &[Entry]) -> io::Result<Reply> {
    let mut stream = TcpStream::connect_timeout(&addr, RPC)?;
    configure(&stream)?;
    send(&mut stream, request)?;
    for entry in entries {
        stream.write_all(&entry.data)?;
    }
    receive(&mut stream)
}

pub(super) fn serve(raft: &Raft, mut stream: TcpStream) -> io::Result<()> {
    configure(&stream)?;
    let request: Request = receive(&mut stream)?;
    if request.cluster != raft.cluster
        || request.voters != raft.voters
        || request.from == raft.id
        || !raft.peers.contains_key(&request.from)
        || request.term == 0
    {
        return Err(invalid("wrong Raft cluster or voter"));
    }
    let mut payload = Vec::new();
    if let Op::Append {
        prev_term,
        entries,
        isr,
        ..
    } = &request.op
    {
        if entries.len() > 64
            || isr.len() > raft.peers.len()
            || isr.iter().any(|id| !raft.peers.contains_key(id))
        {
            return Err(invalid("invalid Raft append header"));
        }
        let mut total = 0usize;
        let mut previous_term = *prev_term;
        for &(term, len) in entries {
            total = total
                .checked_add(len)
                .ok_or_else(|| invalid("oversized Raft payload"))?;
            if total > MAX_COMMAND || term == 0 || term < previous_term || term > request.term {
                return Err(invalid("invalid Raft entry metadata"));
            }
            previous_term = term;
            // Grow with bytes actually received, so a disconnected peer cannot reserve a large frame.
            let mut data = Vec::new();
            (&mut stream).take(len as u64).read_to_end(&mut data)?;
            if data.len() != len {
                return Err(invalid("truncated Raft entry"));
            }
            payload.push(Entry {
                term,
                data: data.into(),
            });
        }
    }
    let reply = raft.handle(request, &payload)?;
    send(&mut stream, &reply)
}
