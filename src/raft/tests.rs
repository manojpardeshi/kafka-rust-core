use super::*;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use tempfile::TempDir;

fn ports() -> BTreeMap<i32, SocketAddr> {
    let sockets: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    sockets
        .iter()
        .enumerate()
        .map(|(i, s)| (i as i32 + 1, s.local_addr().unwrap()))
        .collect()
}

fn wait(mut ready: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(12);
    while !ready() {
        assert!(Instant::now() < until, "timed out waiting for Raft");
        thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn journal_replays_replacements_discards_unacknowledged_tail_and_detects_corruption() {
    let dir = TempDir::new().unwrap();
    let peers = ports();
    let open = || Journal::open(dir.path(), 1, "test", &peers);
    let (mut journal, mut hard, _) = open().unwrap();
    hard.term = 1;
    hard.vote = Some(1);
    journal
        .write(
            &mut hard,
            1,
            &[Entry {
                term: 1,
                data: Arc::from(&b"old"[..]),
            }],
        )
        .unwrap();
    hard.term = 2;
    hard.vote = Some(2);
    hard.commit = 1;
    journal
        .write(
            &mut hard,
            1,
            &[Entry {
                term: 2,
                data: Arc::from(&b"new"[..]),
            }],
        )
        .unwrap();
    drop(journal);
    let wal = dir.path().join("raft/entries.wal");
    OpenOptions::new()
        .append(true)
        .open(&wal)
        .unwrap()
        .write_all(b"partial frame")
        .unwrap();
    let (journal, hard, log) = open().unwrap();
    assert_eq!((hard.term, hard.vote, hard.commit), (2, Some(2), 1));
    assert_eq!(&*log[0].data, b"new");
    drop(journal);
    assert!(Journal::open(dir.path(), 2, "test", &peers).is_err());
    let mut f = OpenOptions::new().write(true).open(&wal).unwrap();
    f.seek(SeekFrom::End(-1)).unwrap();
    f.write_all(b"!").unwrap();
    drop(f);
    assert!(open().is_err());
    fs::remove_file(wal).unwrap();
    assert!(open().is_err());
}

#[test]
fn three_voters_fail_over_catch_up_and_fence_a_minority() {
    let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
    let peers = ports();
    let start =
        |i: usize| Raft::start(dirs[i].path(), i as i32 + 1, "cluster", peers.clone()).unwrap();
    let mut nodes: Vec<Option<Arc<Raft>>> = (0..3).map(|i| Some(start(i))).collect();
    let leader = |nodes: &[Option<Arc<Raft>>], n: usize| {
        nodes
            .iter()
            .flatten()
            .find(|r| {
                let v = r.view();
                v.leader == Some(r.id) && v.isr.len() == n
            })
            .map(|r| r.id as usize - 1)
    };
    wait(|| leader(&nodes, 3).is_some());
    let first = leader(&nodes, 3).unwrap();
    let idx = nodes[first]
        .as_ref()
        .unwrap()
        .propose(b"before".to_vec(), 3)
        .unwrap();
    drop(nodes[first].take());
    wait(|| leader(&nodes, 2).is_some());
    let second = leader(&nodes, 2).unwrap();
    let r = nodes[second].as_ref().unwrap();
    r.read_barrier().unwrap();
    assert_eq!(r.committed_since(idx - 1)[0].2, b"before");
    assert_eq!(r.propose(b"bad".to_vec(), 3), Err(19));
    let idx = r.propose(b"after".to_vec(), 2).unwrap();
    nodes[first] = Some(start(first));
    wait(|| {
        nodes[first]
            .as_ref()
            .unwrap()
            .committed_since(idx - 1)
            .iter()
            .any(|e| e.2 == b"after")
    });
    for (i, n) in nodes.iter_mut().enumerate() {
        if i != second {
            drop(n.take());
        }
    }
    let r = nodes[second].as_ref().unwrap();
    assert!(r.read_barrier().is_err());
    assert!(r.propose(b"minority".to_vec(), 1).is_err());
    assert!(r.committed_since(idx).is_empty());
}

#[test]
fn voting_and_append_matching_preserve_the_committed_prefix() {
    let dir = TempDir::new().unwrap();
    let peers = ports();
    let node = Raft::start(dir.path(), 3, "cluster", peers).unwrap();
    let request = |from, term, op| Request {
        from,
        term,
        op,
        voters: node.voters,
        cluster: node.cluster.clone(),
    };
    let vote = |from, term, last, last_term| {
        node.handle(request(from, term, Op::Vote { last, last_term }), &[])
            .unwrap()
            .ok
    };
    let append = |from, term, prev, prev_term, commit, entries: &[Entry]| {
        node.handle(
            request(
                from,
                term,
                Op::Append {
                    prev,
                    prev_term,
                    commit,
                    isr: vec![from],
                    entries: entries.iter().map(|e| (e.term, e.data.len())).collect(),
                },
            ),
            entries,
        )
    };
    let entry = |term, data: &'static [u8]| Entry {
        term,
        data: Arc::from(data),
    };
    assert!(vote(1, 1, 0, 0));
    assert!(!vote(2, 1, 0, 0));
    assert!(
        append(1, 1, 0, 0, 1, &[entry(1, b"a"), entry(1, b"orphan")])
            .unwrap()
            .ok
    );
    // A heartbeat covering just index 1 must never commit the follower's divergent suffix.
    assert!(append(2, 2, 1, 1, 2, &[]).unwrap().ok);
    assert_eq!(node.committed_since(0), vec![(1, 1, b"a".to_vec())]);
    assert!(!append(1, 1, 2, 1, 2, &[]).unwrap().ok);
    assert!(!vote(1, 3, 1, 1));
    assert!(vote(2, 3, 2, 2));
    assert!(
        append(2, 3, 1, 1, 2, &[entry(2, b"replacement")])
            .unwrap()
            .ok
    );
    assert!(append(2, 3, 0, 0, 1, &[entry(3, b"overwrites committed")]).is_err());
    assert_eq!(
        node.committed_since(0),
        vec![(1, 1, b"a".to_vec()), (2, 2, b"replacement".to_vec())]
    );
}

#[test]
fn prefix_rejections_keep_a_repairing_majority_in_the_same_term() {
    let leader_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let peers = ports();
    // An open listener that never replies forces each parallel round to wait for the RPC timeout.
    let _silent = TcpListener::bind(peers[&3]).unwrap();
    let leader = Raft::start(leader_dir.path(), 1, "repair", peers.clone()).unwrap();
    let follower = Raft::start(follower_dir.path(), 2, "repair", peers).unwrap();
    let _leader_rounds = leader.rounds.lock().unwrap();
    let _follower_rounds = follower.rounds.lock().unwrap();
    let seed = |node: &Raft, terms: &[u64]| {
        let mut s = node.state.lock().unwrap();
        let mut hard = s.hard.clone();
        hard.term = 12;
        hard.vote = (node.id == 1).then_some(1);
        let entries: Vec<_> = terms
            .iter()
            .map(|&term| Entry {
                term,
                data: Arc::from([]),
            })
            .collect();
        s.store(hard, 1, &entries).unwrap();
    };
    seed(&leader, &[1, 2, 4, 6, 8, 10, 12]);
    seed(&follower, &[1, 3, 5, 7, 9, 11]);
    {
        let mut s = leader.state.lock().unwrap();
        s.leader = Some(1);
        s.quorum_contact = Instant::now();
        for id in [2, 3] {
            s.progress.insert(
                id,
                Peer {
                    next: 7,
                    matched: 0,
                    seen: None,
                },
            );
        }
    }
    let started = Instant::now();
    for _ in 0..5 {
        // Five distinct conflicting terms require five consecutive prefix rejections.
        assert_eq!(leader.replicate(12), Ok(1));
        assert!(leader.committed_since(0).is_empty());
        assert_eq!(leader.view().isr, [1]);
    }
    assert!(started.elapsed() > CONTACT_WINDOW);
    assert_eq!(leader.view().leader, Some(1));
    assert_eq!(leader.replicate(12), Ok(2));
    assert_eq!(leader.committed_since(0).len(), 7);
    assert_eq!(leader.view().isr, [1, 2]);
}
