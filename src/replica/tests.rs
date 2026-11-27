use super::*;
use std::fs;
use tempfile::tempdir;

fn batch(value: u8) -> Vec<u8> {
    let mut batch = vec![0; 61];
    batch[16] = 2;
    batch[27..35].copy_from_slice(&100_i64.to_be_bytes());
    batch[35..43].copy_from_slice(&100_i64.to_be_bytes());
    batch[43..57].fill(0xff);
    batch[57..61].copy_from_slice(&1_i32.to_be_bytes());
    // One seven-byte record body with a null key, a one-byte value, and no headers.
    batch.extend([14, 0, 0, 0, 1, 2, value, 0]);
    let size = (batch.len() - 12) as i32;
    batch[8..12].copy_from_slice(&size.to_be_bytes());
    let crc = crc32c::crc32c(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
    batch
}

#[test]
fn replay_derives_identical_offsets_and_discards_uncommitted_cache_tail() {
    let dir = tempdir().unwrap();
    let topic = Topic {
        name: "events".into(),
        id: Uuid::new_v4(),
        partitions: 2,
    };
    let first = [batch(1), batch(2)].concat();
    let append = |n, batches: &[u8]| {
        Command::Append {
            name: "events",
            partition: n,
            batches,
        }
        .encode()
    };
    let history = [
        Vec::new(),
        Command::Create(topic.clone()).encode(),
        append(1, &first),
        Vec::new(),
        append(0, &batch(3)),
        append(1, &batch(4)),
    ];
    let replay = || {
        let mut p = Projection::open(dir.path(), 1, 70).unwrap();
        for (i, cmd) in history.iter().enumerate() {
            p.apply((i + 1) as u64, cmd).unwrap();
        }
        p
    };
    let mut p = replay();
    let records = p.partition("events", 1).unwrap().fetch(0, 4096).unwrap();
    let bases: Vec<_> = records
        .chunks_exact(batch(0).len())
        .map(|chunk| i64::from_be_bytes(chunk[..8].try_into().unwrap()))
        .collect();
    assert_eq!(bases, [0, 1, 2]);
    // Model a crash between appending to the segment and advancing the applied cursor.
    p.partition("events", 1)
        .unwrap()
        .append(&batch(99))
        .unwrap();
    drop(p);
    let mut p = replay();
    assert_eq!(p.applied, 6);
    assert_eq!(p.topics()[0].id, topic.id);
    assert_eq!(p.partition("events", 0).unwrap().end_offset(), 1);
    let log = p.partition("events", 1).unwrap();
    assert_eq!(log.end_offset(), 3);
    assert_eq!(log.fetch(0, 4096).unwrap(), records);
    assert_eq!(log.offset_at(100).unwrap(), (100, 0));
}

#[test]
fn incomplete_or_malformed_committed_command_requires_full_replay() {
    let dir = tempdir().unwrap();
    let mut p = Projection::open(dir.path(), 1, 1024).unwrap();
    assert!(p.apply(2, &[]).is_err());
    assert_eq!(p.applied, 0);
    assert!(p.dirty);
    p.reset().unwrap();
    let topic = Topic {
        name: "events".into(),
        id: Uuid::new_v4(),
        partitions: 1,
    };
    let create = Command::Create(topic).encode();
    for end in 1..create.len() {
        assert!(Command::decode(&create[..end]).is_err());
    }
    p.apply(1, &create).unwrap();
    let mixed = [batch(1), vec![0; 5]].concat();
    assert!(validate_append(&mixed, 0).is_err());
    let append = Command::Append {
        name: "events",
        partition: 0,
        batches: &mixed,
    }
    .encode();
    assert!(p.apply(2, &append).is_err());
    assert!(p.dirty);
    assert_eq!(p.applied, 1);
    p.reset().unwrap();
    p.apply(1, &create).unwrap();
    assert_eq!(p.partition("events", 0).unwrap().end_offset(), 0);
}

#[test]
fn cache_recovery_preserves_unowned_files() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("replica-cache-v1");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("unrelated"), b"keep").unwrap();
    assert!(Projection::open(dir.path(), 7, 1024).is_err());
    assert_eq!(fs::read(root.join("unrelated")).unwrap(), b"keep");
    fs::remove_file(root.join("unrelated")).unwrap();
    drop(Projection::open(dir.path(), 7, 1024).unwrap());
    fs::write(root.join("segments").join("old-cache"), b"data").unwrap();
    assert!(Projection::open(dir.path(), 8, 1024).is_err());
    assert!(root.join("segments").join("old-cache").is_file());
}

#[test]
fn only_leader_accepts_valid_records_and_assigns_offsets_under_contention() {
    use std::collections::BTreeMap;
    use std::net::TcpListener;
    use std::time::Instant;

    let root = tempdir().unwrap();
    let listeners: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let members: BTreeMap<_, _> = listeners
        .iter()
        .enumerate()
        .map(|(i, listener)| (i as i32, listener.local_addr().unwrap()))
        .collect();
    let mut nodes = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        drop(listener);
        let dir = root.path().join(i.to_string());
        let raft = Raft::start(&dir, i as i32, "replica-test", members.clone()).unwrap();
        nodes.push(Replica::open(&dir, 100, raft, i as i32, 2).unwrap());
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    let leader = loop {
        if let Some(leader) = nodes.iter().find(|node| {
            let view = node.raft.view();
            view.leader == Some(node.node_id)
                && view.isr.len() == 3
                && node.raft.read_barrier().is_ok()
        }) {
            break leader;
        }
        assert!(
            Instant::now() < deadline,
            "three-node test cluster did not elect a leader"
        );
        thread::sleep(Duration::from_millis(30));
    };
    let follower = nodes.iter().find(|n| n.node_id != leader.node_id).unwrap();
    assert_eq!(
        follower.create("events", 1, false).unwrap_err(),
        NOT_CONTROLLER
    );
    assert_eq!(follower.fetch("events", 0, 0, 100).unwrap_err(), NOT_LEADER);
    assert_eq!(
        follower.append("events", 0, &batch(0), -1).unwrap_err(),
        NOT_LEADER
    );

    leader.create("probe", 1, true).unwrap();
    let topic = leader.create("events", 1, false).unwrap();
    let before = leader.raft.committed_since(0).len();
    let malformed_request = [batch(1), vec![0; 4]].concat();
    assert_eq!(leader.append("events", 0, &malformed_request, -1), Err(2));
    assert_eq!(leader.append("events", 1, &batch(0), -1), Err(3));
    assert_eq!(leader.raft.committed_since(0).len(), before);

    let mut offsets = thread::scope(|scope| {
        let jobs: Vec<_> = (0..6)
            .map(|i| scope.spawn(move || leader.append("events", 0, &batch(i), -1).unwrap()))
            .collect();
        jobs.into_iter()
            .map(|job| job.join().unwrap())
            .collect::<Vec<_>>()
    });
    offsets.sort_unstable();
    assert_eq!(offsets, [0, 1, 2, 3, 4, 5]);
    assert_eq!(leader.fetch("events", 0, 1, 1).unwrap().0, 6);
    assert_eq!(leader.end_offset("events", 0), Ok(6));
    assert_eq!(leader.offset_at("events", 0, 100), Ok((100, 0)));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !follower.topics().iter().any(|t| t.id == topic.id) {
        assert!(
            Instant::now() < deadline,
            "follower did not apply committed metadata"
        );
        thread::sleep(Duration::from_millis(30));
    }
}
