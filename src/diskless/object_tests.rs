use super::*;
use kafka_rust_core::branch::ROOT;
use kafka_rust_core::lifecycle::{collect_objects, delete_branch, retain_partition};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

static GC_TEST: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn record(value: u8, pid: i64, seq: i32) -> Bytes {
    let mut raw = vec![0u8; 61];
    raw[16] = 2;
    raw[43..51].copy_from_slice(&pid.to_be_bytes());
    raw[53..57].copy_from_slice(&seq.to_be_bytes());
    raw[57..61].copy_from_slice(&1i32.to_be_bytes());
    raw.extend([14, 0, 0, 0, 1, 2, value, 0]);
    let size = (raw.len() - 12) as i32;
    raw[8..12].copy_from_slice(&size.to_be_bytes());
    let crc = crc32c::crc32c(&raw[21..]);
    raw[17..21].copy_from_slice(&crc.to_be_bytes());
    raw.into()
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn packed_ranges_remain_reachable_through_retention_delete_and_gc() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let topic = Uuid::new_v4().to_string();
    root.create(&topic, 2, false).unwrap();
    let (pid, _) = root.init_producer().unwrap();
    let a = record(1, pid, 0);
    let b = record(2, pid, 0);
    let results = root.submit(vec![
        (topic.clone(), 0, a.clone()),
        (topic.clone(), 1, b.clone()),
    ]);
    for result in results {
        assert_eq!(result.unwrap().wait(), Ok(0));
    }
    let manifest = |store: &Diskless, p| {
        store
            .db
            .visible_refs(&topic, p, 0, 1024)
            .unwrap()
            .2
            .pop()
            .unwrap()
    };
    let left = manifest(&root, 0);
    let right = manifest(&root, 1);
    assert_eq!(left.key, right.key);
    assert_eq!(
        (left.object_offset, right.object_offset),
        (0, i64::from(left.size))
    );
    let provider = Blob::open().unwrap();
    assert_eq!(provider.get(&left.key).unwrap(), [&a[..], &b[..]].concat());
    assert_eq!(root.fetch(&topic, 1, 0, 1024).unwrap().2, &b[..]);

    let child_name = Uuid::new_v4().to_string();
    let sibling_name = Uuid::new_v4().to_string();
    let fork = |name: &str| {
        kafka_rust_core::branch::create_branch_partitions(&url, name, ROOT, &[&topic], None)
            .unwrap();
        Diskless::open(name).unwrap()
    };
    let child = fork(&child_name);
    let sibling = fork(&sibling_name);
    let (child_pid, _) = child.init_producer().unwrap();
    let suffix = record(3, child_pid, 0);
    assert_eq!(
        child
            .submit(vec![(topic.clone(), 0, suffix)])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(1)
    );
    let suffix_key = child
        .db
        .visible_refs(&topic, 0, 1, 1024)
        .unwrap()
        .2
        .pop()
        .unwrap()
        .key;
    for p in 0..2 {
        assert_eq!(retain_partition(&url, ROOT, &topic, p, 1).unwrap(), 1);
    }
    assert_eq!(root.fetch(&topic, 0, 0, 1024).unwrap_err(), 1);
    let recent_name = Uuid::new_v4().to_string();
    let recent = fork(&recent_name);
    assert_eq!(recent.db.start_offset(&topic, 0), Ok(1));
    assert_eq!(recent.fetch(&topic, 0, 0, 1024).unwrap_err(), 1);
    assert_eq!(child.fetch(&topic, 1, 0, 1024).unwrap().2, &b[..]);
    // Both old sequence receipts survive root retention and GC collects the redundant PUT.
    assert_eq!(
        root.submit(vec![(topic.clone(), 0, a.clone())])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(0)
    );
    assert!(collect_objects(&url, 0).unwrap() >= 1);
    assert!(provider.get(&left.key).is_ok());
    delete_branch(&url, &child_name).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        provider.get(&suffix_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(provider.get(&left.key).is_ok());
    let replaced = fork(&child_name);
    assert!(child.topics().is_err());
    assert!(child.init_producer().is_err());
    assert!(child.fetch(&topic, 1, 0, 1024).is_err());
    assert!(replaced.topics().is_ok());
    assert_eq!(sibling.fetch(&topic, 0, 0, 1024).unwrap().2, &a[..]);
    assert_eq!(
        retain_partition(&url, &sibling_name, &topic, 0, 1).unwrap(),
        1
    );
    collect_objects(&url, 0).unwrap();
    assert!(provider.get(&left.key).is_ok()); // sibling p1 still pins this pack.
    delete_branch(&url, &sibling_name).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        provider.get(&left.key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(
        root.submit(vec![(topic.clone(), 0, a)])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(0)
    );
    assert!(delete_branch(&url, ROOT).is_err());
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn gc_rechecks_after_inflight_put_and_resumes_tombstoned_deletes() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let topic = Uuid::new_v4().to_string();
    root.create(&topic, 1, false).unwrap();
    let (pid, _) = root.init_producer().unwrap();
    let data = record(3, pid, 0);
    let key = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    let mut pin = root.readers.pin().unwrap();
    pin.register(&key).unwrap();
    root.blobs.put_new(&key, &data).unwrap();
    thread::scope(|scope| {
        let gc = scope.spawn(|| collect_objects(&url, 0));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !root
            .db
            .connection()
            .unwrap()
            .query_one(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE
           database=(SELECT oid FROM pg_database WHERE datname=current_database())
           AND locktype='advisory' AND classid=1801545313 AND objid=2 AND NOT granted)",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(
                Instant::now() < deadline,
                "collector never waited for uploader"
            );
            thread::sleep(Duration::from_millis(25));
        }
        let reference = BatchRef {
            key: key.clone(),
            object_offset: 0,
            size: data.len() as i32,
            digest: Sha256::digest(&data).into(),
            max_timestamp: 0,
            count: 1,
            producer_id: pid,
            epoch: 0,
            sequence: 0,
        };
        assert_eq!(root.db.publish(&topic, 0, &reference), Ok(0));
        drop(pin);
        gc.join().unwrap().unwrap();
    });
    assert_eq!(root.blobs.get(&key).unwrap(), &data[..]);
    // Simulate termination after the durable GC tombstone but before the DELETE.
    let orphan = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    root.blobs.put_new(&orphan, &data).unwrap();
    root.db
        .connection()
        .unwrap()
        .execute(
            "INSERT INTO kafka_diskless.object_inventory(object_key,deleted) VALUES($1,true)",
            &[&orphan],
        )
        .unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        root.blobs.get(&orphan).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(root.blobs.get(&key).is_ok());

    // Simulate loss of the uploader's lock session while the packer still owns
    // its Rust guard. Its independent catalog connection must refuse to publish
    // a reference if collection wins this window.
    let lost_key = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    let mut lost = root.readers.pin().unwrap();
    lost.register(&lost_key).unwrap();
    root.blobs.put_new(&lost_key, &data).unwrap();
    assert!(
        root.db
            .connection()
            .unwrap()
            .query_one("SELECT pg_terminate_backend($1)", &[&lost.backend_pid()])
            .unwrap()
            .get::<_, bool>(0)
    );
    collect_objects(&url, 0).unwrap();
    let fenced = BatchRef {
        key: lost_key.clone(),
        object_offset: 0,
        size: data.len() as i32,
        digest: Sha256::digest(&data).into(),
        max_timestamp: 0,
        count: 1,
        producer_id: pid,
        epoch: 0,
        sequence: 1,
    };
    assert_eq!(root.db.publish(&topic, 0, &fenced), Err(STORAGE_ERROR));
    assert_eq!(root.end_offset(&topic, 0), Ok(1));
    assert_eq!(
        root.blobs.get(&lost_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    // A delayed PUT that reaches Azure after the first DELETE stays unpublished
    // and is discoverable on the next sweep despite its existing tombstone.
    root.blobs.put_new(&lost_key, &data).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        root.blobs.get(&lost_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    drop(lost);
    drop(root.readers.pin().unwrap());
}
