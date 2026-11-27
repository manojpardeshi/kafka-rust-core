use kafka_rust_core::branch::{ROOT, create_branch_partitions, create_branch_topics};
use kafka_rust_core::catalog_db::{config, connect, prepare_schema};
use postgres::Client;
use std::io::ErrorKind;
use std::time::SystemTime;
use uuid::Uuid;

fn test_db() -> (String, Client) {
    let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
    let client = connect(&config(&url).unwrap()).unwrap();
    (url, client)
}

#[test]
#[ignore = "requires a disposable PostgreSQL database with track_commit_timestamp=on"]
fn migration_preserves_populated_legacy_branch() {
    let (_, mut client) = test_db();
    let schema = format!("migration_{}", Uuid::new_v4().simple());
    let mut tx = client.transaction().unwrap();
    for ddl in [
        include_str!("../src/diskless/schema.sql"),
        include_str!("../src/diskless/history.sql"),
    ] {
        tx.batch_execute(&ddl.replace("kafka_diskless", &schema))
            .unwrap();
    }
    tx.batch_execute(&format!("SET search_path TO {schema}, pg_catalog"))
        .unwrap();
    let parent = Uuid::new_v4();
    let cluster = Uuid::new_v4();
    let child = Uuid::new_v4();
    let digest = [7_u8; 32].as_slice();
    tx.execute("INSERT INTO topics VALUES ($1, 'orders', 3)", &[&parent])
        .unwrap();
    tx.execute(
        "INSERT INTO batches (topic_id, base_offset, record_count, object_key, digest, size_bytes)
         VALUES ($1, 0, 3, 'old-root-object', $2, 100)",
        &[&parent, &digest],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO branches VALUES ('preview', $1, $2, $3, 3, 5)",
        &[&cluster, &child, &parent],
    )
    .unwrap();
    let producer: i64 = tx
        .query_one(
            "INSERT INTO branch_producers (cluster_id, epoch) VALUES ($1, 2) RETURNING id",
            &[&cluster],
        )
        .unwrap()
        .get(0);
    tx.execute(
        "INSERT INTO branch_batches VALUES ($1, 3, 2, 'old-child-object', $2, 100, $3, 2, 7)",
        &[&child, &digest, &producer],
    )
    .unwrap();
    tx.commit().unwrap();

    client
        .query_one("SELECT seal_root_checkpoints($1, false)", &[&parent])
        .unwrap();
    let mut tx = client.transaction().unwrap();
    tx.execute(
        "UPDATE topics SET next_offset = 9 WHERE id = $1",
        &[&parent],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO batches (topic_id, base_offset, record_count, object_key, digest, size_bytes)
         VALUES ($1, 3, 6, 'later-root-object', $2, 100)",
        &[&parent, &digest],
    )
    .unwrap();
    tx.commit().unwrap();
    let creation: SystemTime = client
        .query_one(
            "SELECT committed_at FROM root_checkpoints WHERE topic_id = $1 AND end_offset = 3",
            &[&parent],
        )
        .unwrap()
        .get(0);
    let publication: SystemTime = client
        .query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM batches WHERE base_offset = 3",
            &[],
        )
        .unwrap()
        .get(0);
    let original_xids = "SELECT (SELECT xmin::text FROM batches WHERE base_offset=0),
                                   (SELECT xmin::text FROM branch_batches WHERE base_offset=3)";
    let before = client.query_one(original_xids, &[]).unwrap();
    let mut tx = client.transaction().unwrap();
    for ddl in [
        include_str!("../src/diskless/branch_topics.sql"),
        include_str!("../src/diskless/partitions.sql"),
    ] {
        tx.batch_execute(&ddl.replace("kafka_diskless", &schema))
            .unwrap();
    }
    let after = tx.query_one(original_xids, &[]).unwrap();
    for column in 0..2 {
        assert_eq!(before.get::<_, &str>(column), after.get::<_, &str>(column));
    }
    let matches: i64 = tx
        .query_one(
            "SELECT count(*) FROM branches b JOIN branch_topics t USING (cluster_id)
         JOIN branch_partitions bp USING (topic_id)
         JOIN branch_batches m ON m.partition_id = bp.id
         JOIN branch_producers p ON (p.id, p.cluster_id) = (m.producer_id, b.cluster_id)
         JOIN root_partitions rp ON bp.parent_partition_id = rp.id
         JOIN batches r ON r.partition_id = rp.id AND r.base_offset = 0
         WHERE b.name = 'preview' AND b.cluster_id = $1 AND t.parent_topic_id = $2
           AND rp.id = $2 AND rp.topic_id = $2 AND rp.partition_index = 0 AND rp.next_offset = 9
           AND t.topic_id = $3 AND bp.id = $3 AND bp.partition_index = 0
           AND bp.fork_offset = 3 AND bp.next_offset = 5
           AND r.record_count = 3 AND r.object_key = 'old-root-object'
           AND m.base_offset = 3 AND m.record_count = 2 AND m.object_key = 'old-child-object'
           AND m.digest = $4 AND m.size_bytes = 100 AND m.producer_id = $5
           AND p.epoch = 2 AND m.producer_epoch = 2 AND m.base_sequence = 7",
            &[&cluster, &parent, &child, &digest, &producer],
        )
        .unwrap()
        .get(0);
    assert_eq!(matches, 1);

    tx.query_one("SELECT seal_root_checkpoints($1, false)", &[&parent])
        .unwrap();
    let history = tx
        .query(
            "SELECT end_offset, committed_at, starts_history FROM root_checkpoints
         WHERE partition_id = $1 ORDER BY end_offset",
            &[&parent],
        )
        .unwrap();
    let history: Vec<(i64, SystemTime, bool)> = history
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(history, [(3, creation, true), (9, publication, false)]);

    // The migrated child remains writable with the same producer session.
    tx.execute(
        "INSERT INTO branch_batches VALUES ($1, 5, 1, 'new-child-object', $2, 50, $3, 2, 9)",
        &[&child, &digest, &producer],
    )
    .unwrap();
    assert_eq!(
        tx.execute(
            "UPDATE branch_partitions SET next_offset = 6 WHERE id = $1
                           AND next_offset = 5",
            &[&child]
        )
        .unwrap(),
        1
    );
    tx.commit().unwrap();
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

fn create_topic(client: &mut Client, count: i32) -> (String, Vec<Uuid>) {
    let topic = Uuid::new_v4();
    let name = topic.to_string();
    let mut tx = client.transaction().unwrap();
    tx.execute(
        "INSERT INTO kafka_diskless.topics (id, name) VALUES ($1, $2)",
        &[&topic, &name],
    )
    .unwrap();
    let mut partitions = Vec::new();
    for index in 0..count {
        let id = Uuid::new_v4();
        tx.execute(
            "INSERT INTO kafka_diskless.root_partitions (id, topic_id, partition_index)
                    VALUES ($1, $2, $3)",
            &[&id, &topic, &index],
        )
        .unwrap();
        partitions.push(id);
    }
    tx.commit().unwrap();
    (name, partitions)
}

fn publish(client: &mut Client, id: Uuid, count: i32) -> SystemTime {
    let mut tx = client.transaction().unwrap();
    let base: i64 = tx
        .query_one(
            "UPDATE kafka_diskless.root_partitions SET next_offset = next_offset + $2::integer
             WHERE id = $1 RETURNING next_offset - $2::integer",
            &[&id, &count],
        )
        .unwrap()
        .get(0);
    tx.execute(
        "INSERT INTO kafka_diskless.batches (partition_id, base_offset, record_count, object_key, digest, size_bytes)
         VALUES ($1, $2, $3, 'test', $4, 100)",
        &[&id, &base, &count, &&[3_u8; 32][..]],
    ).unwrap();
    tx.commit().unwrap();
    client.query_one(
        "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE partition_id = $1 AND base_offset = $2",
        &[&id, &base],
    ).unwrap().get(0)
}

#[test]
#[ignore = "requires a disposable PostgreSQL database with track_commit_timestamp=on"]
fn selected_topics_share_one_cutoff_and_failed_selections_leave_no_child() {
    let (url, mut client) = test_db();
    initialize(&mut client);
    let name = Uuid::new_v4().to_string();
    let (orders, orders_id) = create_topic(&mut client, 1);
    let before_payments = publish(&mut client, orders_id[0], 3);
    let (payments, payments_id) = create_topic(&mut client, 1);
    let cutoff = publish(&mut client, payments_id[0], 5);
    publish(&mut client, orders_id[0], 4);
    publish(&mut client, payments_id[0], 3);

    let fork = |topics: &[&str], at| create_branch_topics(&url, &name, ROOT, topics, at);
    assert_eq!(fork(&[], None).unwrap_err().kind(), ErrorKind::InvalidInput);
    assert_eq!(
        fork(&[&orders, &orders], None).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        fork(&[&orders, "missing/topic"], None).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        fork(&[&orders, &payments], Some(before_payments))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    let selected = [&payments[..], &orders[..]];
    assert_eq!(
        fork(&selected, Some(cutoff)).unwrap(),
        [(payments.clone(), 5), (orders.clone(), 3)]
    );
    assert_eq!(
        fork(&selected, None).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    let current =
        create_branch_topics(&url, &Uuid::new_v4().to_string(), ROOT, &selected, None).unwrap();
    assert_eq!(current, [(payments, 8), (orders, 7)]);
}

#[test]
#[ignore = "requires a disposable PostgreSQL database with track_commit_timestamp=on"]
fn fork_includes_all_partitions_or_creates_nothing() {
    let (url, mut client) = test_db();
    initialize(&mut client);
    let name = Uuid::new_v4().to_string();
    let (first, p) = create_topic(&mut client, 3);
    let (second, q) = create_topic(&mut client, 2);
    publish(&mut client, p[0], 7);
    publish(&mut client, q[0], 4);
    let cutoff = publish(&mut client, p[1], 2);
    publish(&mut client, q[1], 8);
    publish(&mut client, p[0], 5);
    let selected = [&second[..], &first[..]];
    let fork = |cutoff| create_branch_partitions(&url, &name, ROOT, &selected, cutoff);
    assert_eq!(
        create_branch_topics(&url, &name, ROOT, &selected, None)
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    // Simulate lost commit history on just one partition.
    let floor: SystemTime = client
        .query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.topics WHERE name = $1",
            &[&second],
        )
        .unwrap()
        .get(0);
    client
        .execute(
            "UPDATE kafka_diskless.root_checkpoints SET publication_xid = NULL, committed_at = NULL
         WHERE partition_id = $1 AND end_offset = 0",
            &[&q[1]],
        )
        .unwrap();
    assert_eq!(
        fork(Some(cutoff)).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(
        client
            .query_opt(
                "SELECT FROM kafka_diskless.branches WHERE name = $1",
                &[&name]
            )
            .unwrap()
            .is_none()
    );
    client
        .execute(
            "UPDATE kafka_diskless.root_checkpoints SET committed_at = $2
         WHERE partition_id = $1 AND end_offset = 0",
            &[&q[1], &floor],
        )
        .unwrap();
    assert_eq!(
        fork(Some(cutoff)).unwrap(),
        [
            (second.clone(), 0, 4),
            (second.clone(), 1, 0),
            (first.clone(), 0, 7),
            (first.clone(), 1, 2),
            (first.clone(), 2, 0),
        ]
    );
    let current =
        create_branch_partitions(&url, &Uuid::new_v4().to_string(), ROOT, &selected, None).unwrap();
    assert_eq!(
        current,
        [
            (second.clone(), 0, 4),
            (second, 1, 8),
            (first.clone(), 0, 12),
            (first.clone(), 1, 2),
            (first, 2, 0),
        ]
    );
}

fn initialize(client: &mut Client) {
    let mut tx = client.transaction().unwrap();
    prepare_schema(&mut tx).unwrap();
    tx.execute(
        "INSERT INTO kafka_diskless.cluster VALUES (true, 1, $1, 'catalog-integration-test')
         ON CONFLICT (singleton) DO NOTHING",
        &[&Uuid::new_v4()],
    )
    .unwrap();
    tx.commit().unwrap();
}

#[test]
#[ignore = "requires a disposable PostgreSQL database with track_commit_timestamp=on"]
fn historical_fork_does_not_import_later_consumer_positions() {
    let (url, mut client) = test_db();
    initialize(&mut client);
    let (topic, partitions) = create_topic(&mut client, 1);
    let at = publish(&mut client, partitions[0], 3);
    let group = Uuid::new_v4().to_string();
    let metadata: &[u8] = b"later\0";
    client
        .execute(
            "INSERT INTO kafka_diskless.group_offsets
         SELECT cluster_id, $1, $2, 9, 2, $3 FROM kafka_diskless.cluster WHERE singleton",
            &[&group, &partitions[0], &metadata],
        )
        .unwrap();
    let historical = Uuid::new_v4().to_string();
    let current = Uuid::new_v4().to_string();
    create_branch_partitions(&url, &historical, ROOT, &[&topic], Some(at)).unwrap();
    create_branch_partitions(&url, &current, ROOT, &[&topic], None).unwrap();
    let sql =
        "SELECT o.committed_offset, o.leader_epoch, o.metadata FROM kafka_diskless.group_offsets o
               JOIN kafka_diskless.branches b USING (cluster_id) WHERE b.name=$1 AND o.group_id=$2";
    assert!(
        client
            .query_opt(sql, &[&historical, &group])
            .unwrap()
            .is_none()
    );
    let capped = client.query_one(sql, &[&current, &group]).unwrap();
    assert_eq!(
        (
            capped.get::<_, i64>(0),
            capped.get::<_, i32>(1),
            capped.get::<_, &[u8]>(2)
        ),
        (3, -1, metadata)
    );
}
