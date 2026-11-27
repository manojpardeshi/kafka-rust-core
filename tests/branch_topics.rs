use kafka_rust_core::branch::{ROOT, create_branch_topics};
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
#[ignore = "requires a disposable PostgreSQL database"]
fn migration_preserves_populated_legacy_branch() {
    let (_, mut client) = test_db();
    let mut tx = client.transaction().unwrap();
    // Exercise the released schema and the real migration in a private schema
    // so the fixture can run alongside other catalog tests.
    let schema = format!("migration_{}", Uuid::new_v4().simple());
    tx.batch_execute(
        &include_str!("../src/diskless/schema.sql").replace("kafka_diskless", &schema),
    )
    .unwrap();
    tx.batch_execute(&format!("SET LOCAL search_path TO {schema}, pg_catalog"))
        .unwrap();
    let parent = Uuid::new_v4();
    let cluster = Uuid::new_v4();
    let topic = Uuid::new_v4();
    tx.execute("INSERT INTO topics VALUES ($1, 'orders', 9)", &[&parent])
        .unwrap();
    tx.execute(
        "INSERT INTO branches VALUES ('preview', $1, $2, $3, 3, 5)",
        &[&cluster, &topic, &parent],
    )
    .unwrap();
    let producer: i64 = tx
        .query_one(
            "INSERT INTO branch_producers (cluster_id, epoch) VALUES ($1, 2) RETURNING id",
            &[&cluster],
        )
        .unwrap()
        .get(0);
    let digest = [7_u8; 32].as_slice();
    tx.execute(
        "INSERT INTO branch_batches VALUES ($1, 3, 2, 'old-object', $2, 100, $3, 2, 7)",
        &[&topic, &digest, &producer],
    )
    .unwrap();

    tx.batch_execute(
        &include_str!("../src/diskless/branch_topics.sql").replace("kafka_diskless", &schema),
    )
    .unwrap();
    let matches: i64 = tx
        .query_one(
            "SELECT count(*) FROM branches b JOIN branch_topics t USING (cluster_id)
             JOIN branch_batches m USING (topic_id)
             JOIN branch_producers p ON (p.id, p.cluster_id) = (m.producer_id, b.cluster_id)
             WHERE b.name = 'preview' AND b.cluster_id = $1 AND t.parent_topic_id = $2
               AND t.topic_id = $3 AND t.fork_offset = 3 AND t.next_offset = 5
               AND m.base_offset = 3 AND m.record_count = 2 AND m.object_key = 'old-object'
               AND m.digest = $4 AND m.size_bytes = 100 AND m.producer_id = $5
               AND p.epoch = 2 AND m.producer_epoch = 2 AND m.base_sequence = 7",
            &[&cluster, &parent, &topic, &digest, &producer],
        )
        .unwrap()
        .get(0);
    assert_eq!(matches, 1);
    let batch_topic_fk: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'branch_batches'::regclass
                            AND confrelid = 'branch_topics'::regclass AND contype = 'f' AND convalidated)",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(batch_topic_fk);
    tx.rollback().unwrap();
}

fn create_topic(client: &mut Client) -> (String, Uuid) {
    let id = Uuid::new_v4();
    let name = id.to_string();
    client
        .execute(
            "INSERT INTO kafka_diskless.topics (id, name) VALUES ($1, $2)",
            &[&id, &name],
        )
        .unwrap();
    (name, id)
}

fn publish(client: &mut Client, id: Uuid, count: i32) -> SystemTime {
    let mut tx = client.transaction().unwrap();
    let base: i64 = tx
        .query_one(
            "UPDATE kafka_diskless.topics SET next_offset = next_offset + $2::integer
             WHERE id = $1 RETURNING next_offset - $2::integer",
            &[&id, &count],
        )
        .unwrap()
        .get(0);
    tx.execute(
        "INSERT INTO kafka_diskless.batches (topic_id, base_offset, record_count, object_key, digest, size_bytes)
         VALUES ($1, $2, $3, 'test', $4, 100)",
        &[&id, &base, &count, &&[3_u8; 32][..]],
    ).unwrap();
    tx.commit().unwrap();
    client.query_one(
        "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE topic_id = $1 AND base_offset = $2",
        &[&id, &base],
    ).unwrap().get(0)
}

#[test]
#[ignore = "requires a disposable PostgreSQL database with track_commit_timestamp=on"]
fn selected_topics_share_one_cutoff_and_failed_selections_leave_no_child() {
    let (url, mut client) = test_db();
    let mut tx = client.transaction().unwrap();
    prepare_schema(&mut tx).unwrap();
    tx.execute(
        "INSERT INTO kafka_diskless.cluster VALUES (true, 1, $1, 'catalog-integration-test')
         ON CONFLICT (singleton) DO NOTHING",
        &[&Uuid::new_v4()],
    )
    .unwrap();
    tx.commit().unwrap();

    let name = Uuid::new_v4().to_string();
    let (orders, orders_id) = create_topic(&mut client);
    let before_payments = publish(&mut client, orders_id, 3);
    let (payments, payments_id) = create_topic(&mut client);
    let cutoff = publish(&mut client, payments_id, 5);
    publish(&mut client, orders_id, 4);
    publish(&mut client, payments_id, 3);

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
