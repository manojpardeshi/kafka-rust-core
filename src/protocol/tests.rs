use super::*;
use bytes::BufMut;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::{FindCoordinatorRequest, OffsetCommitRequest, OffsetFetchRequest};
use kafka_protocol::protocol::encode_request_header_into_buffer;

fn request_frame(api: ApiKey, version: i16, request: &impl Encodable) -> Bytes {
    let header = RequestHeader::default()
        .with_request_api_key(api as i16)
        .with_request_api_version(version)
        .with_correlation_id(42);
    let mut frame = BytesMut::new();
    encode_request_header_into_buffer(&mut frame, &header).unwrap();
    request.encode(&mut frame, version).unwrap();
    frame.freeze()
}

fn exchange<T: Decodable>(
    api: ApiKey,
    version: i16,
    request: &impl Encodable,
    broker: &Broker,
) -> T {
    let frame = request_frame(api, version, request);
    let mut response = handle_frame(frame, broker).unwrap().unwrap().freeze();
    let header =
        ResponseHeader::decode(&mut response, api.response_header_version(version)).unwrap();
    assert_eq!(header.correlation_id, 42);
    decode_body(&mut response, version).unwrap()
}

fn open_broker(dir: &tempfile::TempDir) -> Broker {
    Broker::open(dir.path(), 1024, "127.0.0.1".into(), 9092).unwrap()
}

#[test]
fn negotiates_versions_and_falls_back_for_newer_clients() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    let request = ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str("test"))
        .with_client_software_version(StrBytes::from_static_str("1"));
    let response: ApiVersionsResponse = exchange(ApiKey::ApiVersions, 4, &request, &broker);
    assert_eq!(response.error_code, 0);
    assert_eq!(response.api_keys, api_versions(false, false).api_keys);

    let mut newer = BytesMut::new();
    newer.put_i16(ApiKey::ApiVersions as i16);
    newer.put_i16(5);
    newer.put_i32(7);
    let mut response = handle_frame(newer.freeze(), &broker)
        .unwrap()
        .unwrap()
        .freeze();
    let header = ResponseHeader::decode(&mut response, 0).unwrap();
    assert_eq!(header.correlation_id, 7);
    let fallback: ApiVersionsResponse = decode_body(&mut response, 0).unwrap();
    assert_eq!(
        fallback.error_code,
        ResponseError::UnsupportedVersion.code()
    );
    assert_eq!(fallback.api_keys.len(), 1);
    assert_eq!(fallback.api_keys[0].api_key, ApiKey::ApiVersions as i16);
    assert_eq!(fallback.api_keys[0].max_version, 4);
}

#[test]
fn consumer_group_api_versions_are_diskless_only() {
    let local = api_versions(false, false);
    let diskless = api_versions(false, true);
    for (api, version) in [
        (ApiKey::FindCoordinator, 4),
        (ApiKey::JoinGroup, 9),
        (ApiKey::SyncGroup, 5),
        (ApiKey::Heartbeat, 4),
        (ApiKey::LeaveGroup, 5),
        (ApiKey::OffsetCommit, 9),
        (ApiKey::OffsetFetch, 9),
        (ApiKey::ConsumerGroupHeartbeat, 0),
    ] {
        assert!(!local.api_keys.iter().any(|key| key.api_key == api as i16));
        let advertised = diskless
            .api_keys
            .iter()
            .find(|key| key.api_key == api as i16)
            .unwrap();
        assert_eq!(
            (advertised.min_version, advertised.max_version),
            (version, version)
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    for frame in [
        request_frame(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default(),
        ),
        request_frame(ApiKey::OffsetCommit, 9, &OffsetCommitRequest::default()),
        request_frame(ApiKey::OffsetFetch, 9, &OffsetFetchRequest::default()),
    ] {
        assert_eq!(
            handle_frame(frame, &broker).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[test]
fn find_coordinator_returns_the_listener_for_each_group_key() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path(), 1024, "broker.example".into(), 19_093).unwrap();
    let request = FindCoordinatorRequest::default().with_coordinator_keys(vec![
        StrBytes::from_static_str("first"),
        StrBytes::from_static_str("second"),
    ]);
    let response = groups::find_coordinator(request.clone(), &broker);
    assert_eq!(response.coordinators.len(), 2);
    for (result, key) in response.coordinators.iter().zip(&request.coordinator_keys) {
        assert_eq!(result.error_code, 0);
        assert_eq!(&result.key, key);
        assert_eq!(i32::from(result.node_id), 1);
        assert_eq!(result.host.as_str(), "broker.example");
        assert_eq!(result.port, 19_093);
    }

    let response = groups::find_coordinator(request.with_key_type(1), &broker);
    assert!(response.coordinators.iter().all(|result| {
        result.error_code == ResponseError::UnsupportedVersion.code()
            && i32::from(result.node_id) == -1
    }));
}

#[test]
fn rejects_invalid_or_incomplete_frames() {
    assert!(read_frame(&mut &[][..]).unwrap().is_none());
    assert_eq!(
        read_frame(&mut &(-1_i32).to_be_bytes()[..])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        read_frame(&mut &(MAX_REQUEST_BYTES as i32 + 1).to_be_bytes()[..])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        read_frame(&mut &[0, 0, 0, 8, 0, 0][..]).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn explicit_topic_creation_and_offset_errors() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    let name = TopicName(StrBytes::from_static_str("example"));
    let create = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(name.clone())
            .with_num_partitions(2)
            .with_replication_factor(1),
    ]);
    let dry_run: CreateTopicsResponse = exchange(
        ApiKey::CreateTopics,
        7,
        &create.clone().with_validate_only(true),
        &broker,
    );
    assert_eq!(dry_run.topics[0].error_code, 0);
    assert!(broker.topics().unwrap().is_empty());

    let created: CreateTopicsResponse = exchange(ApiKey::CreateTopics, 7, &create, &broker);
    assert_eq!(created.topics[0].error_code, 0);
    assert_eq!(created.topics[0].num_partitions, 2);
    let duplicate: CreateTopicsResponse = exchange(ApiKey::CreateTopics, 7, &create, &broker);
    assert_eq!(
        duplicate.topics[0].error_code,
        ResponseError::TopicAlreadyExists.code()
    );

    let metadata: MetadataResponse = exchange(
        ApiKey::Metadata,
        12,
        &MetadataRequest::default().with_topics(None),
        &broker,
    );
    assert_eq!(metadata.topics[0].topic_id, created.topics[0].topic_id);
    assert_eq!(metadata.topics[0].partitions.len(), 2);
    assert_eq!(metadata.brokers[0].port, 9092);

    let request = ListOffsetsRequest::default()
        .with_replica_id((-1).into())
        .with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(name)
                .with_partitions(vec![
                    ListOffsetsPartition::default()
                        .with_partition_index(0)
                        .with_timestamp(-1),
                    ListOffsetsPartition::default()
                        .with_partition_index(1)
                        .with_timestamp(137),
                    ListOffsetsPartition::default()
                        .with_partition_index(2)
                        .with_timestamp(-2),
                ]),
        ]);
    let response: ListOffsetsResponse = exchange(ApiKey::ListOffsets, 6, &request, &broker);
    let partitions = &response.topics[0].partitions;
    assert_eq!(partitions[0].offset, 0);
    assert_eq!((partitions[1].timestamp, partitions[1].offset), (-1, -1));
    assert_eq!(
        partitions[2].error_code,
        ResponseError::UnknownTopicOrPartition.code()
    );
}
