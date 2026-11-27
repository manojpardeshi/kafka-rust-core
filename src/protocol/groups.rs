use std::collections::BTreeMap;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    FindCoordinatorRequest, FindCoordinatorResponse, OffsetCommitRequest, OffsetCommitResponse,
    OffsetFetchRequest, OffsetFetchResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;

use crate::Broker;
use crate::groups::{self, Offset};

pub(super) fn find_coordinator(
    request: FindCoordinatorRequest,
    version: i16,
    broker: &Broker,
) -> FindCoordinatorResponse {
    let node = &broker.nodes[0];
    let locate = |key: StrBytes| {
        let error = match request.key_type {
            0 if key.is_empty() => Some(ResponseError::InvalidGroupId),
            0 => None,
            _ => Some(ResponseError::UnsupportedVersion),
        };
        let result = Coordinator::default().with_key(key);
        match error {
            None => result
                .with_node_id(node.id.into())
                .with_host(StrBytes::from_string(node.host.clone()))
                .with_port(node.port),
            Some(error) => result
                .with_node_id((-1).into())
                .with_port(-1)
                .with_error_code(error.code()),
        }
    };
    let response = FindCoordinatorResponse::default();
    if version < 4 {
        let result = locate(request.key);
        response
            .with_node_id(result.node_id)
            .with_host(result.host)
            .with_port(result.port)
            .with_error_code(result.error_code)
    } else {
        response.with_coordinators(request.coordinator_keys.into_iter().map(locate).collect())
    }
}

pub(super) fn offset_commit(request: OffsetCommitRequest, broker: &Broker) -> OffsetCommitResponse {
    let records = request
        .topics
        .iter()
        .flat_map(|topic| {
            topic.partitions.iter().map(move |partition| {
                (
                    topic.name.as_str().to_owned(),
                    partition.partition_index,
                    Offset {
                        offset: partition.committed_offset,
                        epoch: partition.committed_leader_epoch,
                        metadata: partition
                            .committed_metadata
                            .as_ref()
                            .map(|metadata| metadata.as_str().to_owned()),
                    },
                )
            })
        })
        .collect::<Vec<_>>();
    // Versions 2–4 can ask for a per-commit expiration. The catalog keeps
    // committed offsets without per-commit expiration.
    let mut errors = if request.retention_time_ms != -1 {
        Err(ResponseError::UnsupportedVersion.code())
    } else {
        groups::commit(
            broker,
            request.group_id.as_str(),
            request.member_id.as_str(),
            request.generation_id_or_member_epoch,
            request.group_instance_id.as_ref().map(StrBytes::as_str),
            &records,
        )
        .map(Vec::into_iter)
    };

    let topics = request
        .topics
        .into_iter()
        .map(|topic| {
            let partitions = topic
                .partitions
                .into_iter()
                .map(|partition| {
                    let error = match &mut errors {
                        Ok(errors) => errors
                            .next()
                            .unwrap_or(ResponseError::UnknownServerError.code()),
                        Err(error) => *error,
                    };
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(partition.partition_index)
                        .with_error_code(error)
                })
                .collect();
            OffsetCommitResponseTopic::default()
                .with_name(topic.name)
                .with_partitions(partitions)
        })
        .collect();
    OffsetCommitResponse::default().with_topics(topics)
}

pub(super) fn offset_fetch(
    request: OffsetFetchRequest,
    version: i16,
    broker: &Broker,
) -> OffsetFetchResponse {
    // Every stored commit is stable because offset commits use PostgreSQL transactions.
    if version < 8 {
        let partitions = request.topics.map(|topics| {
            topics
                .into_iter()
                .flat_map(|topic| {
                    topic
                        .partition_indexes
                        .into_iter()
                        .map(move |index| (topic.name.as_str().to_owned(), index))
                })
                .collect::<Vec<_>>()
        });
        let response = OffsetFetchResponse::default();
        let topics = match fetch_offsets(broker, request.group_id.as_str(), None, partitions) {
            Ok(topics) => topics,
            Err(error) => return response.with_error_code(error),
        };
        return response.with_topics(
            topics
                .into_iter()
                .map(|(name, partitions)| {
                    let partitions = partitions
                        .into_iter()
                        .map(|p| {
                            OffsetFetchResponsePartition::default()
                                .with_partition_index(p.partition_index)
                                .with_committed_offset(p.committed_offset)
                                .with_committed_leader_epoch(p.committed_leader_epoch)
                                .with_metadata(p.metadata)
                                .with_error_code(p.error_code)
                        })
                        .collect();
                    OffsetFetchResponseTopic::default()
                        .with_name(TopicName(StrBytes::from_string(name)))
                        .with_partitions(partitions)
                })
                .collect(),
        );
    }

    let groups = request
        .groups
        .into_iter()
        .map(|group| fetch_group(group, broker))
        .collect();
    OffsetFetchResponse::default().with_groups(groups)
}

fn fetch_group(group: OffsetFetchRequestGroup, broker: &Broker) -> OffsetFetchResponseGroup {
    let response = OffsetFetchResponseGroup::default().with_group_id(group.group_id);
    let membership = match (group.member_id.as_ref(), group.member_epoch) {
        (Some(member), epoch) => Some((member.as_str(), epoch)),
        (None, epoch) if epoch < 0 => None,
        (None, _) => return response.with_error_code(ResponseError::UnknownMemberId.code()),
    };
    let partitions = group.topics.map(|topics| {
        topics
            .into_iter()
            .flat_map(|topic| {
                topic
                    .partition_indexes
                    .into_iter()
                    .map(move |partition| (topic.name.as_str().to_owned(), partition))
            })
            .collect::<Vec<_>>()
    });
    let topics = match fetch_offsets(broker, response.group_id.as_str(), membership, partitions) {
        Ok(topics) => topics,
        Err(error) => return response.with_error_code(error),
    };

    response.with_topics(
        topics
            .into_iter()
            .map(|(name, partitions)| {
                OffsetFetchResponseTopics::default()
                    .with_name(TopicName(StrBytes::from_string(name)))
                    .with_partitions(partitions)
            })
            .collect(),
    )
}

fn fetch_offsets(
    broker: &Broker,
    group: &str,
    membership: Option<(&str, i32)>,
    partitions: Option<Vec<(String, i32)>>,
) -> Result<BTreeMap<String, Vec<OffsetFetchResponsePartitions>>, i16> {
    let offsets = groups::fetch(broker, group, membership, partitions.as_deref())?;
    let mut topics = BTreeMap::<_, Vec<_>>::new();
    for (name, index, offset, error) in offsets {
        let partition = OffsetFetchResponsePartitions::default()
            .with_partition_index(index)
            .with_error_code(error);
        let partition = match offset {
            Some(offset) => partition
                .with_committed_offset(offset.offset)
                .with_committed_leader_epoch(offset.epoch)
                .with_metadata(offset.metadata.map(StrBytes::from_string)),
            None => partition.with_committed_offset(-1),
        };
        topics.entry(name).or_default().push(partition);
    }

    Ok(topics)
}
