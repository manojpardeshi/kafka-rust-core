use std::collections::BTreeMap;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup;
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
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
    broker: &Broker,
) -> FindCoordinatorResponse {
    let node = &broker.nodes[0];
    let coordinators = request
        .coordinator_keys
        .into_iter()
        .map(|key| {
            let response = Coordinator::default().with_key(key);
            let error = match request.key_type {
                0 if response.key.is_empty() => ResponseError::InvalidGroupId,
                0 => {
                    return response
                        .with_node_id(node.id.into())
                        .with_host(StrBytes::from_string(node.host.clone()))
                        .with_port(node.port);
                }
                _ => ResponseError::UnsupportedVersion,
            };
            response
                .with_node_id((-1).into())
                .with_port(-1)
                .with_error_code(error.code())
        })
        .collect();
    FindCoordinatorResponse::default().with_coordinators(coordinators)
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
    let mut errors = groups::commit(
        broker,
        request.group_id.as_str(),
        request.member_id.as_str(),
        request.generation_id_or_member_epoch,
        request.group_instance_id.as_ref().map(StrBytes::as_str),
        &records,
    )
    .map(Vec::into_iter);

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

pub(super) fn offset_fetch(request: OffsetFetchRequest, broker: &Broker) -> OffsetFetchResponse {
    // Every stored commit is stable because offset commits use PostgreSQL transactions.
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
    let offsets = match groups::fetch(
        broker,
        response.group_id.as_str(),
        membership,
        partitions.as_deref(),
    ) {
        Ok(offsets) => offsets,
        Err(error) => return response.with_error_code(error),
    };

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
