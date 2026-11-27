use crate::Broker;
use crate::groups::{
    modern::{HEARTBEAT_MS, Heartbeat, Parts},
    with_state,
};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse,
    consumer_group_heartbeat_response::{Assignment, TopicPartitions},
};
use kafka_protocol::protocol::StrBytes;
use std::collections::BTreeMap;
use uuid::Uuid;

pub(super) fn heartbeat(
    req: ConsumerGroupHeartbeatRequest,
    broker: &Broker,
) -> ConsumerGroupHeartbeatResponse {
    let result = process(req, broker);
    result.unwrap_or_else(|code| ConsumerGroupHeartbeatResponse::default().with_error_code(code))
}
fn process(
    req: ConsumerGroupHeartbeatRequest,
    broker: &Broker,
) -> Result<ConsumerGroupHeartbeatResponse, i16> {
    if req.instance_id.is_some() {
        return Err(E::UnsupportedVersion.code());
    }
    if req
        .server_assignor
        .as_ref()
        .is_some_and(|n| n.as_str() != "range")
    {
        return Err(E::UnsupportedAssignor.code());
    }
    let member = if req.member_id.is_empty() && req.member_epoch == 0 {
        Uuid::new_v4().to_string()
    } else {
        req.member_id.to_string()
    };
    let topics = broker.topics()?;
    let subscriptions = req
        .subscribed_topic_names
        .map(|names| names.into_iter().map(|t| t.as_str().to_owned()).collect());
    let owned = req.topic_partitions.map(|ts| {
        ts.into_iter()
            .flat_map(|t| t.partitions.into_iter().map(move |p| (t.topic_id, p)))
            .collect::<Parts>()
    });
    let (epoch, assignment) = with_state(broker, req.group_id.as_str(), |_, state, now| {
        if state.classic.active(now) {
            return Err(E::InconsistentGroupProtocol.code());
        }
        state.modern.heartbeat(
            Heartbeat {
                member: &member,
                epoch: req.member_epoch,
                subscriptions,
                owned,
                rebalance_timeout: req.rebalance_timeout_ms,
            },
            &topics,
            now,
        )
    })?;
    let assignment = assignment.map(|parts| {
        let mut by_topic = BTreeMap::<_, Vec<_>>::new();
        for (id, p) in parts {
            by_topic.entry(id).or_default().push(p);
        }
        Assignment::default().with_topic_partitions(
            by_topic
                .into_iter()
                .map(|(id, ps)| {
                    TopicPartitions::default()
                        .with_topic_id(id)
                        .with_partitions(ps)
                })
                .collect(),
        )
    });
    Ok(ConsumerGroupHeartbeatResponse::default()
        .with_member_id(Some(StrBytes::from_string(member)))
        .with_member_epoch(epoch)
        .with_heartbeat_interval_ms(HEARTBEAT_MS)
        .with_assignment(assignment))
}
