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
    version: i16,
    broker: &Broker,
) -> ConsumerGroupHeartbeatResponse {
    if req
        .subscribed_topic_regex
        .as_ref()
        .is_some_and(|regex| !regex.is_empty())
    {
        return ConsumerGroupHeartbeatResponse::default()
            .with_error_code(E::UnsupportedVersion.code())
            .with_error_message(Some(StrBytes::from_static_str(
                "Topic regex subscriptions are unsupported",
            )));
    }
    let result = process(req, version, broker);
    result.unwrap_or_else(|code| ConsumerGroupHeartbeatResponse::default().with_error_code(code))
}
fn process(
    req: ConsumerGroupHeartbeatRequest,
    version: i16,
    broker: &Broker,
) -> Result<ConsumerGroupHeartbeatResponse, i16> {
    if version >= 1 && req.member_id.is_empty() {
        return Err(E::InvalidRequest.code());
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::GroupId;

    #[test]
    fn heartbeat_v1_rejects_missing_member_id_and_regex_subscriptions() {
        let work = tempfile::tempdir().unwrap();
        let broker = Broker::open(work.path(), 1024, "127.0.0.1".into(), 9092).unwrap();
        let request = ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("test-group")))
            .with_rebalance_timeout_ms(30_000);
        assert_eq!(
            heartbeat(request.clone(), 1, &broker).error_code,
            E::InvalidRequest.code()
        );
        let request = request
            .with_member_id(StrBytes::from_static_str("client-generated-id"))
            .with_subscribed_topic_regex(Some(StrBytes::from_static_str("orders-.*")));
        let response = heartbeat(request, 1, &broker);
        assert_eq!(response.error_code, E::UnsupportedVersion.code());
        assert!(response.assignment.is_none());
    }
}
