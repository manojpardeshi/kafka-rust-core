//! Range assignment and cooperative ownership for the Kafka consumer protocol.
use crate::Topic;
use kafka_protocol::error::ResponseError as E;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const SESSION_MS: i64 = 8000;
pub(crate) const HEARTBEAT_MS: i32 = 1000;
pub(crate) type Parts = BTreeSet<(Uuid, i32)>;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct ModernState {
    members: BTreeMap<String, Member>,
    epoch: i32,
}
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Member {
    subscriptions: BTreeSet<String>,
    epoch: i32,
    previous_epoch: i32,
    expires: i64,
    rebalance_timeout: i32,
    revocation_deadline: Option<i64>,
    assigned: Parts,
    // Keep old ownership reserved until the consumer confirms revocation.
    revoking: Parts,
}
pub(crate) struct Heartbeat<'a> {
    pub member: &'a str,
    pub epoch: i32,
    pub subscriptions: Option<BTreeSet<String>>,
    pub owned: Option<Parts>,
    pub rebalance_timeout: i32,
}

impl ModernState {
    pub fn active(&mut self, now: i64) -> bool {
        self.members
            .retain(|_, m| m.expires > now && m.revocation_deadline.is_none_or(|d| d > now));
        !self.members.is_empty()
    }
    pub fn validate(&self, member: &str, epoch: i32) -> Result<(), i16> {
        let m = self.members.get(member).ok_or(E::UnknownMemberId.code())?;
        if m.epoch != epoch {
            return Err(E::StaleMemberEpoch.code());
        }
        Ok(())
    }
    fn target(&self, id: &str, topics: &[Topic]) -> Parts {
        let mut target = Parts::new();
        for topic in topics {
            let eligible: Vec<_> = self
                .members
                .iter()
                .filter(|(_, m)| m.subscriptions.contains(&topic.name))
                .map(|(n, _)| n.as_str())
                .collect();
            let Some(index) = eligible.iter().position(|n| *n == id) else {
                continue;
            };
            let count = topic.partitions as usize;
            let quotient = count / eligible.len();
            let remainder = count % eligible.len();
            let start = quotient * index + index.min(remainder);
            let end = start + quotient + usize::from(index < remainder);
            target.extend((start..end).map(|p| (topic.id, p as i32)));
        }
        target
    }
    pub fn heartbeat(
        &mut self,
        req: Heartbeat<'_>,
        topics: &[Topic],
        now: i64,
    ) -> Result<(i32, Option<Parts>), i16> {
        self.active(now);
        if req.epoch == -1 {
            self.members
                .remove(req.member)
                .ok_or(E::UnknownMemberId.code())?;
            return Ok((-1, None));
        }
        let join = req.epoch == 0;
        if req.epoch < 0
            || req.member.is_empty()
            || req.member.len() > 255
            || req.rebalance_timeout == 0
            || req.rebalance_timeout < -1
        {
            return Err(E::InvalidRequest.code());
        }
        if join
            && (req.subscriptions.as_ref().is_none_or(|s| s.is_empty())
                || req.rebalance_timeout <= 0
                || req.owned.as_ref().is_some_and(|p| !p.is_empty()))
        {
            return Err(E::InvalidRequest.code());
        }
        if join && !self.members.contains_key(req.member) && self.members.len() >= 256 {
            return Err(E::GroupMaxSizeReached.code());
        }
        let m = if join {
            self.members.entry(req.member.to_owned()).or_default()
        } else {
            self.members
                .get_mut(req.member)
                .ok_or(E::UnknownMemberId.code())?
        };
        // A lost heartbeat response can leave a client one epoch behind. Replay
        // our assignment without treating that heartbeat as a revocation ack.
        if !join && req.epoch != m.epoch {
            if req.epoch == m.previous_epoch
                && req.owned.as_ref().is_some_and(|p| p.is_subset(&m.assigned))
            {
                m.expires = now + SESSION_MS;
                return Ok((m.epoch, Some(m.assigned.clone())));
            }
            return Err(E::FencedMemberEpoch.code());
        }
        if let Some(subs) = req.subscriptions {
            m.subscriptions = subs;
        }
        if req.rebalance_timeout > 0 {
            m.rebalance_timeout = req.rebalance_timeout;
        }
        if let Some(owned) = req.owned {
            if !join
                && owned
                    .iter()
                    .any(|p| !m.assigned.contains(p) && !m.revoking.contains(p))
            {
                return Err(E::FencedMemberEpoch.code());
            }
            m.revoking.retain(|p| owned.contains(p));
            if m.revoking.is_empty() {
                m.revocation_deadline = None;
            }
        }
        m.expires = now + SESSION_MS;
        let mut target = self.target(req.member, topics);
        for (_, peer) in self
            .members
            .iter()
            .filter(|(id, _)| id.as_str() != req.member)
        {
            target.retain(|p| !peer.assigned.contains(p) && !peer.revoking.contains(p));
        }
        let m = self.members.get_mut(req.member).expect("member has joined");
        if m.assigned != target || m.epoch == 0 {
            m.revoking.extend(m.assigned.difference(&target).copied());
            m.revoking.retain(|p| !target.contains(p));
            if !m.revoking.is_empty() && m.revocation_deadline.is_none() {
                m.revocation_deadline = Some(now + i64::from(m.rebalance_timeout));
            }
            if m.revoking.is_empty() {
                m.revocation_deadline = None;
            }
            m.assigned = target;
            self.epoch = self
                .epoch
                .checked_add(1)
                .ok_or(E::CoordinatorNotAvailable.code())?;
            m.previous_epoch = m.epoch;
            m.epoch = self.epoch;
            return Ok((m.epoch, Some(m.assigned.clone())));
        }
        Ok((m.epoch, join.then(|| m.assigned.clone())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn beat(
        state: &mut ModernState,
        topics: &[Topic],
        id: &str,
        epoch: i32,
        owned: Option<Parts>,
        now: i64,
    ) -> Result<(i32, Option<Parts>), i16> {
        state.heartbeat(
            Heartbeat {
                member: id,
                epoch,
                subscriptions: (epoch == 0).then(|| BTreeSet::from(["orders".into()])),
                owned,
                rebalance_timeout: 30000,
            },
            topics,
            now,
        )
    }

    #[test]
    fn transfer_waits_for_revocation_and_survives_coordinator_reload() {
        let topic = Uuid::new_v4();
        let topics = [Topic {
            id: topic,
            name: "orders".into(),
            partitions: 2,
        }];
        let mut s = ModernState::default();
        let (a, owned) = beat(&mut s, &topics, "a", 0, None, 0).unwrap();
        assert_eq!(owned, Some(Parts::from([(topic, 0), (topic, 1)])));
        let (b, owned) = beat(&mut s, &topics, "b", 0, None, 1).unwrap();
        assert_eq!(owned, Some(Parts::new()));
        let (next, owned) = beat(&mut s, &topics, "a", a, None, 2).unwrap();
        assert_eq!(owned, Some(Parts::from([(topic, 0)])));
        assert_eq!(s.validate("a", a), Err(E::StaleMemberEpoch.code()));
        let mut s: ModernState = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert_eq!(beat(&mut s, &topics, "b", b, None, 3).unwrap(), (b, None));
        // Even a restarted coordinator must wait for the original holder's acknowledgment.
        beat(&mut s, &topics, "a", next, owned, 4).unwrap();
        let (b2, owned) = beat(&mut s, &topics, "b", b, None, 5).unwrap();
        assert_eq!(owned, Some(Parts::from([(topic, 1)])));
        assert!(b2 > b);
        beat(&mut s, &topics, "a", -1, None, 6).unwrap();
        assert_eq!(
            beat(&mut s, &topics, "b", b2, None, 7).unwrap().1,
            Some(Parts::from([(topic, 0), (topic, 1)]))
        );
        assert!(!s.active(7 + SESSION_MS));
        assert_eq!(s.validate("b", b2), Err(E::UnknownMemberId.code()));
    }
}
