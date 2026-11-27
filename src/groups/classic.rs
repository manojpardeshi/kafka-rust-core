use std::collections::{BTreeMap, BTreeSet};

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::{
    HeartbeatRequest, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse,
    SyncGroupRequest, SyncGroupResponse,
};
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MAX_MEMBERS: usize = 256;
const MAX_TIMEOUT_MS: i32 = 30 * 60 * 1000;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
enum Phase {
    #[default]
    Empty,
    Preparing {
        deadline: i64,
    },
    Completing {
        deadline: i64,
    },
    Stable,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct ClassicState {
    generation: i32,
    phase: Phase,
    protocol_type: String,
    protocol: String,
    leader: String,
    members: BTreeMap<String, Member>,
    // Dynamic members receive this ID in MEMBER_ID_REQUIRED before they join a generation.
    pending: BTreeMap<String, i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Member {
    instance: Option<String>,
    protocols: Vec<(String, Vec<u8>)>,
    session_ms: i32,
    rebalance_ms: i32,
    expires: i64,
    joined: bool,
    assignment: Vec<u8>,
}

pub(crate) enum JoinStart {
    Identify(String),
    Await { member: String, generation: i32 },
}

fn string(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

impl ClassicState {
    pub(crate) fn active(&mut self, now: i64) -> bool {
        self.advance(now);
        !self.members.is_empty() || !self.pending.is_empty()
    }

    fn next_generation(&self) -> i32 {
        self.generation.checked_add(1).unwrap_or(1)
    }

    fn rebalance_deadline(&self, now: i64) -> i64 {
        now + i64::from(
            self.members
                .values()
                .map(|m| m.rebalance_ms)
                .max()
                .unwrap_or(0),
        )
    }

    fn prepare(&mut self, now: i64) {
        if self.members.is_empty() {
            self.phase = Phase::Empty;
            self.protocol_type.clear();
            self.protocol.clear();
            self.leader.clear();
        } else if !matches!(self.phase, Phase::Preparing { .. }) {
            for member in self.members.values_mut() {
                member.joined = false;
            }
            self.phase = Phase::Preparing {
                deadline: self.rebalance_deadline(now),
            };
        }
    }

    // Recompute deadlines under the per-group SQL lock using the database clock.
    // Members with JoinGroup outstanding remain eligible until the join barrier closes.
    fn advance(&mut self, now: i64) {
        self.pending.retain(|_, deadline| *deadline > now);
        let previous = self.members.len();
        match self.phase {
            Phase::Preparing { deadline } => {
                self.members
                    .retain(|_, m| m.joined || (now < deadline && now < m.expires));
            }
            _ => self.members.retain(|_, m| now < m.expires),
        }
        if previous != self.members.len()
            || matches!(self.phase, Phase::Completing { deadline } if now >= deadline)
        {
            self.prepare(now);
        }
        if matches!(self.phase, Phase::Preparing { .. })
            && !self.members.is_empty()
            && self.members.values().all(|m| m.joined)
        {
            self.generation = self.next_generation();
            if !self.members.contains_key(&self.leader) {
                self.leader = self.members.keys().next().unwrap().clone();
            }
            self.protocol = self.elect_protocol();
            self.phase = Phase::Completing {
                deadline: self.rebalance_deadline(now),
            };
            for member in self.members.values_mut() {
                member.expires = now + i64::from(member.session_ms);
                member.assignment.clear();
            }
        }
    }

    // Each member votes for its first preference among the protocols everyone supports.
    fn elect_protocol(&self) -> String {
        let leader = &self.members[&self.leader];
        let common: BTreeSet<&str> = leader
            .protocols
            .iter()
            .map(|(p, _)| p.as_str())
            .filter(|p| {
                self.members
                    .values()
                    .all(|m| m.protocols.iter().any(|(s, _)| s.as_str() == *p))
            })
            .collect();
        let mut votes = BTreeMap::<&str, usize>::new();
        for member in self.members.values() {
            let (choice, _) = member
                .protocols
                .iter()
                .find(|(p, _)| common.contains(p.as_str()))
                .unwrap();
            *votes.entry(choice.as_str()).or_default() += 1;
        }
        // Resolve a tie in the leader's preference order.
        leader
            .protocols
            .iter()
            .rev()
            .filter(|(p, _)| common.contains(p.as_str()))
            .max_by_key(|(p, _)| votes.get(p.as_str()).copied().unwrap_or(0))
            .unwrap()
            .0
            .clone()
    }

    pub(crate) fn join(
        &mut self,
        request: &JoinGroupRequest,
        require_known_member_id: bool,
        now: i64,
    ) -> Result<JoinStart, i16> {
        self.advance(now);
        if !(1..=MAX_TIMEOUT_MS).contains(&request.session_timeout_ms)
            || !(1..=MAX_TIMEOUT_MS).contains(&request.rebalance_timeout_ms)
        {
            return Err(ResponseError::InvalidSessionTimeout.code());
        }
        let instance = request.group_instance_id.as_ref().map(StrBytes::as_str);
        if instance == Some("") {
            return Err(ResponseError::InvalidRequest.code());
        }
        let previous_static = instance.and_then(|id| self.member_for_instance(id));
        let requested_id = request.member_id.as_str();
        if requested_id.is_empty()
            && previous_static.is_none()
            && self.members.len() + self.pending.len() >= MAX_MEMBERS
        {
            return Err(ResponseError::GroupMaxSizeReached.code());
        }
        if !requested_id.is_empty() && !self.pending.contains_key(requested_id) {
            self.check_instance(requested_id, instance)?;
        }
        let protocol_type = request.protocol_type.as_str();
        let names: BTreeSet<&str> = request.protocols.iter().map(|p| p.name.as_str()).collect();
        let replacing = if requested_id.is_empty() {
            previous_static.as_deref()
        } else {
            Some(requested_id)
        };
        if protocol_type.is_empty()
            || names.is_empty()
            || names.contains("")
            || names.len() != request.protocols.len()
            || (!self.members.is_empty() && self.protocol_type != protocol_type)
            || !names.iter().any(|name| {
                self.members
                    .iter()
                    .filter(|(id, _)| Some(id.as_str()) != replacing)
                    .all(|(_, m)| m.protocols.iter().any(|(p, _)| p.as_str() == *name))
            })
        {
            return Err(ResponseError::InconsistentGroupProtocol.code());
        }

        let id = if requested_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            requested_id.to_owned()
        };
        if require_known_member_id && requested_id.is_empty() && instance.is_none() {
            self.pending
                .insert(id.clone(), now + i64::from(request.session_timeout_ms));
            return Ok(JoinStart::Identify(id));
        }
        if self.pending.contains_key(&id) && instance.is_some() {
            return Err(ResponseError::InvalidRequest.code());
        }
        if requested_id.is_empty()
            && let Some(old) = previous_static
        {
            self.members.remove(&old);
        }

        self.pending.remove(&id);
        let protocols: Vec<_> = request
            .protocols
            .iter()
            .map(|p| (p.name.as_str().to_owned(), p.metadata.to_vec()))
            .collect();
        let unchanged = self
            .members
            .get(&id)
            .is_some_and(|m| m.protocols == protocols);
        let reuse = unchanged
            && (matches!(self.phase, Phase::Completing { .. })
                || (matches!(self.phase, Phase::Stable) && self.leader != id));
        let member = self.members.entry(id.clone()).or_insert_with(|| Member {
            instance: instance.map(str::to_owned),
            protocols: Vec::new(),
            session_ms: 0,
            rebalance_ms: 0,
            expires: 0,
            joined: false,
            assignment: Vec::new(),
        });
        member.protocols = protocols;
        member.session_ms = request.session_timeout_ms;
        member.rebalance_ms = request.rebalance_timeout_ms;
        member.expires = now + i64::from(member.session_ms);
        if !reuse {
            self.protocol_type = protocol_type.to_owned();
            self.prepare(now);
            self.members.get_mut(&id).unwrap().joined = true;
        }
        let generation = if reuse {
            self.generation
        } else {
            self.next_generation()
        };
        self.advance(now);
        Ok(JoinStart::Await {
            member: id,
            generation,
        })
    }

    pub(crate) fn join_result(
        &mut self,
        id: &str,
        generation: i32,
        now: i64,
    ) -> Result<Option<JoinGroupResponse>, i16> {
        self.advance(now);
        if !self.members.contains_key(id) {
            return Err(ResponseError::UnknownMemberId.code());
        }
        if matches!(self.phase, Phase::Preparing { .. }) && generation == self.next_generation() {
            return Ok(None);
        }
        if self.generation != generation || matches!(self.phase, Phase::Preparing { .. }) {
            return Err(ResponseError::RebalanceInProgress.code());
        }
        let members = if id == self.leader {
            self.members
                .iter()
                .map(|(id, m)| {
                    let (_, metadata) = m
                        .protocols
                        .iter()
                        .find(|(p, _)| p == &self.protocol)
                        .unwrap();
                    JoinGroupResponseMember::default()
                        .with_member_id(string(id))
                        .with_group_instance_id(m.instance.as_deref().map(string))
                        .with_metadata(metadata.clone().into())
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(Some(
            JoinGroupResponse::default()
                .with_generation_id(generation)
                .with_protocol_type(Some(string(&self.protocol_type)))
                .with_protocol_name(Some(string(&self.protocol)))
                .with_member_id(string(id))
                .with_leader(string(&self.leader))
                .with_members(members),
        ))
    }

    fn member_for_instance(&self, instance: &str) -> Option<String> {
        self.members
            .iter()
            .find(|(_, m)| m.instance.as_deref() == Some(instance))
            .map(|(id, _)| id.clone())
    }

    pub(crate) fn check_instance(&self, id: &str, instance: Option<&str>) -> Result<(), i16> {
        if let Some(instance) = instance
            && self
                .member_for_instance(instance)
                .is_some_and(|owner| owner != id)
        {
            return Err(ResponseError::FencedInstanceId.code());
        }
        let m = self
            .members
            .get(id)
            .ok_or(ResponseError::UnknownMemberId.code())?;
        if m.instance.as_deref() != instance {
            return Err(ResponseError::FencedInstanceId.code());
        }
        Ok(())
    }

    fn check_generation(&self, id: &str, generation: i32) -> Result<(), i16> {
        if !self.members.contains_key(id) {
            return Err(ResponseError::UnknownMemberId.code());
        }
        if self.generation != generation {
            return Err(ResponseError::IllegalGeneration.code());
        }
        Ok(())
    }

    fn renew(&mut self, id: &str, now: i64) {
        let m = self.members.get_mut(id).unwrap();
        m.expires = now + i64::from(m.session_ms);
    }

    pub(crate) fn sync(
        &mut self,
        request: &SyncGroupRequest,
        require_protocol: bool,
        now: i64,
    ) -> Result<Option<SyncGroupResponse>, i16> {
        self.advance(now);
        let id = request.member_id.as_str();
        self.check_instance(id, request.group_instance_id.as_ref().map(StrBytes::as_str))?;
        self.check_generation(id, request.generation_id)?;
        if matches!(self.phase, Phase::Preparing { .. }) {
            return Err(ResponseError::RebalanceInProgress.code());
        }
        if require_protocol
            && (request.protocol_type.as_ref().map(StrBytes::as_str)
                != Some(self.protocol_type.as_str())
                || request.protocol_name.as_ref().map(StrBytes::as_str)
                    != Some(self.protocol.as_str()))
        {
            return Err(ResponseError::InconsistentGroupProtocol.code());
        }
        if id != self.leader && !request.assignments.is_empty() {
            return Err(ResponseError::InvalidRequest.code());
        }
        if matches!(self.phase, Phase::Completing { .. }) {
            if id != self.leader {
                return Ok(None);
            }
            let assigned: BTreeSet<&str> = request
                .assignments
                .iter()
                .map(|a| a.member_id.as_str())
                .collect();
            if assigned.len() != request.assignments.len()
                || assigned.iter().any(|id| !self.members.contains_key(*id))
            {
                return Err(ResponseError::InvalidRequest.code());
            }
            // Members omitted by the leader get the empty assignment for this generation.
            for assignment in &request.assignments {
                self.members
                    .get_mut(assignment.member_id.as_str())
                    .unwrap()
                    .assignment = assignment.assignment.to_vec();
            }
            self.phase = Phase::Stable;
        }
        self.renew(id, now);
        Ok(Some(
            SyncGroupResponse::default()
                .with_protocol_type(Some(string(&self.protocol_type)))
                .with_protocol_name(Some(string(&self.protocol)))
                .with_assignment(self.members[id].assignment.clone().into()),
        ))
    }

    pub(crate) fn heartbeat(&mut self, request: &HeartbeatRequest, now: i64) -> Result<(), i16> {
        self.advance(now);
        let id = request.member_id.as_str();
        self.check_instance(id, request.group_instance_id.as_ref().map(StrBytes::as_str))?;
        self.check_generation(id, request.generation_id)?;
        if matches!(self.phase, Phase::Preparing { .. }) {
            self.renew(id, now);
            return Err(ResponseError::RebalanceInProgress.code());
        }
        if !matches!(self.phase, Phase::Stable) {
            return Err(ResponseError::RebalanceInProgress.code());
        }
        self.renew(id, now);
        Ok(())
    }

    pub(crate) fn leave(&mut self, request: &LeaveGroupRequest, now: i64) -> LeaveGroupResponse {
        self.advance(now);
        let mut responses = Vec::with_capacity(request.members.len());
        let mut removed = false;
        for member in &request.members {
            let instance = member.group_instance_id.as_ref().map(StrBytes::as_str);
            let mut id = member.member_id.as_str().to_owned();
            if id.is_empty()
                && let Some(found) = instance.and_then(|name| self.member_for_instance(name))
            {
                id = found;
            }
            let result = if instance.is_none() && self.pending.remove(&id).is_some() {
                Ok(())
            } else {
                self.check_instance(&id, instance).map(|()| {
                    self.members.remove(&id);
                    removed = true;
                })
            };
            responses.push(
                MemberResponse::default()
                    .with_member_id(member.member_id.clone())
                    .with_group_instance_id(member.group_instance_id.clone())
                    .with_error_code(result.err().unwrap_or(0)),
            );
        }
        if removed {
            self.prepare(now);
            self.advance(now);
        }
        LeaveGroupResponse::default().with_members(responses)
    }
}

pub(crate) fn validate_commit(
    state: &mut ClassicState,
    member: &str,
    generation: i32,
    now: i64,
) -> Result<(), i16> {
    state.advance(now);
    if generation == -1 && member.is_empty() && state.members.is_empty() {
        return Ok(());
    }
    state.check_generation(member, generation)?;
    if matches!(state.phase, Phase::Completing { .. }) {
        return Err(ResponseError::RebalanceInProgress.code());
    }
    // Preparing members may commit revoked partitions before rejoining the barrier.
    state.renew(member, now);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
    use kafka_protocol::messages::leave_group_request::MemberIdentity;
    use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;

    fn request(metadata: &'static [u8]) -> JoinGroupRequest {
        JoinGroupRequest::default()
            .with_protocol_type(string("consumer"))
            .with_session_timeout_ms(1000)
            .with_rebalance_timeout_ms(5000)
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(string("range"))
                    .with_metadata(metadata.into()),
            ])
    }

    fn register(state: &mut ClassicState, metadata: &'static [u8], now: i64) -> JoinGroupRequest {
        let req = request(metadata);
        let JoinStart::Identify(id) = state.join(&req, true, now).unwrap() else {
            panic!()
        };
        req.with_member_id(string(&id))
    }

    fn join_generation(state: &mut ClassicState, req: &JoinGroupRequest, now: i64) -> i32 {
        let JoinStart::Await { member, generation } = state.join(req, true, now).unwrap() else {
            panic!()
        };
        assert_eq!(member, req.member_id.as_str());
        generation
    }

    fn sync(id: &str, generation: i32) -> SyncGroupRequest {
        SyncGroupRequest::default()
            .with_member_id(string(id))
            .with_generation_id(generation)
            .with_protocol_type(Some(string("consumer")))
            .with_protocol_name(Some(string("range")))
    }

    fn assignment(id: &str, bytes: &'static [u8]) -> SyncGroupRequestAssignment {
        SyncGroupRequestAssignment::default()
            .with_member_id(string(id))
            .with_assignment(bytes.into())
    }

    #[test]
    fn join_barrier_and_assignment_survive_reload_and_fence_old_generations() {
        let mut state = ClassicState::default();
        let a = register(&mut state, b"sub a", 0);
        let aid = a.member_id.as_str();
        let gen1 = join_generation(&mut state, &a, 1);
        assert_eq!(
            state
                .join_result(aid, gen1, 1)
                .unwrap()
                .unwrap()
                .leader
                .as_str(),
            aid
        );
        state
            .sync(
                &sync(aid, gen1).with_assignments(vec![assignment(aid, b"both")]),
                true,
                2,
            )
            .unwrap();
        let b = register(&mut state, b"sub b", 3);
        let bid = b.member_id.as_str();
        let gen2 = join_generation(&mut state, &b, 4);
        assert!(state.join_result(bid, gen2, 4).unwrap().is_none());
        let hb = HeartbeatRequest::default()
            .with_member_id(a.member_id.clone())
            .with_generation_id(gen1);
        assert_eq!(
            state.heartbeat(&hb, 5),
            Err(ResponseError::RebalanceInProgress.code())
        );
        assert_eq!(validate_commit(&mut state, aid, gen1, 5), Ok(()));
        assert_eq!(join_generation(&mut state, &a, 6), gen2);
        let leader = state.join_result(aid, gen2, 6).unwrap().unwrap();
        let follower = state.join_result(bid, gen2, 6).unwrap().unwrap();
        assert!(follower.members.is_empty());
        assert_eq!(leader.leader.as_str(), aid);
        assert_eq!(leader.members.len(), 2);
        assert!(
            leader
                .members
                .iter()
                .any(|m| m.member_id == b.member_id && m.metadata.as_ref() == b"sub b")
        );
        let mut state: ClassicState =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(
            validate_commit(&mut state, aid, gen1, 7),
            Err(ResponseError::IllegalGeneration.code())
        );
        assert_eq!(
            state.heartbeat(&hb, 7),
            Err(ResponseError::IllegalGeneration.code())
        );
        assert_eq!(state.sync(&sync(bid, gen2), true, 7).unwrap(), None);
        let result = state
            .sync(
                &sync(aid, gen2)
                    .with_assignments(vec![assignment(aid, b"even"), assignment(bid, b"odd")]),
                true,
                8,
            )
            .unwrap()
            .unwrap();
        assert_eq!(result.assignment.as_ref(), b"even");
        assert_eq!(
            state
                .sync(&sync(bid, gen2), true, 9)
                .unwrap()
                .unwrap()
                .assignment
                .as_ref(),
            b"odd"
        );

        let leave = LeaveGroupRequest::default().with_members(vec![
            MemberIdentity::default().with_member_id(a.member_id.clone()),
        ]);
        assert_eq!(state.leave(&leave, 10).members[0].error_code, 0);
        assert_eq!(
            validate_commit(&mut state, aid, gen2, 10),
            Err(ResponseError::UnknownMemberId.code())
        );
        let gen3 = join_generation(&mut state, &b, 11);
        let result = state.join_result(bid, gen3, 11).unwrap().unwrap();
        assert_eq!(result.members.len(), 1);
        assert_eq!(result.leader.as_str(), bid);
        assert!(gen3 > gen2 && gen2 > gen1);
    }

    #[test]
    fn abandoned_member_expires_while_a_new_join_is_waiting() {
        let mut state = ClassicState::default();
        let a = register(&mut state, b"a", 0);
        let gen1 = join_generation(&mut state, &a, 1);
        state
            .sync(&sync(a.member_id.as_str(), gen1), true, 2)
            .unwrap();
        let b = register(&mut state, b"b", 800);
        let gen2 = join_generation(&mut state, &b, 801);
        assert!(
            state
                .join_result(b.member_id.as_str(), gen2, 1001)
                .unwrap()
                .is_none()
        );
        let joined = state
            .join_result(b.member_id.as_str(), gen2, 1002)
            .unwrap()
            .unwrap();
        assert_eq!(joined.members.len(), 1);
        assert_eq!(joined.leader, b.member_id);
        assert_eq!(
            validate_commit(&mut state, a.member_id.as_str(), gen1, 1003),
            Err(ResponseError::UnknownMemberId.code())
        );
        assert_eq!(
            validate_commit(&mut state, "", -1, 1003),
            Err(ResponseError::UnknownMemberId.code())
        );
        assert_eq!(validate_commit(&mut state, "", -1, 2002), Ok(()));
    }

    #[test]
    fn static_instance_replacement_fences_the_displaced_member() {
        let mut state = ClassicState::default();
        let req = request(b"same").with_group_instance_id(Some(string("static-a")));
        let JoinStart::Await {
            member: old,
            generation,
        } = state.join(&req, true, 1).unwrap()
        else {
            panic!()
        };
        state
            .sync(
                &sync(&old, generation).with_group_instance_id(req.group_instance_id.clone()),
                true,
                2,
            )
            .unwrap();
        let JoinStart::Await { member: new, .. } = state.join(&req, true, 3).unwrap() else {
            panic!()
        };
        assert_ne!(old, new);
        let heartbeat = HeartbeatRequest::default()
            .with_member_id(string(&old))
            .with_generation_id(generation)
            .with_group_instance_id(req.group_instance_id);
        assert_eq!(
            state.heartbeat(&heartbeat, 4),
            Err(ResponseError::FencedInstanceId.code())
        );
    }

    #[test]
    fn unsupported_protocol_does_not_disturb_current_members() {
        let mut state = ClassicState::default();
        let a = register(&mut state, b"a", 0);
        let generation = join_generation(&mut state, &a, 1);
        state
            .sync(&sync(a.member_id.as_str(), generation), true, 2)
            .unwrap();
        let other = request(b"").with_protocols(vec![
            JoinGroupRequestProtocol::default().with_name(string("other")),
        ]);
        assert_eq!(
            state.join(&other, true, 3).err(),
            Some(ResponseError::InconsistentGroupProtocol.code())
        );
        assert_eq!(
            validate_commit(&mut state, a.member_id.as_str(), generation, 4),
            Ok(())
        );
    }
}
