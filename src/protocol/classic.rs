use std::io;
use std::thread;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, LeaveGroupResponse, SyncGroupRequest, SyncGroupResponse,
};
use kafka_protocol::protocol::StrBytes;

use super::{decode_body, encode_response};
use crate::Broker;
use crate::groups::classic::{ClassicState, JoinStart};
use crate::groups::with_state;

const POLL_INTERVAL: Duration = Duration::from_millis(80);

fn update<T>(
    broker: &Broker,
    group: &str,
    f: impl FnOnce(&mut ClassicState, i64) -> Result<T, i16>,
) -> Result<T, i16> {
    if group.is_empty() {
        return Err(ResponseError::InvalidGroupId.code());
    }
    with_state(broker, group, |_, state, now| {
        // Persist lease expiration and transitions even when the request was fenced.
        Ok(state
            .allow_classic(now)
            .and_then(|()| f(&mut state.classic, now)))
    })?
}

fn await_result<T>(mut poll: impl FnMut() -> Result<Option<T>, i16>) -> Result<T, i16> {
    loop {
        if let Some(response) = poll()? {
            return Ok(response);
        }
        // Another broker can change this generation while this connection is waiting.
        thread::sleep(POLL_INTERVAL);
    }
}

fn join(broker: &Broker, request: JoinGroupRequest) -> JoinGroupResponse {
    let group = request.group_id.as_str();
    let result =
        update(broker, group, |state, now| state.join(&request, now)).and_then(|step| match step {
            JoinStart::Identify(id) => Ok(JoinGroupResponse::default()
                .with_protocol_name(None)
                .with_member_id(StrBytes::from_string(id))
                .with_error_code(ResponseError::MemberIdRequired.code())),
            JoinStart::Await { member, generation } => await_result(|| {
                update(broker, group, |state, now| {
                    state.join_result(&member, generation, now)
                })
            }),
        });
    result.unwrap_or_else(|code| {
        JoinGroupResponse::default()
            .with_protocol_name(None)
            .with_error_code(code)
    })
}

pub(super) fn handle(
    api: ApiKey,
    version: i16,
    correlation_id: i32,
    frame: &mut Bytes,
    broker: &Broker,
) -> io::Result<Option<BytesMut>> {
    let response = match api {
        ApiKey::JoinGroup => {
            let request = decode_body(frame, version)?;
            encode_response(api, version, correlation_id, &join(broker, request))
        }
        ApiKey::SyncGroup => {
            let request: SyncGroupRequest = decode_body(frame, version)?;
            let response = await_result(|| {
                update(broker, request.group_id.as_str(), |state, now| {
                    state.sync(&request, now)
                })
            })
            .unwrap_or_else(|code| SyncGroupResponse::default().with_error_code(code));
            encode_response(api, version, correlation_id, &response)
        }
        ApiKey::Heartbeat => {
            let request: HeartbeatRequest = decode_body(frame, version)?;
            let code = update(broker, request.group_id.as_str(), |state, now| {
                state.heartbeat(&request, now)
            })
            .err()
            .unwrap_or(0);
            encode_response(
                api,
                version,
                correlation_id,
                &HeartbeatResponse::default().with_error_code(code),
            )
        }
        ApiKey::LeaveGroup => {
            let request: LeaveGroupRequest = decode_body(frame, version)?;
            let response = update(broker, request.group_id.as_str(), |state, now| {
                Ok(state.leave(&request, now))
            })
            .unwrap_or_else(|code| LeaveGroupResponse::default().with_error_code(code));
            encode_response(api, version, correlation_id, &response)
        }
        _ => unreachable!("only classic membership APIs are routed here"),
    }?;
    Ok(Some(response))
}
