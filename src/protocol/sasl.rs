use super::{decode_body, encode_response, handle_frame, invalid_data, read_frame, write_frame};
use crate::{Broker, security::Authenticated};
use bytes::{Buf, Bytes};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, RequestHeader, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
    SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, StrBytes};
use rsasl::prelude::{Mechname, SASLConfig, SASLServer};
use std::{
    io::{self, Read, Write},
    sync::Arc,
};

pub(super) const APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::SaslHandshake, 1, 1),
    (ApiKey::SaslAuthenticate, 0, 2),
];
const MECHANISM: &str = "SCRAM-SHA-256";

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Kafka listener authentication failed",
    )
}

fn next(reader: &mut impl Read) -> io::Result<Bytes> {
    read_frame(reader, 64 * 1024)?.ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
}

fn header(frame: &mut Bytes, api: ApiKey, min: i16, max: i16) -> io::Result<RequestHeader> {
    let mut prefix = &frame[..4];
    if prefix.get_i16() != api as i16 {
        return Err(denied());
    }
    let version = prefix.get_i16();
    if !(min..=max).contains(&version) {
        return Err(invalid_data("unsupported Kafka SASL version"));
    }
    RequestHeader::decode(frame, api.request_header_version(version)).map_err(invalid_data)
}

pub(crate) fn authenticate(
    stream: &mut (impl Read + Write),
    broker: &Broker,
    config: &Arc<SASLConfig>,
) -> io::Result<()> {
    let mut frame = next(stream)?;
    // Versions negotiation is the only ordinary Kafka handler callable before
    // authentication. The client's first request can also be SaslHandshake.
    // Allow one retry with a supported ApiVersions version.
    for _ in 0..2 {
        if (&frame[..2]).get_i16() != ApiKey::ApiVersions as i16 {
            break;
        }
        let reply = handle_frame(frame, broker, true)?.ok_or_else(denied)?;
        write_frame(stream, &reply)?;
        frame = next(stream)?;
    }
    let api = ApiKey::SaslHandshake;
    let h = header(&mut frame, api, 1, 1)?;
    let request: SaslHandshakeRequest = decode_body(&mut frame, h.request_api_version)?;
    let supported = request.mechanism.as_str() == MECHANISM;
    let mut reply = SaslHandshakeResponse::default()
        .with_mechanisms(vec![StrBytes::from_static_str(MECHANISM)]);
    if !supported {
        reply.error_code = ResponseError::UnsupportedSaslMechanism.code();
    }
    write_frame(
        stream,
        &encode_response(api, h.request_api_version, h.correlation_id, &reply)?,
    )?;
    if !supported {
        return Err(denied());
    }

    let mut session = SASLServer::<Authenticated>::new(config.clone())
        .start_suggested(Mechname::parse(MECHANISM.as_bytes()).expect("static SASL mechanism"))
        .map_err(|_| denied())?;
    let api = ApiKey::SaslAuthenticate;
    loop {
        let mut frame = next(stream)?;
        let h = header(&mut frame, api, 0, 2)?;
        let req: SaslAuthenticateRequest = decode_body(&mut frame, h.request_api_version)?;
        let mut output = Vec::new();
        let step = session.step(Some(&req.auth_bytes), &mut output);
        let finished = step.as_ref().is_ok_and(|state| !state.is_running());
        // A completed SCRAM exchange can carry an error token. Only the
        // library's successful proof-validation callback authorizes Kafka data.
        let rejected = step.is_err() || (finished && session.validation() != Some(true));
        let reply = if rejected {
            SaslAuthenticateResponse::default()
                .with_error_code(ResponseError::SaslAuthenticationFailed.code())
                .with_error_message(Some(StrBytes::from_static_str("Invalid SCRAM credentials")))
        } else {
            SaslAuthenticateResponse::default().with_auth_bytes(output.into())
        };
        write_frame(
            stream,
            &encode_response(api, h.request_api_version, h.correlation_id, &reply)?,
        )?;
        if rejected {
            return Err(denied());
        }
        if finished {
            return Ok(());
        }
    }
}
