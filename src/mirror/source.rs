use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::PartitionData;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    ApiKey, DescribeConfigsRequest, DescribeConfigsResponse, FetchRequest, FetchResponse,
    ListOffsetsRequest, ListOffsetsResponse, MetadataRequest, MetadataResponse, RequestHeader,
    ResponseHeader, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
    SaslHandshakeResponse, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use uuid::Uuid;

use crate::storage::batch;

const METADATA_VERSION: i16 = 12;
const LIST_OFFSETS_VERSION: i16 = 6;
const DESCRIBE_CONFIGS_VERSION: i16 = 4;
const FETCH_VERSION: i16 = 13;
const TOPIC_RESOURCE: i8 = 2;
const EARLIEST: i64 = -2;
const LATEST: i64 = -1;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const FETCH_BYTES: i32 = 4 * 1024 * 1024;
const MAX_FRAME: usize = 128 * 1024 * 1024 + 1024;

pub(super) struct Source {
    pub cluster_id: String,
    pub topic_id: Uuid,
    bootstrap: Vec<String>,
    topic: TopicName,
    partitions: Vec<Leader>,
    observed: Vec<Option<(i64, i64)>>,
    wire: Wire,
}

struct Leader {
    address: String,
    epoch: i32,
}

struct Metadata {
    cluster_id: String,
    topic_id: Uuid,
    partitions: Vec<Leader>,
}

impl Source {
    pub fn open(bootstrap: &str, topic: &str) -> io::Result<Self> {
        let bootstrap: Vec<String> = bootstrap.split(',').map(|s| s.trim().to_owned()).collect();
        if bootstrap.iter().any(String::is_empty) || topic.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mirror requires plaintext Kafka host:port endpoints and a source topic",
            ));
        }
        let topic = TopicName(StrBytes::from_string(topic.to_owned()));
        let mut wire = Wire {
            credentials: plain_credentials()?,
            ..Wire::default()
        };
        let metadata = metadata(&mut wire, &bootstrap, &topic)?;
        let mut source = Self {
            cluster_id: metadata.cluster_id,
            topic_id: metadata.topic_id,
            bootstrap,
            topic,
            observed: vec![None; metadata.partitions.len()],
            partitions: metadata.partitions,
            wire,
        };
        source.check_cleanup_policy()?;
        source.refresh()?;
        Ok(source)
    }

    fn refresh(&mut self) -> io::Result<()> {
        let current = metadata(&mut self.wire, &self.bootstrap, &self.topic)?;
        if current.cluster_id != self.cluster_id || current.topic_id != self.topic_id {
            return Err(invalid("upstream cluster or topic identity changed"));
        }
        if current.partitions.len() != self.partitions.len() {
            return Err(invalid("upstream topic partition count changed"));
        }
        for (previous, current) in self.partitions.iter().zip(&current.partitions) {
            if current.epoch < previous.epoch {
                return Err(invalid("upstream partition leader epoch regressed"));
            }
        }
        self.partitions = current.partitions;
        self.wire.streams.retain(|address, _| {
            self.bootstrap.contains(address)
                || self
                    .partitions
                    .iter()
                    .any(|leader| leader.address == *address)
        });
        Ok(())
    }

    fn check_cleanup_policy(&mut self) -> io::Result<()> {
        let policy = StrBytes::from_static_str("cleanup.policy");
        let request = DescribeConfigsRequest::default().with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(TOPIC_RESOURCE)
                .with_resource_name(self.topic.0.clone())
                .with_configuration_keys(Some(vec![policy.clone()])),
        ]);
        let response: DescribeConfigsResponse = self.wire.rpc(
            &self.partitions[0].address,
            ApiKey::DescribeConfigs,
            DESCRIBE_CONFIGS_VERSION,
            &request,
        )?;
        let [result] = response.results.as_slice() else {
            return Err(invalid(
                "upstream DescribeConfigs returned an unexpected resource count",
            ));
        };
        check_error("DescribeConfigs", result.error_code)?;
        if result.resource_type != TOPIC_RESOURCE || result.resource_name != self.topic.0 {
            return Err(invalid("upstream DescribeConfigs returned the wrong topic"));
        }
        let [config] = result.configs.as_slice() else {
            return Err(invalid(
                "upstream DescribeConfigs did not return cleanup.policy",
            ));
        };
        if config.name != policy || config.value.as_ref().map(StrBytes::as_str) != Some("delete") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the upstream topic must have cleanup.policy=delete",
            ));
        }
        Ok(())
    }

    pub fn bounds(&mut self) -> io::Result<Vec<(i64, i64)>> {
        self.refresh()?;
        self.check_cleanup_policy()?;
        let lower = self.list_offsets(EARLIEST)?;
        let upper = self.list_offsets(LATEST)?;
        // ListOffsets identifies topics by name. Fence the preceding calls with UUID checks.
        self.refresh()?;
        let bounds: Vec<_> = lower.into_iter().zip(upper).collect();
        for (index, &(start, end)) in bounds.iter().enumerate() {
            self.check_window(index, start, end)?;
        }
        for (observed, &bounds) in self.observed.iter_mut().zip(&bounds) {
            *observed = Some(bounds);
        }
        Ok(bounds)
    }

    fn list_offsets(&mut self, timestamp: i64) -> io::Result<Vec<i64>> {
        let mut by_broker = BTreeMap::<&str, Vec<ListOffsetsPartition>>::new();
        for (index, leader) in self.partitions.iter().enumerate() {
            by_broker.entry(&leader.address).or_default().push(
                ListOffsetsPartition::default()
                    .with_partition_index(index as i32)
                    .with_current_leader_epoch(leader.epoch)
                    .with_timestamp(timestamp),
            );
        }
        let mut offsets = vec![None; self.partitions.len()];
        for (address, partitions) in by_broker {
            let partition_count = partitions.len();
            let request = ListOffsetsRequest::default()
                .with_replica_id((-1).into())
                .with_topics(vec![
                    ListOffsetsTopic::default()
                        .with_name(self.topic.clone())
                        .with_partitions(partitions),
                ]);
            let response: ListOffsetsResponse =
                self.wire
                    .rpc(address, ApiKey::ListOffsets, LIST_OFFSETS_VERSION, &request)?;
            let [topic] = response.topics.as_slice() else {
                return Err(invalid(
                    "upstream ListOffsets returned an unexpected topic count",
                ));
            };
            if topic.name != self.topic || topic.partitions.len() != partition_count {
                return Err(invalid(
                    "upstream ListOffsets returned unexpected partitions",
                ));
            }
            for partition in &topic.partitions {
                check_error("ListOffsets", partition.error_code)?;
                let index = partition.partition_index as usize;
                if self
                    .partitions
                    .get(index)
                    .map(|leader| leader.address.as_str())
                    != Some(address)
                    || offsets[index].replace(partition.offset).is_some()
                {
                    return Err(invalid(
                        "upstream ListOffsets returned an unexpected partition",
                    ));
                }
            }
        }
        offsets
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid("upstream ListOffsets omitted a partition"))
    }

    fn check_window(&self, index: usize, start: i64, end: i64) -> io::Result<()> {
        if start < 0 || end < start {
            return Err(invalid(format!(
                "upstream partition {index} reported an invalid offset range {start}..{end}"
            )));
        }
        if let Some((previous_start, previous_end)) = self.observed[index]
            && (start < previous_start || end < previous_end)
        {
            return Err(invalid(format!(
                "upstream partition {index} offset range regressed from {previous_start}..{previous_end} to {start}..{end}"
            )));
        }
        Ok(())
    }

    pub fn fetch(&mut self, partition: i32, offset: i64) -> io::Result<Vec<Bytes>> {
        self.fetch_after(partition, offset, None)
    }

    pub fn fetch_after(
        &mut self,
        partition: i32,
        offset: i64,
        last_epoch: Option<i32>,
    ) -> io::Result<Vec<Bytes>> {
        let mut data = self.fetch_partition(partition, offset, last_epoch)?;
        if matches!(
            ResponseError::try_from_code(data.error_code),
            Some(
                ResponseError::NotLeaderOrFollower
                    | ResponseError::FencedLeaderEpoch
                    | ResponseError::UnknownLeaderEpoch
            )
        ) {
            self.refresh()?;
            self.check_cleanup_policy()?;
            data = self.fetch_partition(partition, offset, last_epoch)?;
        }
        if data.error_code == ResponseError::OffsetOutOfRange.code() {
            return Err(invalid(format!(
                "upstream partition {partition} offset {offset} is out of range or its source leader epoch is unverifiable"
            )));
        }
        check_error("Fetch partition", data.error_code)?;
        if data.diverging_epoch.epoch != -1 || data.diverging_epoch.end_offset != -1 {
            return Err(invalid(format!(
                "upstream partition {partition} diverged at epoch {} ending at offset {} while fetching offset {offset}",
                data.diverging_epoch.epoch, data.diverging_epoch.end_offset
            )));
        }
        let index = partition as usize;
        let start = data.log_start_offset;
        let end = data.high_watermark;
        self.check_window(index, start, end)?;
        if !(start..=end).contains(&offset) {
            return Err(invalid(format!(
                "upstream partition {partition} offset {offset} is outside retained range {start}..{end}"
            )));
        }
        let batches = split_batches(data.records.unwrap_or_default(), offset, end)?;
        self.observed[index] = Some((start, end));
        Ok(batches)
    }

    fn fetch_partition(
        &mut self,
        partition: i32,
        offset: i64,
        last_epoch: Option<i32>,
    ) -> io::Result<PartitionData> {
        let leader = self
            .partitions
            .get(partition as usize)
            .ok_or_else(|| invalid(format!("unknown upstream partition {partition}")))?;
        if last_epoch.is_some_and(|epoch| epoch < 0 || epoch > leader.epoch) {
            return Err(invalid(format!(
                "cannot verify upstream partition {partition} at offset {offset} with last fetched epoch {last_epoch:?}"
            )));
        }
        let request = FetchRequest::default()
            .with_max_bytes(FETCH_BYTES)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic_id(self.topic_id)
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(partition)
                            .with_current_leader_epoch(leader.epoch)
                            .with_fetch_offset(offset)
                            .with_last_fetched_epoch(last_epoch.unwrap_or(-1))
                            .with_partition_max_bytes(FETCH_BYTES),
                    ]),
            ]);
        // Defaults are read-uncommitted and a sessionless consumer request. Inspect every
        // fetched batch, including transactional data and control markers.
        let response: FetchResponse =
            self.wire
                .rpc(&leader.address, ApiKey::Fetch, FETCH_VERSION, &request)?;
        check_error("Fetch", response.error_code)?;
        if response.responses.len() != 1 {
            return Err(invalid("upstream Fetch returned an unexpected topic count"));
        }
        let topic = response.responses.into_iter().next().unwrap();
        if topic.topic_id != self.topic_id {
            return Err(invalid("upstream Fetch returned the wrong topic UUID"));
        }
        if topic.partitions.len() != 1 {
            return Err(invalid(
                "upstream Fetch returned an unexpected partition count",
            ));
        }
        let data = topic.partitions.into_iter().next().unwrap();
        if data.partition_index != partition {
            return Err(invalid("upstream Fetch returned the wrong partition"));
        }
        Ok(data)
    }
}

fn split_batches(mut records: Bytes, offset: i64, high_watermark: i64) -> io::Result<Vec<Bytes>> {
    let mut batches = Vec::new();
    let mut next = offset;
    while records.has_remaining() && next < high_watermark {
        // Kafka can slice the log at max_bytes, leaving a partial final batch.
        // Return the complete prefix so the following Fetch starts at that batch.
        if !batches.is_empty() && records.len() < batch::PREFIX {
            break;
        }
        let length = batch::length(&records)?;
        if records.len() < length {
            if !batches.is_empty() {
                break;
            }
            return Err(invalid("upstream Fetch returned a partial record batch"));
        }
        if records[16] != 2 {
            return Err(invalid("upstream Fetch returned a non-magic-2 batch"));
        }
        let source = records.split_to(length);
        let start = i64::from_be_bytes(source[..8].try_into().unwrap());
        let delta = i32::from_be_bytes(source[23..27].try_into().unwrap());
        let count = i32::from_be_bytes(source[57..61].try_into().unwrap());
        if start != next || count <= 0 || delta != count - 1 {
            return Err(invalid(format!(
                "upstream batch at offset {start} is sparse or does not begin at cursor {next}"
            )));
        }
        let attributes = u16::from_be_bytes(source[21..23].try_into().unwrap());
        if attributes & 0x30 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("upstream transactional or control batch at offset {start}"),
            ));
        }
        next = start
            .checked_add(i64::from(count))
            .ok_or_else(|| invalid("upstream batch offset overflow"))?;
        if next > high_watermark {
            return Err(invalid("upstream high watermark splits a record batch"));
        }
        batches.push(source);
    }
    if batches.is_empty() && offset < high_watermark {
        return Err(invalid(format!(
            "upstream returned no batch at offset {offset} below high watermark {high_watermark}"
        )));
    }
    Ok(batches)
}

fn metadata(wire: &mut Wire, bootstrap: &[String], name: &TopicName) -> io::Result<Metadata> {
    let request = MetadataRequest::default()
        .with_allow_auto_topic_creation(false)
        .with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(name.clone())),
        ]));
    let mut last_error = None;
    for address in bootstrap {
        match wire.rpc::<MetadataResponse>(address, ApiKey::Metadata, METADATA_VERSION, &request) {
            Ok(response) => return decode_metadata(response, name),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| invalid("no upstream bootstrap broker")))
}

fn decode_metadata(response: MetadataResponse, name: &TopicName) -> io::Result<Metadata> {
    let cluster_id = response
        .cluster_id
        .filter(|id| !id.as_str().is_empty())
        .ok_or_else(|| invalid("upstream Metadata omitted the cluster ID"))?
        .as_str()
        .to_owned();
    let [topic] = response.topics.as_slice() else {
        return Err(invalid(
            "upstream Metadata returned an unexpected topic count",
        ));
    };
    check_error("Metadata topic", topic.error_code)?;
    if topic.name.as_ref() != Some(name) || topic.topic_id.is_nil() {
        return Err(invalid(
            "upstream Metadata omitted the requested topic identity",
        ));
    }
    let mut addresses = HashMap::new();
    for broker in response.brokers {
        let host = broker.host.as_str();
        let port = u16::try_from(broker.port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| invalid("upstream Metadata advertised an invalid broker port"))?;
        if host.is_empty() {
            return Err(invalid(
                "upstream Metadata advertised an empty broker hostname",
            ));
        }
        let address = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        if addresses.insert(broker.node_id.0, address).is_some() {
            return Err(invalid(
                "upstream Metadata advertised a duplicate broker ID",
            ));
        }
    }
    let mut partitions: Vec<_> = topic.partitions.iter().collect();
    partitions.sort_unstable_by_key(|partition| partition.partition_index);
    if partitions.is_empty() {
        return Err(invalid("upstream topic has no partitions"));
    }
    let partitions = partitions
        .into_iter()
        .enumerate()
        .map(|(index, partition)| {
            check_error("Metadata partition", partition.error_code)?;
            if partition.partition_index as usize != index || partition.leader_epoch < 0 {
                return Err(invalid(
                    "upstream Metadata returned an invalid partition or leader epoch",
                ));
            }
            let address = addresses
                .get(&partition.leader_id.0)
                .ok_or_else(|| invalid("upstream Metadata omitted a partition leader endpoint"))?
                .clone();
            Ok(Leader {
                address,
                epoch: partition.leader_epoch,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok(Metadata {
        cluster_id,
        topic_id: topic.topic_id,
        partitions,
    })
}

#[derive(Default)]
struct Wire {
    streams: HashMap<String, TcpStream>,
    correlation: i32,
    credentials: Option<Bytes>,
}

impl Wire {
    fn rpc<T: Decodable>(
        &mut self,
        address: &str,
        api: ApiKey,
        version: i16,
        request: &impl Encodable,
    ) -> io::Result<T> {
        self.correlation = self.correlation.wrapping_add(1);
        let correlation = self.correlation;
        self.exchange(address, api, version, correlation, request)
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("upstream {api:?} at {address}: {error}"),
                )
            })
    }

    fn exchange<T: Decodable>(
        &mut self,
        address: &str,
        api: ApiKey,
        version: i16,
        correlation: i32,
        request: &impl Encodable,
    ) -> io::Result<T> {
        let frame = encode_request(api, version, correlation, request)?;
        if let Some(stream) = self.streams.get_mut(address) {
            let result = exchange(
                stream,
                &frame,
                api,
                version,
                correlation,
                Instant::now() + IO_TIMEOUT,
            );
            if result.is_err() {
                self.streams.remove(address);
            }
            if !result
                .as_ref()
                .is_err_and(|error| stale_connection(error.kind()))
            {
                return result;
            }
        }
        let deadline = Instant::now() + IO_TIMEOUT;
        let mut stream = connect(address, deadline)?;
        if let Some(credentials) = &self.credentials {
            authenticate(&mut stream, credentials, deadline)?;
        }
        let result = exchange(&mut stream, &frame, api, version, correlation, deadline)?;
        self.streams.insert(address.to_owned(), stream);
        Ok(result)
    }
}

// SASL/PLAIN on plaintext TCP is for isolated local demos. The SASL exchange
// must complete on every newly opened bootstrap or partition-leader connection.
fn plain_credentials() -> io::Result<Option<Bytes>> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "set both KBR_MIRROR_SASL_USERNAME and KBR_MIRROR_SASL_PASSWORD to nonempty UTF-8 values",
        )
    };
    match (
        std::env::var_os("KBR_MIRROR_SASL_USERNAME"),
        std::env::var_os("KBR_MIRROR_SASL_PASSWORD"),
    ) {
        (None, None) => Ok(None),
        (Some(user), Some(pass)) if !user.is_empty() && !pass.is_empty() => {
            let user = user.to_str().ok_or_else(invalid)?;
            let pass = pass.to_str().ok_or_else(invalid)?;
            Ok(Some(Bytes::from(format!("\0{user}\0{pass}"))))
        }
        _ => Err(invalid()),
    }
}

fn authenticate(stream: &mut TcpStream, credentials: &Bytes, deadline: Instant) -> io::Result<()> {
    let handshake = ApiKey::SaslHandshake;
    let request =
        SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN"));
    let frame = encode_request(handshake, 1, -1, &request)?;
    let response: SaslHandshakeResponse = exchange(stream, &frame, handshake, 1, -1, deadline)?;
    check_error("SaslHandshake", response.error_code)?;
    let auth = ApiKey::SaslAuthenticate;
    let request = SaslAuthenticateRequest::default().with_auth_bytes(credentials.clone());
    let frame = encode_request(auth, 1, -2, &request)?;
    let response: SaslAuthenticateResponse = exchange(stream, &frame, auth, 1, -2, deadline)?;
    check_error("SaslAuthenticate", response.error_code)
}

fn stale_connection(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::NotConnected
            | io::ErrorKind::TimedOut
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::WriteZero
    )
}

fn encode_request(
    api: ApiKey,
    version: i16,
    correlation: i32,
    request: &impl Encodable,
) -> io::Result<BytesMut> {
    let header = RequestHeader::default()
        .with_request_api_key(api as i16)
        .with_request_api_version(version)
        .with_correlation_id(correlation)
        .with_client_id(Some(StrBytes::from_static_str("kbr-mirror")));
    let mut frame = BytesMut::new();
    frame.extend_from_slice(&[0; 4]);
    header
        .encode(&mut frame, api.request_header_version(version))
        .map_err(invalid)?;
    request.encode(&mut frame, version).map_err(invalid)?;
    let size = i32::try_from(frame.len() - 4).map_err(invalid)?;
    frame[..4].copy_from_slice(&size.to_be_bytes());
    Ok(frame)
}

fn connect(address: &str, deadline: Instant) -> io::Result<TcpStream> {
    let mut last_error = None;
    for endpoint in address.to_socket_addrs()? {
        match TcpStream::connect_timeout(&endpoint, time_left(deadline)?) {
            Ok(stream) => {
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| invalid("no upstream socket address")))
}

fn exchange<T: Decodable>(
    stream: &mut TcpStream,
    request: &[u8],
    api: ApiKey,
    version: i16,
    correlation: i32,
    deadline: Instant,
) -> io::Result<T> {
    stream.set_write_timeout(Some(time_left(deadline)?))?;
    stream.write_all(request)?;
    let mut size = [0; 4];
    read_exact(stream, &mut size, deadline)?;
    let size = i32::from_be_bytes(size) as usize;
    if !(4..=MAX_FRAME).contains(&size) {
        return Err(invalid("invalid upstream Kafka response frame length"));
    }
    let mut frame = vec![0; size];
    read_exact(stream, &mut frame, deadline)?;
    let mut frame = Bytes::from(frame);
    let header = ResponseHeader::decode(&mut frame, api.response_header_version(version))
        .map_err(invalid)?;
    if header.correlation_id != correlation {
        return Err(invalid(
            "upstream Kafka response has the wrong correlation ID",
        ));
    }
    let response = T::decode(&mut frame, version).map_err(invalid)?;
    if frame.has_remaining() {
        return Err(invalid("trailing bytes in upstream Kafka response"));
    }
    Ok(response)
}

fn time_left(deadline: Instant) -> io::Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "upstream Kafka request timed out",
        ));
    }
    Ok(remaining)
}

fn read_exact(stream: &mut TcpStream, mut target: &mut [u8], deadline: Instant) -> io::Result<()> {
    while !target.is_empty() {
        stream.set_read_timeout(Some(time_left(deadline)?))?;
        match stream.read(target) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(count) => target = &mut target[count..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn check_error(operation: &str, code: i16) -> io::Result<()> {
    if let Some(error) = ResponseError::try_from_code(code) {
        return Err(invalid(format!(
            "upstream {operation} failed ({code}): {error}"
        )));
    }
    Ok(())
}

fn invalid(message: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_batch(base: i64, size: usize, attributes: u16) -> Vec<u8> {
        let mut bytes = vec![0; size];
        bytes[..8].copy_from_slice(&base.to_be_bytes());
        bytes[8..12].copy_from_slice(&((size - batch::PREFIX) as i32).to_be_bytes());
        bytes[16] = 2;
        bytes[21..23].copy_from_slice(&attributes.to_be_bytes());
        bytes[57..61].copy_from_slice(&1i32.to_be_bytes());
        bytes
    }

    #[test]
    fn kafka_fetch_cap_keeps_complete_batch_prefix() {
        for trailing in [5, 56] {
            let size = FETCH_BYTES as usize - trailing;
            let mut records = raw_batch(40, size, 0);
            records.extend_from_slice(&raw_batch(41, 61, 0)[..trailing]);
            let batches = split_batches(records.into(), 40, 42).unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].len(), size);
        }
    }

    #[test]
    fn partial_batch_is_retried_even_at_a_smaller_broker_limit() {
        let mut first = raw_batch(0, FETCH_BYTES as usize + 1, 0);
        first.truncate(FETCH_BYTES as usize);
        assert!(split_batches(first.into(), 0, 1).is_err());

        let mut small = raw_batch(0, 61, 0);
        small.extend_from_slice(&raw_batch(1, 61, 0)[..56]);
        let prefix = split_batches(small.into(), 0, 2).unwrap();
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix[0].len(), 61);
    }

    #[test]
    fn gaps_and_transactional_batches_fail() {
        let gap = split_batches(raw_batch(1, 61, 0).into(), 0, 2).unwrap_err();
        assert_eq!(gap.kind(), io::ErrorKind::InvalidData);
        for attributes in [0x10, 0x20] {
            let unexpected = split_batches(raw_batch(0, 61, attributes).into(), 0, 1).unwrap_err();
            assert_eq!(unexpected.kind(), io::ErrorKind::Unsupported);
        }
    }
}
