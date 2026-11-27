# Diskless Kafka roadmap

Build a Kafka-compatible broker that can disappear along with its local filesystem and be replaced from a single Rust binary. Object storage holds the record batches. PostgreSQL holds the metadata needed to locate and commit them. The adoption case is a measurable cost per retained and delivered TB, predictable tail latency, and published evidence of what survives a failure.

## Starting point

v0.2.0 is the disk-backed reference implementation. Reuse its Kafka framing and codecs, record validation, stock-client workloads, failure injection workflow and headless M2 Pro test setup. Preserve its release tags and use it for regression comparisons. Freeze feature development on its local segment store and three-voter replication path. Diskless development gets its own storage namespace and test deployment. Existing v0.2.0 data directories require an explicit export/replay migration path before users can move their data. [v0.2.0 release and acceptance evidence](https://github.com/manojpardeshi/kafka-rust-core/releases/tag/v0.2.0)

## How a diskless write becomes visible

1. Validate the Kafka batch and upload it to an immutable object key. Keep payload bytes and their checksum together. The object can carry relative record offsets. The broker fills in the committed base offset and epoch when serving Kafka batches.
2. In one PostgreSQL transaction, serialize updates to the partition head, validate the writer and producer epoch/sequence, allocate the offset range, insert the object reference and checksum, and advance the visible end offset. Store the result needed to recognize a retry. Acknowledge the producer after this transaction commits.
3. Fetches resolve offset ranges through committed metadata. A failed upload consumes no offsets. An upload followed by a crash can leave an unreferenced object. A lost acknowledgment after commit can trigger a producer retry. Test both windows explicitly. Garbage collection must fence uploads still eligible for publication before deleting objects.
4. Make coordinator operations explicit in Rust for partition commits, producer fencing, group membership and offset commits. Start with PostgreSQL. Evaluate OpenRaft as an embedded alternative after the same coordinator contract and failure histories pass against PostgreSQL. Publish the availability and durability requirements for both PostgreSQL and the object store.

All brokers should ultimately accept requests for any partition. Kafka clients still discover leaders and group coordinators through the wire protocol. Advertise a reachable routing broker and allow another broker to assume that identity's *routing responsibility* on refresh. PostgreSQL serializes conflicting commits regardless of which broker received them. Verify a stale route, concurrent writers and a broker change mid-retry before claiming multi-broker support. [Kafka protocol reference](https://kafka.apache.org/44/design/protocol/)

## Releases and acceptance gates

| Release | Deliverable | Release gate |
| --- | --- | --- |
| **v0.3.0 — first diskless broker** | One broker, PostgreSQL, native Azure Blob, Azurite for development, and an in-memory backend for embedded tests. Topic admin, produce/fetch/offset lookup, idempotent producers, classic and KIP-848 consumer groups with durable committed offsets. | From a second Mac, run stock clients over Thunderbolt. Kill every broker during a write, start a fresh process with an empty filesystem, and recover the same topic IDs, acknowledged bytes, offsets, producer deduplication state and consumer positions. Run the provider tests against both Azurite and real Azure Blob. |
| **v0.4.0 — interchangeable brokers and transactions** | Multiple brokers share PostgreSQL and object storage. Add native S3 and GCS adapters, transaction coordination, producer fencing, atomic offset commits and committed reads. | Concurrent writes through different brokers produce one ordered partition history. Kill a broker during a multi-partition transaction. Verify commit and abort visibility and consumer offsets with a JVM Kafka Streams application using `exactly_once_v2`. Run the storage contract against each real provider. |
| **v0.5.0 — queues, compaction and storage tiers** | Kafka share groups with per-record acknowledgment and redelivery. Compact immutable objects with atomic manifest replacement. Add per-topic storage selection, including Azure Premium block blobs and S3 Express One Zone. | Recover unacknowledged deliveries after broker loss. Compact under concurrent writes and reads, preserving offsets, tombstone semantics and transaction visibility. Publish cost and p99 latency for each tested tier. |

### First implementation slice

Run PostgreSQL and Azurite as services independent of the broker. Extract the produce/fetch storage boundary, implement immutable upload plus transactional publication for one partition, and keep the Java client fixture from v0.2.0. Inject a stop immediately after upload and another immediately after metadata commit, before the response. Replace the broker container, discard its writable layer, and compare the resulting history to the producer acknowledgments. Add retry deduplication before asserting exactly one copy for a retried batch. This slice is the first development checkpoint inside v0.3.0.

### Compatibility and operations

- Keep `kafka-protocol` for the wire format. Publish a per-release matrix covering Java 4.x, librdkafka/kcat, franz-go, Confluent's Rust client, and `kafka-topics.sh`. Record the client versions, API versions and behaviors actually exercised.
- Include Kafka's gzip, Snappy, LZ4 and Zstandard batches, TLS, SASL/SCRAM, OAuth bearer authentication, ACLs, Prometheus and OpenTelemetry in the adoption track. Gate production guidance on authentication, authorization, recovery and observability tests. Instrument object requests, upload and coordinator-commit latency, retries and orphan cleanup from the first slice.
- Ship one broker executable and a one-command container demo with its backing services. Target a static Linux build and retain a native Apple Silicon build. Develop an embedded in-memory mode for integration tests. After multi-broker recovery works, test scale-to-zero using an external listener that can wake a broker on connection.
- Defer an MCP interface until share-group acknowledgment and redelivery work with stock Kafka clients. Client SDKs, ZooKeeper, and implementations of Connect or Streams are outside the product scope. Use JVM tools and applications for interoperability.

## Evidence and launch

- Start seeded deterministic simulation with the first slice. Control clock, network, coordinator and object-store outcomes, including successful writes whose responses are lost. Persist the seed and failing operation history in CI.
- Publish a Jepsen-style history checker and fault suite. Start with acknowledged-write durability and per-partition ordering. Extend it to aborted reads, torn transactions, fencing, and atomic visibility of consumed offsets and produced records. Label which checks ran against a simulator, emulator or real service.
- Run OpenMessaging Benchmark with a versioned workload. Report p50/p99 end-to-end latency, cost per TB retained per month and per TB delivered, request counts, PostgreSQL, compute, egress and utilization. Compare against a three-broker Kafka setup at matched retention, throughput and stated durability assumptions. Publish measured cloud results separately from local projections.
- Launch the first diskless release with a recorded kill-and-recover demo, compatibility table and reproducible cost worksheet. Public announcements and conference proposals follow demonstrated release gates.
- Target Apache-2.0 for the first diskless release. Before tagging it, record the licensing decision, check contributor permissions and dependency notices, and align the repository license, Cargo metadata and release packaging. The historical MIT release artifacts remain available under their published terms.
