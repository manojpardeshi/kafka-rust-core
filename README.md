# kbr: Git branches for Kafka topics

**Fork a Kafka topic like a Git branch, instantly, without copying data.** `kbr` is a Kafka-compatible broker written in Rust. It keeps record batches in Azure Blob Storage and their offsets in PostgreSQL, so a branch is only a few rows of metadata. Point any Kafka client at the branch: it reads the shared history, then writes its own records without touching production.

> **Status: pre-release.** Single broker, plaintext connections, tested against the Azurite Blob emulator. Don't put production data in it yet. See [what works today](#what-works-today).

![Design preview: production and a branch share offsets 0–41 of orders, then each writes a different record at offset 42.](docs/assets/branch-preview.gif)

*Design preview. A recording of a real terminal session will replace it.*

## Why branch a topic?

- **Replay an incident** against exactly the events production saw.
- **Test a new consumer** on real traffic before you ship it.
- **Give each pull request its own copy** of the event stream.
- **Go back to just before a bad deploy** with `--at` and replay from there.

Creating a branch writes partition metadata and reuses the existing record batches. The fork transfers zero payload bytes.

## How it works

```text
prod    orders-0:  0  1  2  …  41 | 42  43  44  …   production keeps writing
                     (shared)     |
branch  orders-0:  0  1  2  …  41 | 42' 43' …       the branch writes its own
```

- Producer batches are packed into immutable objects in Azure Blob Storage.
- PostgreSQL records which byte range of which object holds each batch, plus every partition's offsets.
- A branch stores, for each partition, a pointer to its parent and a fork offset, all created in one transaction.
- Reads below the fork offset use the parent's objects. Writes at or above it create new objects. Nothing is copied.

## Quickstart

You need Rust 1.97 or later, Docker, the Azure CLI (only to create the emulator's container) and the command-line tools from an [Apache Kafka 4.x download](https://kafka.apache.org/downloads).

**1. Start PostgreSQL and Azurite, the Azure Blob emulator.**

```sh
git clone https://github.com/manojpardeshi/kafka-rust-core.git
cd kafka-rust-core
docker compose -f tests/interop/diskless.compose.yml up --wait -d

# The account key is Azurite's public development key.
az storage container create --name kafka-slice \
  --blob-endpoint http://127.0.0.1:21000/devstoreaccount1 \
  --account-name devstoreaccount1 \
  --account-key 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
```

**2. Build and start the broker.** Run these exports in every terminal you use below.

```sh
export KAFKA_POSTGRES_URL='postgresql://kafka:kafka-test@127.0.0.1:25432/kafka_slice?sslmode=disable'
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT=http://127.0.0.1:21000/devstoreaccount1
export KAFKA_AZURE_CONTAINER=kafka-slice

cargo build --release --locked --bins
./target/release/kafka-broker --diskless --listen 127.0.0.1:9092
```

**3. Create a topic and write 42 records.**

```sh
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create \
  --topic orders --partitions 1 --replication-factor 1
seq 1 42 | sed 's/^/order-/' | \
  kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic orders
```

**4. Branch it and serve the branch on its own port.**

```sh
./target/release/kbr branch create incident-4521 --from prod --topic orders
./target/release/kafka-broker --diskless --branch incident-4521 --listen 127.0.0.1:19092
```

**5. Write different records to each side and read both.**

```sh
echo order-from-prod   | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092  --topic orders
echo order-from-branch | kafka-console-producer.sh --bootstrap-server 127.0.0.1:19092 --topic orders

kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092  --topic orders --from-beginning --max-messages 43
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:19092 --topic orders --from-beginning --max-messages 43
```

Both consumers print `order-1` through `order-42`. The 43rd record differs.

**6. Clean up.** Stop the branch broker, then:

```sh
./target/release/kbr branch delete incident-4521
./target/release/kbr gc --min-age-seconds 0
```

## Fork at a point in time

Fork several topics at one past instant. Every partition is cut at the same moment.

```sh
./target/release/kbr branch create before-deploy --from prod \
  --topic orders --topic payments --at 2026-11-27T18:00:00Z
```

- The cut uses the time PostgreSQL committed each batch, not producer timestamps. A batch committed exactly at the cutoff is included.
- It needs `track_commit_timestamp=on` in PostgreSQL. The Compose file above enables it.
- History starts when a topic is created, or when commit-time tracking is first enabled for an existing topic.

## Consumer groups on a branch

Keep your application's `group.id` and point `bootstrap.servers` at the branch.

- A branch taken at the current end copies the parent's committed offsets, capped at each fork offset. After that, the branch tracks its own members and commits.
- A branch taken with `--at` starts with no committed offsets, so `auto.offset.reset` decides the first read.

## Serve several branches from one broker

Branches must exist before the broker starts.

```sh
./target/release/kafka-broker --diskless --listen 127.0.0.1:9092 \
  --branch-listener incident-4521,127.0.0.1:19092,127.0.0.1:19092 \
  --branch-listener before-deploy,127.0.0.1:19093,127.0.0.1:19093
```

Each listener reports its own address and cluster ID, so clients never mix branches.

## Commands

| Command | What it does |
| --- | --- |
| `kbr branch create NAME --from prod --topic T [--topic T ...] [--at TIME]` | Fork topics at their current end or at a past instant |
| `kbr branch delete NAME` | Remove a branch and its group offsets. Its listener stops serving. |
| `kbr retention BRANCH --topic T --partition N --before OFFSET` | Move a partition's earliest readable offset forward |
| `kbr gc [--min-age-seconds N]` | Delete objects that no branch can still read. The default minimum age is one hour. |
| `kbr maintain BRANCH --topic T [--retention-ms N] [--retention-bytes N]` | Enforce a time or size limit per partition and periodically collect unreachable objects. Requires direct catalog and Blob access. |
| `kbr admin serve 127.0.0.1:PORT` | Serve branch creation, deletion, offset retention and garbage collection for operators without database credentials. Set `KBR_ADMIN_TOKEN` on both ends and `KBR_ADMIN_ADDR` on the client. |

## What works today

| Area | Works today | Not yet |
| --- | --- | --- |
| Clients | Kafka Java client 4.4 and librdkafka 2.16 (used by Python, Go, .NET and Node clients): create topics, idempotent produce, fetch, offset and timestamp lookup | Transactions and exactly-once |
| Compression | gzip, Snappy, LZ4 and Zstandard, stored as sent | |
| Consumer groups | Classic and KIP-848 (`group.protocol=consumer`) with Java and librdkafka for explicit topic subscriptions. | Regular-expression subscriptions with KIP-848 |
| Branches | Current end or past instant, many topics at once, isolated consumer groups, deletion | `branch list`, `branch reset`, branches of branches |
| Storage | Azure Blob Storage, tested on Azurite, with PostgreSQL | Qualification on real Azure, S3 and GCS |
| Operations | Retention by offset, scheduled time- and size-based retention with automatic garbage collection, token-protected admin endpoint on localhost | TLS, SASL, ACLs, multiple brokers |
| Sources | Topics written to this broker | Mirroring an existing Kafka cluster (MSK, Confluent or self-hosted) |

Branches share the stored records. A replay that sends email or charges cards still needs sandbox credentials for those systems.

## Learn more

- [Run and configure the broker](docs/run-broker.md)
- [Test evidence and how to reproduce it](tests/interop/README.md)
- [Roadmap](ROADMAP.md)

Without `--diskless`, the broker runs a local-disk mode kept as a test reference. The three-node Raft cluster from v0.2.0 is archived under its [tag](https://github.com/manojpardeshi/kafka-rust-core/tree/v0.2.0).

## License

MIT. Copyright (c) 2026 Manoj Pardeshi. Keep the copyright and permission notices with downstream copies and distributions. Both installed binaries display the full [license](LICENSE) with `--license`.

Apache Kafka® is a registered trademark of The Apache Software Foundation. This project is not affiliated with or endorsed by the Apache Software Foundation.
