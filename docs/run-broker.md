# Run and verify the broker

Run these commands from the repository root. The diskless example uses the development build on `main`. The local-disk and three-broker modes shipped in v0.2.0.

## Run the diskless development slice

Start PostgreSQL and an Azure Blob-compatible test endpoint. Provision a database and a Blob container first. For local PostgreSQL and Azurite, see the [repeatable setup and crash tests](../tests/interop/README.md#diskless-crash-recovery).

```sh
export KAFKA_POSTGRES_URL='postgresql://kafka:kafka-test@127.0.0.1:25432/kafka_slice?sslmode=disable'
export KAFKA_AZURE_USE_EMULATOR=true
export KAFKA_AZURE_ENDPOINT='http://127.0.0.1:21000/devstoreaccount1'
export KAFKA_AZURE_CONTAINER=kafka-slice
cargo run --locked --bin kafka-broker -- --diskless --listen 127.0.0.1:9092
```

Create diskless topics with 1–4,096 partitions and replication factor one. The partition count is fixed at creation. The tested Java 4.4.0 producer uses `enable.idempotence=true`, `compression.type=none` and `acks=all`. Consumers can subscribe by topic or use explicit partition assignment. Writes publish a checksummed object reference and the next offset in one PostgreSQL transaction after the object upload. A retry within the last five batches on the same partition for the same producer ID, epoch and sequence range can return its original offset. Restarting the producer application starts a new producer session.

Before upgrading an existing diskless catalog, stop older brokers and CLI processes that use it. The first upgraded process migrates the catalog in a PostgreSQL transaction. Each existing root and branch log becomes partition 0, retaining its offsets, retry history and blob references. Branch and topic IDs survive the upgrade.

The broker writes no local partition files in this mode. Preserve the PostgreSQL database and Blob container together. Uploads that never become visible, including redundant uploads on retries, can occupy storage until a future garbage collector reclaims them. Use a private PostgreSQL connection for this slice. Transactions and production Azure qualification are later release gates.

### Consumer groups in diskless mode

Set `bootstrap.servers` to the desired branch listener, keep the same `group.id`, and call `subscribe()`. The stock Java 4.4.0 acceptance test uses `enable.auto.commit=false` and `commitSync()`. The committed offset identifies the next record to read. Offset metadata and the optional leader epoch are persisted with it.

The tested configurations are `group.protocol=classic` with the Java range assignor and `group.protocol=consumer` with `group.remote.assignor=range`. The latter supports dynamic members subscribing by topic name. It uses one-second heartbeats and an eight-second session lease. PostgreSQL serializes changes to membership and positions for each branch and group. Once a member expires, the coordinator can reassign its partitions.

A current-head fork copies committed positions for its selected partitions, including commit metadata. It caps each position at the corresponding partition's fork end. Active members join the child separately. With a historical `--at` fork, each group starts with empty positions and the Kafka consumer's `auto.offset.reset` governs its first read. [Run the restart test](../tests/interop/README.md#branch-isolated-consumer-groups)

## Run the broker

Install Rust with rustup, clone this repository, and run:

```sh
cargo build --release --locked
./target/release/kafka-broker --data-dir ./data
```

The broker listens on `127.0.0.1:9092`. For a client on another machine, set both addresses to the host and port that the client can reach:

```sh
./target/release/kafka-broker --listen "$BROKER_ENDPOINT" \
  --advertise "$BROKER_ENDPOINT" --data-dir ./data --segment-bytes 1048576
```

The listener uses plaintext. Each running broker needs an exclusive data directory. Reuse that directory on restart to recover cluster and topic IDs, record offsets, and data.

## Run three brokers

Each cluster member needs its own data directory, Kafka listener and internal Raft listener. The example below generates the three configurations for a single machine. Run it once from the repository root.

```sh
python3 - <<'PYTHON'
from pathlib import Path
import json, uuid
root = Path("data/cluster")
root.mkdir(parents=True, exist_ok=False)
nodes = [dict(id=i, peer=f"127.0.0.1:{9400+i}", advertise=f"127.0.0.1:{9300+i}") for i in (1, 2, 3)]
cluster = str(uuid.uuid4())
for i in (1, 2, 3):
    config = dict(cluster_id=cluster, node_id=i, min_insync_replicas=2, nodes=nodes)
    (root / f"node-{i}.json").write_text(json.dumps(config, indent=2))
PYTHON
for i in 1 2 3; do
  ./target/release/kafka-broker --cluster-config "data/cluster/node-$i.json" \
    --listen "127.0.0.1:$((9300+i))" --data-dir "data/cluster/member-$i" &
done
```

Bootstrap clients with `127.0.0.1:9301,127.0.0.1:9302,127.0.0.1:9303`. On a headless remote host, use SSH local forwards for all three advertised Kafka endpoints. Run the same commands with the same configurations and member directories to restart. Keep the plaintext peer listeners private.

### Replication and durability

The three static voters use one Rust Raft group for topic metadata and record batches. Its elected leader is the controller and leads every partition. All topics have three replicas. All members apply committed entries in order to local Kafka partition segments. Metadata reports the leader, its epoch and the current in-sync replica IDs. Leader reads require confirmation from a current quorum, and the fetch high watermark is the end of the partition's committed records.

With `min_insync_replicas=2`, two durable voters can acknowledge an `acks=all` write. A single survivor loses write availability. Configuring three requires all three in-sync voters for that acknowledgment. All writes, including `acks=1`, use majority replication. A client that loses an acknowledgment should treat the outcome as uncertain.

Use stable member identities and disks. This release keeps the full Raft history in memory and on disk, and rebuilds the derived partition segments from committed history at startup. It targets small clusters and bounded datasets. The diskless roadmap moves coordination to PostgreSQL and payloads to object storage.

## Client configuration

Use Kafka Java client 4.4.0. Create topics explicitly with replication factor one in standalone mode and three in cluster mode. Set `enable.idempotence=false`, `compression.type=none`, and `acks=all` on producers. On consumers, use `assign` and `seek` with `enable.auto.commit=false`. The current interface supports API negotiation, topic metadata and creation, producing, fetching, and offset lookup.

Each partition stores Kafka magic-2 batches in offset-named segment files. Appends are serialized per partition. A successful acknowledged write has been synced to local disk. On startup, the broker verifies checksums, rebuilds the in-memory batch index, and discards an incomplete tail of the active segment. Corruption in a sealed segment fails recovery.

## Verify a build

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

For the two-host durability test, set `BROKER_ENDPOINT` to a reachable address, pick a fresh topic, and use an absolute local checkpoint path. Start the broker with a 1048576-byte segment limit. On the client host with Maven and JDK 21, run:

```sh
tests/interop/run.sh write "$BROKER_ENDPOINT" "$TOPIC" "$CHECKPOINT"
```

Send SIGKILL to the test broker, restart the same binary against its original data directory, then run:

```sh
tests/interop/run.sh verify "$BROKER_ENDPOINT" "$TOPIC" "$CHECKPOINT"
```

Run `tests/interop/cluster.sh` for the three-process leader failover, quorum loss, and replica rejoin test. See the [interoperability guide](../tests/interop/README.md) for separate phases against a remote cluster.

Use a fresh topic and checkpoint for each run. Record `git rev-parse HEAD` on both machines to identify the exact build and harness.
