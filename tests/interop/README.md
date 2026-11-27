# Kafka wire interoperability

The harness uses the stock `org.apache.kafka:kafka-clients:4.4.0` Java client and requires JDK 21 and Maven. It creates a fresh topic through `Admin.createTopics` with two partitions and a replication factor of one. The producer uses `acks=all`, `compression.type=none`, and `enable.idempotence=false`. The consumer explicitly assigns both partitions and seeks to known offsets without a consumer group or offset commits.

## Test a running broker

For a rollover check, configure the broker's segment size to 1 MiB or smaller. Choose a new topic and a fresh checkpoint path. The checkpoint is local to the client.

```sh
scratch=$(mktemp -d)
export KAFKA_INTEROP_BUILD_DIR="$scratch/target"
tests/interop/run.sh write 127.0.0.1:9092 interop-test "$scratch/checkpoint.properties"
```

Confirm both partitions have multiple `.log` segments. Kill the broker process with `SIGKILL`, then restart it on the same address with the same data directory and wait for it to become ready. Run the verification once against the recovered topic.

```sh
tests/interop/run.sh verify 127.0.0.1:9092 interop-test "$scratch/checkpoint.properties"
```

The write phase checks acknowledgments for 48 records on partition 0 and 49 on partition 1. Each value is 48 KiB. After restart, the verify phase checks earliest and latest offsets through `ListOffsets`, reads every record in partition order, and compares its offset, UTF-8 key, binary value, and ordered headers. The headers include duplicate keys and a null value. The phase then appends at offsets 48 and 49, confirms the new latest offsets are 49 and 50, and fetches both new records. The verify phase changes the topic. Use a fresh topic to repeat the complete test.

## Run against the local Rust broker

```sh
tests/interop/local.sh
```

The script builds the broker, starts it on a randomly chosen loopback port, and checks both partitions for segment rollover before and after a `SIGKILL` and restart. Set `KAFKA_LOCAL_PORT` to use a specific free port. The script cleans up its broker process, data directory, and build outputs on exit.

## Run against Apache Kafka 4.4.0

```sh
tests/interop/reference.sh
```

The script starts the official `apache/kafka:4.4.0` Docker image as a combined KRaft broker and controller. It uses a 1 MiB broker segment size and publishes to loopback on port 19092. Set `KAFKA_REFERENCE_PORT` to use a different free port. The script checks segment counts, sends `SIGKILL` to the container, verifies exit code 137, and restarts the same container with its existing data directory. It removes the test container and local scratch files on exit.

### Reference result, 2026-11-27

The full script passed on `linux/arm64` with Temurin JDK 21.0.6 and Maven 3.9.9. The Docker image digest was `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`.

| Check | Partition 0 | Partition 1 |
| --- | ---: | ---: |
| Segments before `SIGKILL` | 3 | 3 |
| Segments after restart | 3 | 3 |
| Earliest offset after restart | 0 | 0 |
| Recovered record offsets | 0–47 | 0–48 |
| First append offset after restart | 48 | 49 |
| Latest offset after append | 49 | 50 |

### Native M2 Pro result, 2026-11-27

Commit `69d1d2d999fcdec707360c164a12deaf316f31ae` built as an arm64 Mach-O release executable on the M2 Pro with Rust 1.99.1. All ten Rust tests passed there. A stock Kafka 4.4.0 Java client on a second Mac ran the write phase, the remote broker received SIGKILL, and a fresh client ran the verify phase after restart. The M2 Pro produced the same segment counts, record ranges and next offsets as the reference table above. Client traffic used an SSH local forward over Thunderbolt Bridge. An initial direct TCP Kafka request timed out.

To reproduce the forwarded setup, start the remote broker with `--listen 127.0.0.1:9092 --advertise 127.0.0.1:19093` and the same data directory and 1 MiB segment size for both phases. On the client host, keep `ssh -NT -L 127.0.0.1:19093:127.0.0.1:9092 "$SSH_HOST"` running and use `127.0.0.1:19093` as the Kafka bootstrap endpoint.

## Three-broker failover

```sh
tests/interop/cluster.sh
```

This starts three Rust brokers with separate loopback Kafka and peer listeners, config files, and data directories. It uses one partition with replication factor three and sets the cluster's `min_insync_replicas` to two. The script selects six adjacent ports. Set `KAFKA_CLUSTER_BASE_PORT` to reserve a specific range, `KAFKA_CLUSTER_BROKER` to use a prebuilt binary, or `KAFKA_CLUSTER_KEEP_WORK=1` to retain the data, Java checkpoint, and broker logs. The script stops its processes on exit.

The test waits for Metadata to report all three replicas in the ISR. A stock Kafka 4.4.0 producer sends twelve records with `acks=all`. After the current partition leader receives SIGKILL, the harness requires the two survivors to agree on the new leader and two-member ISR. A fresh stock consumer reads the original keys, values, headers, and record leader epochs at offsets 0–11. The producer appends at offset 12 under the new epoch with the two brokers still running.

The harness kills the surviving follower and probes the remaining broker's Kafka port with a Produce request generated by Kafka 4.4.0 protocol classes. It requires a correlated rejection or a read timeout after sending the request. It also checks the stock producer receives no acknowledgment. After the two stopped brokers restart, all three must report the full ISR. The consumer checks the committed offsets and records, including the absence of the minority probe. A new append must land at offset 13, bringing the end offset to 14. The script then kills and restarts all three brokers and audits the same records and epochs without writing.

### Run against externally managed brokers

Start three brokers with distinct Kafka listener addresses, peer addresses and data directories. Give them the same `cluster_id`, membership, and `min_insync_replicas`, and set `node_id` individually. Each membership entry contains the node's numeric `id`, `peer` address, and `advertise` address. For example, this is node 1's configuration.

```json
{
  "cluster_id": "failover-test",
  "node_id": 1,
  "min_insync_replicas": 2,
  "nodes": [
    {"id": 1, "peer": "127.0.0.1:29091", "advertise": "127.0.0.1:19091"},
    {"id": 2, "peer": "127.0.0.1:29092", "advertise": "127.0.0.1:19092"},
    {"id": 3, "peer": "127.0.0.1:29093", "advertise": "127.0.0.1:19093"}
  ]
}
```

Pass the config, local Kafka listener, and node-specific data path via `kafka-broker --cluster-config FILE --listen HOST:PORT --data-dir DIR`. If using SSH port forwards, keep the Kafka and peer sockets private. Use the client-visible local forwarding address for each `advertise` field, and set up one forward per Kafka port. Peer addresses must work from the brokers' host.

Run the client phases in order with a fresh topic name and checkpoint path. The checkpoint lives on the client and records the elected IDs, epochs, and advertised endpoints.

```sh
scratch=$(mktemp -d)
export KAFKA_INTEROP_BUILD_DIR="$scratch/target"
bootstrap=127.0.0.1:19091,127.0.0.1:19092,127.0.0.1:19093
topic="failover-${scratch##*.}"
checkpoint="$scratch/checkpoint.properties"

tests/interop/run.sh cluster-seed "$bootstrap" "$topic" "$checkpoint"
# SIGKILL the broker reported as INITIAL_LEADER before proceeding.
tests/interop/run.sh cluster-failover "$bootstrap" "$topic" "$checkpoint"
# SIGKILL the broker reported as remaining_follower under FAILOVER_LEADER.
leader=$(awk -F= '$1 == "failover.leader" { print $2 }' "$checkpoint")
survivor=$(awk -F= -v key="broker.$leader" '$1 == key { gsub(/\\:/, ":", $2); print $2 }' "$checkpoint")
tests/interop/run.sh cluster-minority "$survivor" "$topic" "$checkpoint"
# Restart both stopped brokers with their original addresses, configs, and data paths.
tests/interop/run.sh cluster-rejoin "$bootstrap" "$topic" "$checkpoint"
# Stop all three brokers, then start all three with their original addresses, configs, and data paths.
tests/interop/run.sh cluster-audit "$bootstrap" "$topic" "$checkpoint"
```
