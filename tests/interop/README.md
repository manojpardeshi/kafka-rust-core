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
