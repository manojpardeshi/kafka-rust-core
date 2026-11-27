# kafka-rust-core

An independent Kafka-compatible broker written in Rust. The first milestone is a single durable broker for explicitly assigned partitions. It stores records locally and speaks the Kafka wire protocol to stock clients.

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

## Client configuration

Use Kafka Java client 4.4.0. Create topics explicitly with replication factor one. Set `enable.idempotence=false`, `compression.type=none`, and `acks=all` on producers. On consumers, use `assign` and `seek` with `enable.auto.commit=false`. The current interface supports API negotiation, topic metadata and creation, producing, fetching, and offset lookup.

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

Use a fresh topic and checkpoint for each run. Record `git rev-parse HEAD` on both machines to identify the exact build and harness.

## Roadmap

| Milestone | Acceptance target |
| --- | --- |
| Replication and controller | Three brokers preserve an acknowledged record across leader failover and enforce the minimum in-sync replica count after another replica fails. |
| Consumer groups | Classic and modern consumers rebalance, commit offsets, and resume after a group restart. |
| Idempotence and transactions | Retries are deduplicated, stale producers are fenced, and committed reads skip aborted data. |
| Operations | Retention, compaction, compression, authentication, authorization, quotas, and administrative operations pass a published compatibility matrix. |

The project targets client interoperability with a Rust-managed cluster. It uses its own metadata and data-directory layout. Original project code is available under the [MIT license](LICENSE).
