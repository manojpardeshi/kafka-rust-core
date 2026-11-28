# Git branches for Kafka

**One topic, two different records at offset 42.** `kbr branch create` forks selected Kafka topics at their current ends or at one retained PostgreSQL commit time. One cutoff applies to every partition in those topics. Each partition keeps its own offsets. Point a stock Kafka client at the branch's listener to read the shared history and append an independent suffix under the same topic name.

![Design preview showing production and a replay sharing orders through offset 41, writing different records at 42, and branch deletion.](docs/assets/branch-preview.gif)

In the writable-fork test, production and its branch shared the first 42 batches of `orders`. The fork issued **zero object-store requests**. After we killed and restarted both brokers, stock Kafka clients read `order-root` at offset 42 on production and `order-child` at offset 42 on the branch. [Measurements and reproduction](tests/interop/README.md#writable-branch-interoperability)

Delete a replay with `kbr branch delete incident-4521`. Mirroring an external Kafka cluster is on the [roadmap](ROADMAP.md).

## Fork a topic

With a [diskless broker running](docs/run-broker.md#run-the-diskless-development-slice) on `127.0.0.1:9092` and an existing `orders` topic, run the following from the checkout with the same PostgreSQL and Blob settings. The CLI can use PostgreSQL directly or connect to the authenticated admin endpoint.

```sh
cargo build --release --locked --bins
./target/release/kbr branch create incident-4521 --from prod --topic orders
./target/release/kafka-broker --diskless --branch incident-4521 \
  --listen 127.0.0.1:19092 --advertise 127.0.0.1:19092
```

Use `127.0.0.1:19092` as the replay application's `bootstrap.servers`. The original producer keeps writing to `127.0.0.1:9092`. Each listener advertises its own address. Consumers can use `subscribe()` with a branch-local group ID or assign partitions explicitly.

To replay several topics together, repeat `--topic` and supply one RFC 3339 instant with a timezone. Choose an instant within every selected partition's recorded history and enable `track_commit_timestamp=on` on PostgreSQL. The included Compose setup enables it.

```sh
./target/release/kbr branch create before-deploy --from prod \
  --topic orders --topic payments --topic refunds \
  --at "$DEPLOY_STARTED_AT"
```

The fork includes whole batches whose publication transactions committed by that instant, including a batch committed at the exact cutoff. Producer-supplied event timestamps can be older or newer. When a catalog first enables commit-time history for an existing topic, coverage begins at its observed head.

Two producers wrote to different partitions of the same topic while the branch was created. One cutoff gave `orders-a` ends of **12, 6, 0** and `orders-b` ends of **0, 1**. The branch wrote its first record at each of those offsets and copied **zero payload bytes** at fork time. [Measurements and reproduction](tests/interop/README.md#multi-partition-point-in-time-forks)

PostgreSQL locks the selected source partitions in a stable order, resolves their offsets and publishes the branch and all partition mappings in one transaction. Reads below the cut follow the original blob references. New writes advance the selected partition and reference new payloads.

Planned mirror mode will let teams keep producing to MSK, Confluent, or self-hosted Kafka and fork selected topics from a retained mirror. Today the source is the Rust diskless broker. A replay that sends email or charges a card still needs sandbox credentials for those systems.

## Resume the same consumer group on two branches

Keep your application's `group.id` and point its `bootstrap.servers` at the branch. A current-head fork captures the parent's committed positions for the selected partitions, capped at each fork end. After creation, each listener tracks its own members, assignments and commits. Historical `--at` forks start with empty group offsets, so set `auto.offset.reset` for the desired first read.

The same group committed offsets **4 and 5** on the parent and **6 and 7** on the branch. After both brokers received SIGKILL, fresh Java consumers resumed at those exact offsets with both the classic and KIP-848 consumer protocols. [Restart evidence and reproduction](tests/interop/README.md#branch-isolated-consumer-groups)

## Broker durability

The diskless broker packs Kafka batches into immutable blobs and publishes their byte ranges and offsets through PostgreSQL. We killed the broker at the two points where a producer could reasonably be unsure whether its write succeeded. A stock Kafka Java 4.4.0 producer stayed alive while a fresh broker with an empty working directory recovered the topic.

| When we killed the broker | What a fresh consumer saw before retry | What the original producer got |
| --- | --- | --- |
| After uploading the blob, before committing its offset | Only the seed record at offset 0 | Its retry committed at offset 1 |
| After committing the offset, before acknowledging the producer | The seed at 0 and the new record at 1 | Its retry returned the existing offset 1 |

In both runs the next write got offset 2. The final history contained three records and no duplicate. Both tests used PostgreSQL 17.12 and Azurite 3.35.0. [Reproduce the crash tests](tests/interop/README.md#diskless-crash-recovery)

| Capability | Status |
| --- | --- |
| Multi-partition topics, compressed batches, indexed timestamp lookup and idempotent retries | Java and librdkafka interoperability with PostgreSQL and Azurite |
| Disk-backed three-broker replication and leader failover | Archived at [v0.2.0](https://github.com/manojpardeshi/kafka-rust-core/releases/tag/v0.2.0) |
| Writable fork of selected root topics at their current ends or one retained commit time | Available on `main` with `kbr branch create [--at TIMESTAMP]` |
| Branch-isolated consumer groups and durable offset commits | Tested with Java and librdkafka classic and KIP-848 consumers |
| Historical group checkpoints, mirroring and the one-command demo | Planned for v0.3.0 |
| Schema-aware masked branches | Planned for v0.4.0 |

[Run the broker](docs/run-broker.md) · [Branch design and release gates](ROADMAP.md) · [MIT license](LICENSE)

## License and attribution

Copyright (c) 2026 Manoj Pardeshi. The MIT license requires the copyright and permission notices to accompany copies or substantial portions of the software. Keep the repository's `LICENSE` file with downstream source forks and distributions. Both installed Rust binaries embed the complete notice. Run `kbr --license` or `kafka-broker --license` to display it. [Full license](LICENSE)
