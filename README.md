# Git branches for Kafka

**One topic, two different records at offset 42.** `kbr branch create` forks a one-partition topic at its current end or at a retained PostgreSQL commit time. Point a stock Kafka client at the branch's listener to read the shared history and append an independent suffix under the same topic name.

![Design preview showing production and a replay sharing orders through offset 41, writing different records at 42, and a planned branch deletion.](docs/assets/branch-preview.gif)

On a headless M2 Pro, production and its branch shared the first 42 batches of `orders`. The fork issued **zero object-store requests**. After we killed and restarted both brokers, stock Kafka clients read `order-root` at offset 42 on production and `order-child` at offset 42 on the branch. [Measurements and reproduction](tests/interop/README.md#writable-branch-interoperability)

The animation also previews branch deletion. Deletion and mirroring are on the [roadmap](ROADMAP.md).

## Fork a topic

With a [diskless broker running](docs/run-broker.md#run-the-diskless-development-slice) on `127.0.0.1:9092` and an existing `orders` topic, run the following from the checkout with the same PostgreSQL and Blob settings. The CLI needs only the PostgreSQL connection.

```sh
cargo build --release --locked --bins
./target/release/kbr branch create incident-4521 --from prod --topic orders
./target/release/kafka-broker --diskless --branch incident-4521 \
  --listen 127.0.0.1:19092 --advertise 127.0.0.1:19092
```

Use `127.0.0.1:19092` as the replay application's `bootstrap.servers`. The original producer keeps writing to `127.0.0.1:9092`. Each listener advertises its own address. Consumers currently use explicit partition assignment.

To replay an earlier state, supply an RFC 3339 instant with a timezone. Choose an instant within the source topic's recorded history and enable `track_commit_timestamp=on` on PostgreSQL. The included Compose setup enables it.

```sh
./target/release/kbr branch create before-deploy --from prod --topic orders \
  --at "$DEPLOY_STARTED_AT"
```

The fork includes whole batches whose publication transactions committed by that instant, including a batch committed at the exact cutoff. Producer-supplied event timestamps can be older or newer. On catalog upgrade, historical coverage for an existing topic begins at its observed head.

In the M2 Pro active-writer test, the root finished with 15 records. The replay inherited offsets 0–7 and wrote its own record at 8. All 15 Blob requests belonged to the root producer, so the historical fork copied zero payload bytes. [Commit times and reproduction](tests/interop/README.md#headless-m2-pro-point-in-time-result)

PostgreSQL records the source topic ID and the exclusive fork offset in one transaction with the same partition lock used by writers. Reads below the cut follow the original blob references. New writes advance the head of the selected branch and publish new objects.

Planned mirror mode will let teams keep producing to MSK, Confluent, or self-hosted Kafka and fork selected topics from a retained mirror. Today the source is the Rust diskless broker. Consumer-group offsets are a later milestone. A replay that sends email or charges a card still needs sandbox credentials for those systems.

## Broker durability

The first diskless slice uploads each batch to Azure Blob storage and publishes its offset through PostgreSQL. We killed the broker at the two points where a producer could reasonably be unsure whether its write succeeded. A stock Kafka Java 4.4.0 producer stayed alive while a fresh broker with an empty working directory recovered the topic.

| When we killed the broker | What a fresh consumer saw before retry | What the original producer got |
| --- | --- | --- |
| After uploading the blob, before committing its offset | Only the seed record at offset 0 | Its retry committed at offset 1 |
| After committing the offset, before acknowledging the producer | The seed at 0 and the new record at 1 | Its retry returned the existing offset 1 |

In both runs the next write got offset 2. The final history contained three records and no duplicate. This was tested with PostgreSQL 17.12 and Azurite 3.35.0 on a headless M2 Pro. [Reproduce the crash tests](tests/interop/README.md#diskless-crash-recovery)

| Capability | Status |
| --- | --- |
| One-partition diskless topics, produce, fetch, offset lookup and idempotent retries | Tested on `main` with PostgreSQL and Azurite |
| Disk-backed three-broker replication and leader failover | Shipped in [v0.2.0](https://github.com/manojpardeshi/kafka-rust-core/releases/tag/v0.2.0) |
| Writable fork of one root topic at its current end or a retained commit time | Available on `main` with `kbr branch create [--at TIMESTAMP]` |
| Group-offset isolation, mirroring and the one-command demo | Planned for v0.3.0 |
| Schema-aware masked branches | Planned for v0.4.0 |

[Run the broker](docs/run-broker.md) · [Branch design and release gates](ROADMAP.md) · [MIT license](LICENSE)

## License and attribution

Copyright (c) 2026 Manoj Pardeshi. The MIT license requires the copyright and permission notices to accompany copies or substantial portions of the software. Keep the repository's `LICENSE` file with downstream source forks and distributions. Both installed Rust binaries embed the complete notice. Run `kbr --license` or `kafka-broker --license` to display it. [Full license](LICENSE)
