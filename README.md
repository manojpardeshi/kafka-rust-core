# Git branches for Kafka

At 09:00, a bad deploy starts writing incorrect orders. You want to run the fixed consumer against the stream it would have seen at 08:59. **kafka-rust-core is building writable, point-in-time branches for that replay.** Fork one topic or a whole mirrored cluster, give the consumer a branch bootstrap address, and throw the branch away when the test is over.

**Project status:** The diskless Rust broker runs today. Branches, mirror mode and the `kbr` CLI are the next milestone. The animation illustrates the proposed behavior.

![Design preview. Production and an incident branch share orders through offset 41. Production writes C at offset 42 while the branch writes a correction at its own offset 42. Deleting the branch preserves production's history.](docs/assets/branch-preview.gif)

## The workflow we're building

```sh
# Proposed CLI. Fork the orders topic at a retained point in the mirror's history.
kbr branch create incident-4521 --from prod --topic orders --at 2026-11-27T09:00:00Z

# Point a stock Kafka client at the bootstrap address returned by create.
kafka-console-consumer.sh --bootstrap-server localhost:19092 \
  --topic orders --from-beginning

# Run the fixed consumer, write test events, then discard the replay.
kbr branch delete incident-4521
```

The design shares immutable record batches already in object storage. Creating a branch records where each partition forked. Production and the branch can then append different records at the same next offset. **Zero payload bytes copied at fork** is the acceptance target. Mirroring the source, retaining shared history, and writing new branch records all have a cost.

Mirror mode is the intended way to try this with an existing MSK, Confluent, or self-hosted Kafka cluster. Keep producing to your cluster. Import the selected topics once, follow new records, and fork the retained mirror for a pull request, an incident replay, or a backfill rehearsal. A branch isolates stream writes and consumer offsets. A consumer that sends email or charges a card still needs sandbox credentials for those systems.

## What you can run today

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
| Writable branches, group-offset isolation, mirroring and the one-command demo | Planned for v0.3.0 |
| Schema-aware masked branches | Planned for v0.4.0 |

[Run the broker](docs/run-broker.md) · [Branch design and release gates](ROADMAP.md) · [MIT license](LICENSE)
