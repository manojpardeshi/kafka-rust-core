# kbr FAQ

## What does a writable branch give me?

A branch gives your application a Kafka endpoint with the same topic names and a fixed prefix of the root log. In the repository's restart test, both endpoints served the same records at offsets 0–41. Then the root and branch each accepted a different record at offset 42. Both records survived a restart, and each was visible only through its own endpoint. Creating the branch issued zero Blob requests. [Branch acceptance test](../tests/interop/README.md#m2-pro-branch-acceptance)

## Why does kbr use PostgreSQL?

Creating a branch while producers are writing requires a precise answer to “which batches belong to this branch?” After each Blob upload, one PostgreSQL transaction publishes the batch locations and advances the affected partition offsets. A fork records all its partition boundaries together. A historical fork uses PostgreSQL commit times, so a late-arriving event with an old producer timestamp still lands on the correct side of the cut. PostgreSQL and the Blob container both hold durable state and need to be preserved together. [Point-in-time tests](../tests/interop/README.md#point-in-time-forks) · [Storage runbook](run-broker.md#run-the-diskless-development-slice)

## Can I use S3 or an existing Kafka cluster?

The current broker branches topics written to kbr. Its Blob adapter targets Azure, and the published tests use Azurite, the Azure emulator. Real Azure qualification, S3/MinIO, GCS and ingestion from an existing Kafka cluster are roadmap items. [Run the diskless broker](run-broker.md#run-the-diskless-development-slice) · [Roadmap](../ROADMAP.md)

## How is this different from MirrorMaker 2?

MirrorMaker 2 continuously copies selected topics between Kafka clusters and can emit consumer offset checkpoints. A kbr fork takes a cut of data already in kbr's store. The child reads the existing objects below that cut, can append immediately and keeps its own consumer positions. A later root append stays on the root. Replicating source data into a separate system and creating more branches once the data is there are two distinct costs. [Apache Kafka mirroring guide](https://kafka.apache.org/41/operations/geo-replication-cross-cluster-data-mirroring/) · [Branch and group behavior](../tests/interop/README.md#branch-isolated-consumer-groups)

## How does kbr compare with other object-storage Kafka systems?

kbr's focus is a writable fork at a chosen offset boundary for each selected partition. Several other projects also separate broker compute from durable storage, with different deployment models and use cases.

| Project | What its documentation describes |
| --- | --- |
| WarpStream | Stateless Agents serve Kafka requests using object storage and a managed metadata service. Virtual clusters group topics and partitions. [WarpStream architecture](https://docs.warpstream.com/warpstream/overview/architecture) |
| AutoMQ | S3Stream combines a write-ahead log with shared object storage. The log absorbs writes before the broker uploads batches to longer-term storage. [S3Stream architecture](https://docs.automq.com/automq/architecture/s3stream-shared-streaming-storage/overview) |
| Bufstream | Buf built a Kafka-compatible platform that stored records in object storage. CoreWeave acquired it in May 2026 for its internal W&B Models and Weave platform. [Buf's announcement](https://buf.build/blog/coreweave-acquires-bufstream) · [Jepsen's Bufstream study](https://jepsen.io/analyses/bufstream-0.1.0) |
| Tansu | This Rust broker offers several storage engines, including PostgreSQL and S3, and can write schema-backed topics as Iceberg or Delta Lake tables. [Tansu broker guide](https://docs.tansu.io/docs/cli-broker) |

## What latency, throughput and storage traffic have been measured?

**Repository measurements.** One release-build run used PostgreSQL 17 and Azurite on one host, 64-byte records, one partition, `acks=all`, and one outstanding request per producer. At 1, 4, 16 and 32 producers, it recorded 63, 235, 946 and 2,115 acknowledged requests/s respectively over five seconds per setting. At 32 producers the median client-side write took 14.62 ms and p95 took 21.15 ms, timed from `produce()` through acknowledgment in `flush()`. [Published workload and throughput results](../tests/interop/README.md#repeat-the-produce-throughput-and-lifecycle-checks) · [Latency probe](../tests/interop/produce-throughput.py)

In a separate repository test, a cold reader fetched 320 one-record batches from 40 packed objects in 40 GETs. The uploading broker and a repeat reader each issued zero GETs for the same records. Eight idle consumers completed 96 empty 100 ms Fetch requests with two PostgreSQL transactions counted across the run, including statistics sampling. [Read and idle measurements](../tests/interop/README.md#repeat-the-produce-throughput-and-lifecycle-checks)

**Independent review.** In a separate evaluation, Claude reported 81, 181, 304 and 319 requests/s at 1, 4, 16 and 32 producers. With 40 idle consumers it observed 56 database transactions/s, down from 329/s in its earlier run. Its cold read used 81 GETs for 81 objects. An earlier run during garbage collection recorded a 10 ms median write and a 150 ms slowest write. Claude also timed one branch creation at 99 ms. The fork timing describes that one operation. A fork benchmark varying both partition count and bytes retained is on the [roadmap](../ROADMAP.md#launch-evidence).
