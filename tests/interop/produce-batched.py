#!/usr/bin/env python3
"""Measure one async producer from first enqueue through the last acknowledgement."""
import argparse
import json
import math
import os
from pathlib import Path
import socket
import statistics
import tempfile
import time
import uuid

import psycopg
from confluent_kafka import Producer, libversion
from confluent_kafka.admin import AdminClient, NewTopic
from librdkafka import start_broker


def catalog_summary(topic):
    # libpq parses both URI and keyword DSNs without exposing them in argv.
    query = """
        WITH ranges AS (
            SELECT b.base_offset, b.record_count, b.object_key, p.partition_index,
                   b.base_offset + b.record_count AS end_offset,
                   lag(b.base_offset + b.record_count, 1, 0::bigint)
                       OVER (ORDER BY b.base_offset) AS previous_end
            FROM kafka_diskless.batches b
            JOIN kafka_diskless.root_partitions p ON p.id = b.partition_id
            JOIN kafka_diskless.topics t ON t.id = p.topic_id
            WHERE t.name = %s
        )
        SELECT count(*), coalesce(sum(record_count), 0), count(DISTINCT object_key),
               coalesce(min(base_offset), -1), coalesce(max(end_offset), 0) - 1,
               count(*) FILTER (WHERE base_offset != previous_end OR partition_index != 0)
        FROM ranges
    """
    try:
        with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as conn:
            return conn.execute(query, (topic,)).fetchone()
    except psycopg.Error as exc:
        raise RuntimeError(f"catalog verification failed (SQLSTATE {exc.sqlstate})") from None


def measure(endpoint, count, size):
    topic = "batched-" + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": endpoint})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
    offsets = []
    latencies = []
    errors = []
    snapshots = []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            offsets.append(message.offset())
            # librdkafka measures produce() through broker acknowledgement.
            latency = message.latency()
            if latency is not None and math.isfinite(latency) and latency >= 0:
                latencies.append(latency)

    def statistics_callback(raw):
        stats = json.loads(raw)
        # Each repetition has a fresh producer, whose only writes target this topic.
        requests = sum(b.get("req", {}).get("Produce", 0) for b in stats["brokers"].values())
        snapshots.append((requests, stats["txmsgs"]))

    producer = Producer({
        "bootstrap.servers": endpoint, "enable.idempotence": True, "acks": "all",
        "max.in.flight.requests.per.connection": 5, "linger.ms": 10,
        "batch.size": 65536, "compression.type": "none", "message.timeout.ms": 60000,
        "statistics.interval.ms": 100, "stats_cb": statistics_callback,
    })
    producer.list_topics(topic, timeout=15)
    value = b"x" * size
    started = time.monotonic()
    for _ in range(count):
        while True:
            try:
                producer.produce(topic, partition=0, value=value, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.01)
        producer.poll(0)
    remaining = producer.flush(65)
    elapsed = time.monotonic() - started
    if remaining or errors or offsets != list(range(count)):
        raise RuntimeError(f"delivery verification failed: pending={remaining}, "
                           f"acknowledged={len(offsets)}, first_error={errors[:1]}, "
                           f"first_offsets={offsets[:5]}")
    if len(latencies) != count:
        raise RuntimeError(f"delivery latency verification failed: samples={len(latencies)}, {count=}")
    latencies.sort()
    # Use nearest-rank percentiles, including for one-record smoke runs.
    p50_ms = latencies[(count * 50 + 99) // 100 - 1] * 1000
    p99_ms = latencies[(count * 99 + 99) // 100 - 1] * 1000

    # Flush counts acknowledged messages. A subsequent client statistics snapshot
    # supplies the wire request count, including any Produce retries.
    before = len(snapshots)
    deadline = time.monotonic() + 5
    while len(snapshots) < before + 2 and time.monotonic() < deadline:
        producer.poll(0.1)
    if len(snapshots) < before + 2:
        raise RuntimeError("timed out waiting for final librdkafka statistics")
    requests, transmitted = snapshots[-1]
    if requests <= 0 or transmitted < count:
        raise RuntimeError(f"incomplete producer statistics: {requests=} {transmitted=}")

    batches, stored, objects, first_offset, last_offset, invalid = catalog_summary(topic)
    if stored != count or batches <= 0 or first_offset != offsets[0] or last_offset != offsets[-1] or invalid:
        raise RuntimeError(f"catalog verification failed: {stored=}, {batches=}, {count=}, "
                           f"{first_offset=}, {last_offset=}, invalid_batches={invalid}")
    return {"records": count, "seconds": elapsed, "records_per_s": count / elapsed,
            "payload_MB_per_s": count * size / 1_000_000 / elapsed,
            "produce_requests": requests, "record_batches": batches, "packed_objects": objects,
            "records_per_request": count / requests, "records_per_batch": count / batches,
            "delivery_latency_samples": len(latencies), "delivery_latency_p50_ms": p50_ms,
            "delivery_latency_p99_ms": p99_ms, "delivered_first_offset": offsets[0],
            "delivered_last_offset": offsets[-1], "catalog_first_offset": first_offset,
            "catalog_last_offset": last_offset}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    parser.add_argument("--records", type=int, default=16384)
    parser.add_argument("--record-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.records, args.record_bytes, args.repeats) <= 0:
        parser.error("records, record-bytes and repeats must be positive")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{sock.getsockname()[1]}"
    print(f"librdkafka={libversion()[0]} record_bytes={args.record_bytes} "
          "partitions=1 producers=1 linger_ms=10 batch_bytes=65536 acks=all "
          "idempotent=true max_in_flight=5 compression=none", flush=True)
    with tempfile.TemporaryDirectory(prefix="kbr-produce-batched-") as directory:
        broker = start_broker(args.broker.resolve(), Path(directory), endpoint, "batched")
        try:
            results = []
            for rep in range(1, args.repeats + 1):
                result = measure(endpoint, args.records, args.record_bytes)
                print(json.dumps({"repetition": rep, **result}), flush=True)
                results.append(result)
            fields = ("records_per_s", "payload_MB_per_s", "records_per_request", "records_per_batch",
                      "delivery_latency_p50_ms", "delivery_latency_p99_ms")
            print(json.dumps({"median": {k: statistics.median(r[k] for r in results) for k in fields}}))
        finally:
            broker.terminate()
            broker.wait(10)


if __name__ == "__main__":
    main()
