#!/usr/bin/env python3
"""Measure acknowledged Produce requests with one outstanding request per producer."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import uuid

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from librdkafka import start_broker


def measure(endpoint, writers, seconds, atomic):
    topic = "throughput-" + uuid.uuid4().hex
    common = {"bootstrap.servers": endpoint}
    admin = AdminClient(common)
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
    barrier = threading.Barrier(writers + 1, timeout=30)
    deadline = None

    def produce(_):
        producer = Producer({**common, "acks": "all", "linger.ms": 0,
                             "enable.idempotence": False, "message.timeout.ms": 15000})
        producer.list_topics(topic, timeout=10)
        samples = []
        results = []
        barrier.wait()
        while time.monotonic() < deadline:
            before = time.monotonic()
            producer.produce(topic, partition=0, value=b"x" * 64,
                             on_delivery=lambda err, msg: results.append((err, msg.offset())))
            assert producer.flush(15) == 0
            samples.append(1000 * (time.monotonic() - before))
        assert all(err is None for err, _ in results), results
        return samples, [offset for _, offset in results]

    with ThreadPoolExecutor(max_workers=writers) as pool:
        jobs = [pool.submit(produce, i) for i in range(writers)]
        while barrier.n_waiting != writers:
            if any(f.done() for f in jobs):
                for f in jobs:
                    if f.done():
                        f.result()
            time.sleep(.01)
        start = time.monotonic()
        deadline = start + seconds
        barrier.wait()
        samples, offsets = zip(*(j.result() for j in jobs))
        elapsed = time.monotonic() - start
    samples = sorted(x for client in samples for x in client)
    assert sorted(o for client in offsets for o in client) == list(range(len(samples)))
    sql = """
    SELECT count(*)::bigint, count(DISTINCT b.object_key),count(DISTINCT b.xmin::text)
      FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
      JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=:'topic';
    """
    counts = subprocess.check_output(["psql", os.environ["KAFKA_POSTGRES_URL"], "-XAtq",
                                      "-v", "ON_ERROR_STOP=1", "-v", f"topic={topic}"],
                                     input=sql, text=True)
    rows, objects, transactions = map(int, counts.strip().split("|"))
    assert rows == len(samples)
    if atomic:
        assert objects == transactions, (objects, transactions)
    print(f"writers={writers} requests={rows} requests_per_sec={rows/elapsed:.1f} "
          f"p50_ms={statistics.median(samples):.2f} p95_ms={samples[int(.95*(rows-1))]:.2f} "
          f"objects={objects} manifest_transactions={transactions}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--writers", nargs="+", type=int, default=[1, 4, 16, 32])
    parser.add_argument("--expect-atomic", action="store_true")
    args = parser.parse_args()
    if args.seconds < 1 or min(args.writers) < 1:
        parser.error("seconds and writer counts must be positive")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        ep = f"127.0.0.1:{sock.getsockname()[1]}"
    with tempfile.TemporaryDirectory() as td:
        broker = start_broker(args.broker.resolve(), Path(td), ep, "throughput")
        try:
            for n in args.writers:
                measure(ep, n, args.seconds, args.expect_atomic)
        finally:
            broker.terminate()
            broker.wait(10)
