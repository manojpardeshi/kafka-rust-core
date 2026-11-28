#!/usr/bin/env python3
"""Verify dynamic consumer-protocol groups with stock librdkafka."""
import argparse
import os
from pathlib import Path
import socket
import tempfile
import time
import uuid

import confluent_kafka as kafka
from confluent_kafka.admin import AdminClient, NewTopic

from librdkafka import start_broker


PARTITIONS = {0, 1}
COMMIT_METADATA = "librdkafka-consumer-restart"


def produce(endpoint, topic, offset):
    producer = kafka.Producer({"bootstrap.servers": endpoint})
    delivered = {}

    def on_delivery(error, message):
        delivered[message.partition()] = (error, message.offset())

    for partition in sorted(PARTITIONS):
        producer.produce(
            topic,
            partition=partition,
            value=f"{partition}:{offset}".encode(),
            on_delivery=on_delivery,
        )
    assert producer.flush(10) == 0
    assert delivered == {partition: (None, offset) for partition in PARTITIONS}, delivered


def subscribe(endpoint, topic, group):
    consumer = kafka.Consumer({
        "bootstrap.servers": endpoint,
        "group.id": group,
        "group.protocol": "consumer",
        "group.remote.assignor": "range",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([topic])
    return consumer


def read_all(consumer, topic, offset):
    seen = set()
    deadline = time.monotonic() + 20
    while seen != PARTITIONS and time.monotonic() < deadline:
        message = consumer.poll(0.25)
        if message is None:
            continue
        assert message.error() is None, message.error()
        partition = message.partition()
        assert message.topic() == topic and partition in PARTITIONS
        assert message.offset() == offset, (partition, message.offset())
        assert message.value() == f"{partition}:{offset}".encode()
        assert partition not in seen, partition
        seen.add(partition)
    assert seen == PARTITIONS, (offset, seen)


def wait_for_rebalance(first, second=None):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for consumer in (first, second):
            if consumer is None:
                continue
            message = consumer.poll(0.1)
            if message is not None:
                assert message.error() is None, message.error()
        first_parts = {p.partition for p in first.assignment()}
        if second is None:
            if first_parts == PARTITIONS:
                return
        else:
            second_parts = {p.partition for p in second.assignment()}
            assert not first_parts & second_parts, (first_parts, second_parts)
            if len(first_parts) == len(second_parts) == 1:
                assert first_parts | second_parts == PARTITIONS
                return
    raise AssertionError("consumer-protocol rebalance timed out")


def commit_next_offsets(consumer, topic):
    offsets = [
        kafka.TopicPartition(topic, partition, 1, COMMIT_METADATA)
        for partition in sorted(PARTITIONS)
    ]
    committed = consumer.commit(offsets=offsets, asynchronous=False)
    assert len(committed) == len(offsets)
    assert {p.partition for p in committed} == PARTITIONS
    for partition in committed:
        assert partition.error is None and partition.offset == 1, partition


def verify_commit(consumer, topic):
    offsets = [kafka.TopicPartition(topic, partition) for partition in sorted(PARTITIONS)]
    committed = consumer.committed(offsets, timeout=10)
    assert len(committed) == len(offsets)
    assert {p.partition for p in committed} == PARTITIONS
    for partition in committed:
        assert partition.error is None and partition.offset == 1, partition
        assert partition.metadata == COMMIT_METADATA, partition.metadata


def run(binary, endpoint, work):
    topic = f"librdkafka-groups-{uuid.uuid4().hex}"
    group = f"{topic}-consumer"
    broker = None
    try:
        broker = start_broker(binary, work, endpoint, 1)
        admin = AdminClient({"bootstrap.servers": endpoint})
        created = admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
        created[topic].result(10)
        del admin
        produce(endpoint, topic, 0)
        first = subscribe(endpoint, topic, group)
        try:
            read_all(first, topic, 0)
            second = subscribe(endpoint, topic, group)
            try:
                wait_for_rebalance(first, second)
                print("Split both partitions between two consumer-protocol members", flush=True)
            finally:
                second.close()
            wait_for_rebalance(first)
            commit_next_offsets(first, topic)
            print("Reclaimed both partitions and committed next offsets of 1", flush=True)
        finally:
            first.close()
        produce(endpoint, topic, 1)
        broker.kill()
        assert broker.wait(timeout=5) == -9

        broker = start_broker(binary, work, endpoint, 2)
        consumer = subscribe(endpoint, topic, group)
        try:
            read_all(consumer, topic, 1)
            verify_commit(consumer, topic)
            print(
                "Recovered offset 1 and commit metadata for both partitions after SIGKILL",
                flush=True,
            )
        finally:
            consumer.close()
    except Exception:
        for log in sorted(work.glob("broker-*.log")):
            print(log.read_text(errors="replace"), flush=True)
        raise
    finally:
        if broker is not None and broker.poll() is None:
            broker.kill()
            broker.wait(timeout=5)


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, default=root / "target/release/kafka-broker")
    args = parser.parse_args()
    for variable in ("KAFKA_POSTGRES_URL", "KAFKA_AZURE_CONTAINER"):
        if not os.environ.get(variable):
            parser.error(f"set {variable} for the disposable services")

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{listener.getsockname()[1]}"
    print(f"Testing librdkafka {kafka.libversion()[0]} with group.protocol=consumer", flush=True)
    with tempfile.TemporaryDirectory(prefix="kbr-librdkafka-groups-") as directory:
        run(args.broker.resolve(), endpoint, Path(directory))


if __name__ == "__main__":
    main()
