#!/usr/bin/env python3
"""Seed at least 10 GB, time a metadata fork, and read its full inherited prefix."""
import argparse
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from librdkafka import start_broker


def free_endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def catalog_bytes(topic):
    with psycopg.connect(os.environ["KAFKA_POSTGRES_URL"]) as conn:
        row = conn.execute("""
            SELECT coalesce(sum(b.size_bytes), 0), coalesce(sum(b.record_count), 0),
                   count(DISTINCT b.object_key)
            FROM kafka_diskless.batches b
            JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
            JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=%s
        """, (topic,)).fetchone()
        return {"stored_batch_bytes": row[0], "records": row[1], "objects": row[2]}


def blob_inventory():
    # List the actual container, not the catalog manifest. The same identity is
    # used by the broker and this witness, and the container is dedicated to it.
    from azure.identity import ManagedIdentityCredential
    from azure.storage.blob import BlobServiceClient

    client_id = os.environ.get("KAFKA_AZURE_CLIENT_ID")
    credential = ManagedIdentityCredential(client_id=client_id) if client_id else ManagedIdentityCredential()
    service = BlobServiceClient(account_url=os.environ["KAFKA_AZURE_ENDPOINT"], credential=credential)
    container = service.get_container_client(os.environ["KAFKA_AZURE_CONTAINER"])
    return {blob.name: (blob.size, blob.etag) for blob in container.list_blobs()}


def seed(endpoint, topic, count, value):
    AdminClient({"bootstrap.servers": endpoint}).create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
    delivered = []
    errors = []

    def callback(error, message):
        if error:
            errors.append(str(error))
        else:
            delivered.append(message.offset())

    producer = Producer({"bootstrap.servers": endpoint, "enable.idempotence": True,
                         "acks": "all", "compression.type": "none",
                         "batch.size": 1_048_576, "linger.ms": 20,
                         "message.timeout.ms": 600_000})
    producer.list_topics(topic, timeout=15)
    started = time.monotonic()
    for index in range(count):
        while True:
            try:
                producer.produce(topic, partition=0, value=value, on_delivery=callback)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        if (index + 1) % 5000 == 0:
            print(json.dumps({"seed_progress_records": index + 1}), flush=True)
    pending = producer.flush(600)
    seconds = time.monotonic() - started
    if pending or errors or sorted(delivered) != list(range(count)):
        raise RuntimeError(f"seed delivery failed: {pending=} {len(delivered)=} {errors[:1]=}")
    return seconds


def read_branch(endpoint, topic, count, value, deadline_seconds):
    consumer = Consumer({"bootstrap.servers": endpoint,
                         "group.id": "fork-read-" + uuid.uuid4().hex,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "fetch.message.max.bytes": 8_388_608,
                         "queued.max.messages.kbytes": 65_536})
    consumer.assign([TopicPartition(topic, 0, 0)])
    started = time.monotonic()
    deadline = started + deadline_seconds
    read_bytes = 0
    first_record_seconds = None
    try:
        for expected in range(count):
            message = None
            while message is None and time.monotonic() < deadline:
                message = consumer.poll(1)
            if message is None:
                raise TimeoutError(f"branch read timed out at offset {expected}")
            if message.error() or message.offset() != expected or message.value() != value:
                raise RuntimeError(f"branch read mismatch at offset {expected}: {message.error()}")
            if first_record_seconds is None:
                first_record_seconds = time.monotonic() - started
            read_bytes += len(message.value())
    finally:
        consumer.close()
    seconds = time.monotonic() - started
    return {"read_records": count, "read_bytes": read_bytes,
            "first_record_seconds": first_record_seconds,
            "read_seconds": seconds, "read_MB_per_s": read_bytes / 1_000_000 / seconds,
            "first_read_offset": 0, "last_read_offset": count - 1}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True, help="pinned kafka-broker binary")
    parser.add_argument("--kbr", type=Path, required=True, help="matching pinned kbr binary")
    parser.add_argument("--seed-bytes", type=int, default=10_000_000_000)
    parser.add_argument("--record-bytes", type=int, default=262_144)
    parser.add_argument("--read-timeout-seconds", type=int, default=3600)
    args = parser.parse_args()
    if args.seed_bytes < 10_000_000_000:
        parser.error("fork qualification requires at least 10 GB of payload")
    if not 0 < args.record_bytes <= 500_000 or args.read_timeout_seconds <= 0:
        parser.error("record-bytes must be 1–500000 and read timeout positive")
    for key in ("KAFKA_POSTGRES_URL", "KAFKA_AZURE_ENDPOINT", "KAFKA_AZURE_ACCOUNT",
                "KAFKA_AZURE_CONTAINER"):
        if not os.environ.get(key):
            parser.error(f"set {key} for the dedicated live Azure container")
    if os.environ.get("KAFKA_AZURE_USE_EMULATOR") or os.environ.get("KAFKA_AZURE_ACCESS_KEY"):
        parser.error("fork qualification requires keyless live Azure Blob storage")

    count = math.ceil(args.seed_bytes / args.record_bytes)
    value = b"x" * args.record_bytes
    topic = "fork-bench-" + uuid.uuid4().hex
    branch = "fork-bench-" + uuid.uuid4().hex
    root_endpoint, child_endpoint = free_endpoint(), free_endpoint()
    with tempfile.TemporaryDirectory(prefix="kbr-fork-benchmark-") as directory:
        work = Path(directory)
        root = start_broker(args.broker.resolve(), work, root_endpoint, "fork-root")
        child = None
        try:
            seed_seconds = seed(root_endpoint, topic, count, value)
            catalog = catalog_bytes(topic)
            if catalog["stored_batch_bytes"] < 10_000_000_000 or catalog["records"] != count:
                raise RuntimeError(f"topic did not reach 10 GB in the catalog: {catalog}")
            before = blob_inventory()
            command = [str(args.kbr.resolve()), "branch", "create", branch,
                       "--from", "prod", "--topic", topic]
            started = time.monotonic()
            result = subprocess.run(command, capture_output=True, text=True, timeout=120)
            fork_seconds = time.monotonic() - started
            if result.returncode:
                raise RuntimeError(f"branch create failed: {result.stderr}")
            after = blob_inventory()
            copied = sum(size for name, (size, etag) in after.items()
                         if before.get(name) != (size, etag))
            added = len(set(after) - set(before))
            removed = len(set(before) - set(after))
            child = start_broker(args.broker.resolve(), work, child_endpoint, "fork-child",
                                 branch=branch)
            read = read_branch(child_endpoint, topic, count, value, args.read_timeout_seconds)
            print(json.dumps({"topic": topic, "branch": branch,
                              "seed_payload_bytes": count * args.record_bytes,
                              "seed_seconds": seed_seconds, "catalog": catalog,
                              "blob_before_objects": len(before),
                              "blob_before_bytes": sum(size for size, _ in before.values()),
                              "blob_after_objects": len(after),
                              "blob_after_bytes": sum(size for size, _ in after.values()),
                              "blob_bytes_copied": copied,
                              "blob_added_objects": added,
                              "blob_removed_objects": removed,
                              "fork_seconds": fork_seconds, "fork_cli": result.stdout.strip(),
                              **read}), flush=True)
            if before != after:
                raise RuntimeError(f"fork changed Blob inventory: {copied=} {added=} {removed=}")
        except Exception:
            for log in sorted(work.glob("broker-*.log")):
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - 65_536))
                    tail = stream.read().decode(errors="replace")
                print(f"--- {log.name} (last 64 KiB) ---\n{tail}", file=sys.stderr)
            raise
        finally:
            if child is not None:
                child.terminate()
                child.wait(10)
            root.terminate()
            root.wait(10)


if __name__ == "__main__":
    main()
