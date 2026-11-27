"""Verify that 40 Fetch long polls wake on a different broker's commit without SQL polling."""
import argparse
import concurrent.futures
import os
import socket
import struct
import subprocess
import threading
import time
import uuid

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise RuntimeError("broker closed the Fetch connection")
        data.extend(chunk)
    return data


def fetch(endpoint, topic, sent, timeout_ms):
    # Kafka Fetch v4, one topic/partition, offset zero, at least one byte.
    name = topic.encode()
    request = (struct.pack(">hhih", 1, 4, 179, 0)
               + struct.pack(">iiiibi", -1, timeout_ms, 1, 65536, 0, 1)
               + struct.pack(">h", len(name)) + name
               + struct.pack(">iiqi", 1, 0, 0, 65536))
    host, port = endpoint.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=15) as sock:
        sock.sendall(struct.pack(">i", len(request)) + request)
        if sent:
            sent.wait(8)
        length, = struct.unpack(">i", exact(sock, 4))
        data = exact(sock, length)
    assert struct.unpack_from(">i", data)[0] == 179
    pos = 14 + len(name)
    count, part, error, high, stable, aborted = struct.unpack_from(">iihqqi", data, pos)
    assert (count, part, error, high, stable) == (1, 0, 0, 1, 1)
    pos += struct.calcsize(">iihqqi") + max(0, aborted) * 16
    size, = struct.unpack_from(">i", data, pos)
    assert size > 61 and b"wake-up-marker" in data[pos + 4:]


def transactions():
    sql = "SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname=current_database()"
    return int(subprocess.check_output(["psql", "-XAtq", os.environ["KAFKA_POSTGRES_URL"], "-c", sql]))


def run(reader, writer):
    topic = "wake-" + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": reader})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
    producer = Producer({"bootstrap.servers": writer, "compression.type": "none"})
    producer.list_topics(topic, timeout=5)
    workers = 40
    barrier = threading.Barrier(workers + 1)
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        pending = [pool.submit(fetch, reader, topic, barrier, 10000) for _ in range(workers)]
        barrier.wait(8)
        time.sleep(1.5)  # let PostgreSQL flush statistics from the initial reads
        before = transactions()
        time.sleep(1.5)
        idle = transactions() - before
        assert idle <= 12, f"idle long polls caused {idle} database transactions in 1.5 seconds"
        assert not any(f.done() for f in pending)
        errors = []
        start = time.monotonic()
        producer.produce(topic, value=b"wake-up-marker", partition=0,
                         on_delivery=lambda err, _: errors.append(err))
        assert producer.flush(5) == 0 and errors == [None]
        for f in pending:
            f.result(timeout=3)
        elapsed = time.monotonic() - start
        assert elapsed < 4, "fetchers waited for the 10-second request timeout"
    trace = os.environ.get("KAFKA_BRANCH_AZURITE_LOG")
    if trace:
        initial = os.path.getsize(trace)
        for _ in range(10):
            fetch(reader, topic, None, 1000)
        with open(trace, "rb") as log:
            log.seek(initial)
            assert b'"GET ' not in log.read(), "repeated reads missed the batch cache"
    print(f"PASS waiters={workers} idle_transactions={idle} window_seconds=1.5 "
          f"cross_broker_wake_seconds={elapsed:.3f} cache_reads={10 if trace else 0}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reader")
    parser.add_argument("writer", help="separate broker process serving the same root catalog")
    args = parser.parse_args()
    run(args.reader, args.writer)
