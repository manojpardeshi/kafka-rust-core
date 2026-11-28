#!/usr/bin/env python3
"""Run periodic retention and GC against dedicated PostgreSQL and Blob services."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from librdkafka import start_broker


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        proc.wait(10)


def endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def run(work, bin_dir):
    binary, kbr = bin_dir / "kafka-broker", bin_dir / "kbr"
    topic = "retention-" + uuid.uuid4().hex
    branch = topic + "-replay"
    root, child = endpoint(), endpoint()

    def query(sql):
        return subprocess.check_output(["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"],
                                        "-v", "ON_ERROR_STOP=1", "-v", f"topic={topic}"],
                                       input=sql, text=True).strip()

    source_rows = """ FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p
        ON p.id=b.partition_id JOIN kafka_diskless.topics t ON t.id=p.topic_id WHERE t.name=:'topic' """
    with ExitStack() as stack:
        stack.callback(stop, start_broker(binary, work, root, "retention-root"))
        admin = AdminClient({"bootstrap.servers": root})
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
        prod = Producer({"bootstrap.servers": root, "linger.ms": 0})
        now = int(time.time() * 1000)

        def append(offset, age_ms):
            replies = []
            prod.produce(topic, partition=0, timestamp=now-age_ms, value=bytes([offset])*200,
                         on_delivery=lambda err, msg: replies.append((err, msg.offset())))
            assert prod.flush(10) == 0 and replies == [(None, offset)], replies

        for pos, age in enumerate([120000, 120000, 0, 120000]):
            append(pos, age)
        subprocess.run([kbr, "branch", "create", branch, "--from", "prod", "--topic", topic], check=True)
        stack.callback(stop, start_broker(binary, work, child, "retention-child", branch=branch))

        def client(addr):
            c = Consumer({"bootstrap.servers": addr, "group.id": topic, "enable.auto.commit": False})
            stack.callback(c.close)
            return c

        parent, replay = client(root), client(child)
        part = TopicPartition(topic, 0)

        def worker(name, target, *limits):
            log = stack.enter_context((work / (name + ".log")).open("w+"))
            proc = subprocess.Popen([kbr, "maintain", target, "--topic", topic, *limits,
                                     "--interval-seconds", "1", "--gc-min-age-seconds", "0"],
                                    stdout=log, stderr=subprocess.STDOUT)
            stack.callback(stop, proc)
            return proc, log

        def await_policy(proc, log, check):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(log.read())
                if check():
                    return
                time.sleep(.1)
            raise RuntimeError("timed out waiting for retention or collection")

        proc, log = worker("age", "prod", "--retention-ms", "60000")
        await_policy(proc, log, lambda: parent.get_watermark_offsets(part, timeout=3) == (2, 4))
        stop(proc)
        assert replay.get_watermark_offsets(part, timeout=3) == (0, 4)
        # Cold child reads still reach the root's blobs after automatic GC.
        replay.assign([TopicPartition(topic, 0, 0)])
        fetched = []
        for _ in range(12):
            msg = replay.poll(.5)
            if msg:
                assert msg.error() is None
                fetched.append((msg.offset(), msg.value()))
            if len(fetched) == 4:
                break
        assert fetched == [(i, bytes([i])*200) for i in range(4)]
        budget = query("SELECT sum(size_bytes)" + source_rows + " AND b.base_offset >= 2;")
        proc, log = worker("size", "prod", "--retention-bytes", budget)
        append(4, 0)
        append(5, 0)
        await_policy(proc, log, lambda: parent.get_watermark_offsets(part, timeout=3) == (4, 6))
        assert replay.get_watermark_offsets(part, timeout=3) == (0, 4)
        subprocess.run([kbr, "branch", "delete", branch], check=True)
        def reclaimed():
            return query("SELECT i.deleted FROM kafka_diskless.object_inventory i WHERE i.object_key="
                         "(SELECT b.object_key" + source_rows + " AND b.base_offset=0);") == "t"
        await_policy(proc, log, reclaimed)
        stop(proc)
        other = branch + "-other"
        subprocess.run([kbr, "branch", "create", other, "--from", "prod", "--topic", topic], check=True)
        other_addr = endpoint()
        stack.callback(stop, start_broker(binary, work, other_addr, "other-child", branch=other))
        another = client(other_addr)
        suffix = Producer({"bootstrap.servers": other_addr})
        acks = []
        suffix.produce(topic, partition=0, value=b"private suffix",
                       on_delivery=lambda e, m: acks.append((e, m.offset())))
        assert suffix.flush(10) == 0 and acks == [(None, 6)], acks
        proc, log = worker("child", other, "--retention-bytes", "0")
        await_policy(proc, log, lambda: another.get_watermark_offsets(part, timeout=3) == (7, 7))
        assert parent.get_watermark_offsets(part, timeout=3) == (4, 6)
        print("PASS branch policy released inherited prefix and private suffix independently")
        print("PASS periodic retention: age start=2, byte limit start=4, fork retained offsets 0–3, "
              "automatic GC reclaimed shared object after branch deletion")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.bin_dir.resolve())
