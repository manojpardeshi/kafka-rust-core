#!/usr/bin/env python3
"""Kill the crash-test broker on either side of a shared object’s atomic publication."""
import argparse
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time
from unittest.mock import patch
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from librdkafka import start_broker


def query(sql, **params):
    args = ["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"], "-v", "ON_ERROR_STOP=1"]
    for name, value in params.items():
        args.extend(["-v", f"{name}={value}"])
    return subprocess.check_output(args, input=sql, text=True).strip()


def scenario(binary, kbr, endpoint, work, boundary):
    topic = f"pack-crash-{uuid.uuid4().hex}"
    with patch.dict(os.environ, KAFKA_TEST_PAUSE_AT=boundary, KAFKA_PACK_LINGER_MS="250"):
        broker = start_broker(binary, work, endpoint, boundary)
    try:
        config = {"bootstrap.servers": endpoint}
        admin = AdminClient(config)
        admin.create_topics([NewTopic(topic, 2, 1)])[topic].result(15)
        producers = [Producer({**config, "enable.idempotence": True, "linger.ms": 0,
                               "message.timeout.ms": 60000, "log_level": 0}) for _ in range(2)]
        acks = [[], []]
        for p, producer in enumerate(producers):
            producer.produce(topic, partition=p, value=f"seed{p}".encode(),
                             on_delivery=lambda err, msg, p=p: acks[p].append((err, msg.offset())))
            assert producer.flush(12) == 0
        assert acks == [[(None, 0)], [(None, 0)]]
        for p, producer in enumerate(producers):
            producer.produce(topic, partition=p, value=f"next{p}".encode(),
                             on_delivery=lambda err, msg, p=p: acks[p].append((err, msg.offset())))
        log = work / f"broker-{boundary}.log"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            trace = log.read_text()
            paused = re.search(rf"DISKLESS_PAUSED {boundary} .*object=(\S+)", trace)
            if paused:
                break
            time.sleep(.02)
        else:
            raise RuntimeError(f"broker did not pause at {boundary}: {log.read_text()}")
        key = paused.group(1)
        assert f"DISKLESS_UPLOADED object={key} batches=2 " in trace, trace
        broker.kill()
        assert broker.wait(5) == -9
        expected = 0 if boundary == "after-upload" else 2
        count = int(query("SELECT count(*) FROM kafka_diskless.batches WHERE object_key=:'key'", key=key))
        assert count == expected, (boundary, count)

        subprocess.run([kbr, "gc", "--min-age-seconds", "0"], check=True)
        deleted = query("SELECT deleted FROM kafka_diskless.object_inventory WHERE object_key=:'key'", key=key)
        assert deleted == ("t" if expected == 0 else "f"), (boundary, deleted)
        broker = start_broker(binary, work, endpoint, "restart-" + boundary)
        for producer in producers:
            assert producer.flush(30) == 0
        assert acks == [[(None, 0), (None, 1)], [(None, 0), (None, 1)]], acks
        consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False})
        try:
            consumer.assign([TopicPartition(topic, p, 0) for p in range(2)])
            seen = {}
            for _ in range(12):
                for message in consumer.consume(4, timeout=1):
                    assert message.error() is None, message.error()
                    seen[(message.partition(), message.offset())] = message.value()
                if len(seen) >= 4:
                    break
            assert seen == {(p, o): f"{name}{p}".encode() for p in range(2)
                            for o, name in enumerate(("seed", "next"))}, seen
        finally:
            consumer.close()
        print(f"PACKED_CRASH boundary={boundary} packed_batches=2 committed_before_kill={count} "
              f"collected_after_kill={deleted} retry_offsets=1,1 fetched=4", flush=True)
    finally:
        if broker.poll() is None:
            broker.kill()
            broker.wait(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", type=Path, required=True, help="build with --features diskless-crash-tests")
    parser.add_argument("--kbr", type=Path, required=True)
    args = parser.parse_args()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{sock.getsockname()[1]}"
    with tempfile.TemporaryDirectory(prefix="kbr-pack-crash-") as tmp:
        for boundary in ("after-upload", "after-commit"):
            scenario(args.broker.resolve(), args.kbr.resolve(), endpoint, Path(tmp), boundary)
