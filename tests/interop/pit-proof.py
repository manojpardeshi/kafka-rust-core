"""Independent SQL and Blob witnesses for the point-in-time Kafka client test."""
import argparse
import collections
import json
import os
from pathlib import Path
import re
import subprocess
import time


# These psql variables contain JSON arrays, bound below as quoted SQL literals.
SELECTED = "SELECT jsonb_array_elements_text(:'selected'::jsonb)"
TRAFFIC_TOPICS = "SELECT jsonb_array_elements_text(:'traffic_topics'::jsonb)"


def psql():
    # psql's :'variable' syntax quotes values as SQL literals.
    return ["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"], "-v", "ON_ERROR_STOP=1",
            "-v", f"selected={json.dumps(selected)}", "-v", f"branch={args.branch}",
            "-v", f"traffic_topics={json.dumps(traffic_topics)}"]


def query(statement):
    return subprocess.check_output(psql(), input=statement, text=True, timeout=15).strip()


def offsets(lines):
    return {name: int(end) for name, end in (line.split("|") for line in lines)}


def await_writes(previous):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        current = offsets(query(f"""
            SELECT name, next_offset FROM kafka_diskless.topics
            WHERE name IN ({SELECTED}) ORDER BY name;
        """).splitlines())
        if all(current[name] >= previous[name] + 3 for name in active):
            return current
        time.sleep(0.05)
    raise RuntimeError("each active producer must advance its own root head")


def wait_for_blocked(locker, count):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        # Include sessions waiting behind an earlier incompatible lock request.
        blocked = int(query(f"""
            WITH RECURSIVE waiters(pid) AS (
                SELECT {locker} UNION SELECT a.pid FROM pg_stat_activity a
                JOIN waiters w ON w.pid=ANY(pg_blocking_pids(a.pid))
            ) SELECT count(*)-1 FROM waiters;
        """))
        if blocked >= count:
            return
        time.sleep(0.02)
    raise RuntimeError(f"expected {count} queued sessions during the fork")


def fork():
    # A publisher cannot change any selected head between observing the clock
    # and reading the offsets. The result is independent of the checkpoint index.
    deadline = time.monotonic() + 15
    while True:
        lines = query(f"""
            BEGIN;
            SELECT FROM kafka_diskless.topics WHERE name IN ({SELECTED}) ORDER BY id FOR SHARE;
            SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
            SELECT name, next_offset FROM kafka_diskless.topics WHERE name IN ({SELECTED}) ORDER BY name;
            COMMIT;
        """).splitlines()
        cut, expected = lines[0], offsets(lines[1:])
        assert set(expected) == set(selected)
        assert all(expected[name] >= 4 for name in active), "wait for the writer's ready signal"
        if len({expected[name] for name in active}) == len(active):
            break
        if time.monotonic() > deadline:
            raise RuntimeError("test requires distinct active offsets to detect swapped cuts")
        time.sleep(0.05)
    if args.multi:
        assert expected[args.topic + "-empty"] == 0
    before = await_writes(expected)
    env = {"PATH": os.environ["PATH"], "KAFKA_POSTGRES_URL": os.environ["KAFKA_POSTGRES_URL"]}
    # Hold the topic row briefly so the next publication and the CLI are
    # demonstrably in flight together. The writer is first in the lock queue.
    with subprocess.Popen(psql(), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as gate:
        try:
            gate.stdin.write(f"BEGIN; WITH held AS (SELECT id FROM kafka_diskless.topics "
                             f"WHERE name IN ({SELECTED}) ORDER BY id FOR UPDATE) "
                             "SELECT pg_backend_pid(),count(*) FROM held;\n")
            gate.stdin.flush()
            locker, locked = map(int, gate.stdout.readline().split("|"))
            assert locked == len(selected)
            wait_for_blocked(locker, len(active))
            command = [args.kbr, "branch", "create", args.branch, "--from", "prod", "--at", cut]
            for name in reversed(selected):
                command.extend(["--topic", name])
            cli = subprocess.Popen(command, env=env)
            try:
                wait_for_blocked(locker, len(active) + 1)
                gate.communicate("COMMIT;\n", timeout=10)
                if gate.returncode or cli.wait(timeout=15):
                    raise RuntimeError("fork or lock release failed")
            finally:
                if cli.poll() is None:
                    cli.kill()
                    cli.wait()
        finally:
            if gate.poll() is None:
                gate.kill()
    after = await_writes(before)
    db_ends = offsets(query("""
        SELECT t.name, bt.fork_offset FROM kafka_diskless.branches c
        JOIN kafka_diskless.branch_topics bt ON bt.cluster_id=c.cluster_id
        JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id WHERE c.name=:'branch' ORDER BY t.name;
    """).splitlines())
    assert db_ends == expected, (cut, expected, db_ends)
    args.state.joinpath("cut").write_text(cut + "\n")
    witness = "".join(f"{name}\t{end}\n" for name, end in expected.items())
    args.state.joinpath("witness.tsv").write_text(witness)
    args.state.joinpath("expected").write_text(witness if args.multi else f"{expected[args.topic]}\n")
    print(f"PIT_CUT utc={cut} observed_ends={expected} root_before_cli={before} "
          f"root_after_cli={after} fork_ends={db_ends} concurrent_waiters={len(active) + 1}")


def prove():
    cut = args.state.joinpath("cut").read_text().strip()
    # Check the witness against the creation transaction of EVERY immutable root batch.
    # The checkpoint index being tested is deliberately absent from this query.
    assert re.fullmatch(r"[0-9T:Z.\-]+", cut)
    rows = query(f"""
        SELECT t.name, b.base_offset, b.record_count, b.object_key,
               pg_xact_commit_timestamp(b.xmin) <= '{cut}'::timestamptz
        FROM kafka_diskless.batches b JOIN kafka_diskless.topics t ON t.id=b.topic_id
        WHERE t.name IN ({TRAFFIC_TOPICS}) ORDER BY t.name,b.base_offset;
    """).splitlines()
    expected = {name: int(end) for name, end in (line.split("\t") for line in
                args.state.joinpath("witness.tsv").read_text().splitlines())}
    ends = dict.fromkeys(traffic_topics, 0)
    keys = []
    for row in rows:
        name, base, count, key, by_cut = row.split("|")
        assert int(base) == ends[name]
        ends[name] += int(count)
        if name in expected:
            assert by_cut == ("t" if ends[name] <= expected[name] else "f"), row
        keys.append(key)
    assert all(ends[name] > expected[name] > 0 for name in active)
    if args.multi:
        assert ends[args.topic + "-empty"] == 0 and ends[args.topic + "-control"] == 1
    child_rows = int(query("""
        SELECT count(*) FROM kafka_diskless.branch_batches b
        JOIN kafka_diskless.branch_topics bt ON bt.topic_id=b.topic_id
        JOIN kafka_diskless.branches c ON c.cluster_id=bt.cluster_id WHERE c.name=:'branch';
    """))
    assert child_rows == 0
    initial = args.state.joinpath("trace.initial").read_bytes()
    final = args.state.joinpath("trace.final").read_bytes()
    assert final.startswith(initial), "Azurite access log rotated during measurement"
    traffic = final[len(initial):].decode().splitlines()
    observed = []
    prefix = f"/devstoreaccount1/{os.environ['KAFKA_AZURE_CONTAINER']}/"
    for line in traffic:
        match = re.search(r'"(\S+) (\S+) HTTP/[0-9.]+" (\d+)', line)
        assert match, f"unrecognized Azurite access entry: {line}"
        method, path, status = match.groups()
        assert (method, status) == ("PUT", "201") and path.startswith(prefix), line
        observed.append(path[len(prefix):])
    assert collections.Counter(observed) == collections.Counter(keys), "unexpected or missing Blob request"
    print(f"PIT_PROOF cutoff_ends={expected} root_ends={ends} producer_puts={len(keys)} "
          "extra_blob_requests=0 child_manifest_rows=0 fork_payload_bytes_copied=0")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("action", choices=["fork", "prove"])
parser.add_argument("topic")
parser.add_argument("branch")
parser.add_argument("state", type=Path)
parser.add_argument("--kbr", default="kbr")
parser.add_argument("--multi", action="store_true", help="test two active topics and an empty topic")
args = parser.parse_args()
active = [args.topic + "-a", args.topic + "-b"] if args.multi else [args.topic]
selected = active + [args.topic + "-empty"] if args.multi else active
traffic_topics = selected + [args.topic + "-control"] if args.multi else selected
if args.action == "fork":
    fork()
else:
    prove()
