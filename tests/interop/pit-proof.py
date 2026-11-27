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


def offsets(lines, separator="|"):
    return {(name, int(index)): int(end)
            for name, index, end in (line.split(separator) for line in lines)}


# All locks are acquired in the same immutable topic/partition order as the fork.
ROOTS = f"""FROM kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id
            WHERE t.name IN ({SELECTED})"""
HEADS = f"SELECT t.name, p.partition_index, p.next_offset {ROOTS} ORDER BY t.name,p.partition_index"
LOCK_HEADS = f"SELECT p.id {ROOTS} ORDER BY p.id"



def await_writes(previous):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        current = offsets(query(HEADS).splitlines())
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
            WITH held AS ({LOCK_HEADS} FOR SHARE OF p) SELECT count(*) FROM held;
            SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
            {HEADS};
            COMMIT;
        """).splitlines()
        locked, cut = lines[:2]
        expected = offsets(lines[2:])
        assert int(locked) == len(selected_parts) and set(expected) == set(selected_parts)
        assert all(expected[name] >= 4 for name in active), "wait for the writer's ready signal"
        if len({expected[name] for name in active}) == len(active):
            break
        if time.monotonic() > deadline:
            raise RuntimeError("test requires distinct active offsets to detect swapped cuts")
        time.sleep(0.05)
    for part, end in stationary.items():
        assert expected[part] == end, (part, end, expected[part])
    before = await_writes(expected)
    env = {"PATH": os.environ["PATH"], "KAFKA_POSTGRES_URL": os.environ["KAFKA_POSTGRES_URL"]}
    # Hold the topic row briefly so the next publication and the CLI are
    # demonstrably in flight together. The writer is first in the lock queue.
    with subprocess.Popen(psql(), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as gate:
        try:
            gate.stdin.write(f"BEGIN; WITH held AS ({LOCK_HEADS} FOR UPDATE OF p) "
                             "SELECT pg_backend_pid(),count(*) FROM held;\n")
            gate.stdin.flush()
            locker, locked = map(int, gate.stdout.readline().split("|"))
            assert locked == len(selected_parts)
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
        SELECT t.name, bp.partition_index, bp.fork_offset FROM kafka_diskless.branches c
        JOIN kafka_diskless.branch_topics bt ON bt.cluster_id=c.cluster_id
        JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id
        JOIN kafka_diskless.branch_partitions bp ON bp.topic_id=bt.topic_id
        WHERE c.name=:'branch' ORDER BY t.name,bp.partition_index;
    """).splitlines())
    assert db_ends == expected, (cut, expected, db_ends)
    args.state.joinpath("cut").write_text(cut + "\n")
    witness = "".join(f"{name}\t{index}\t{end}\n" for (name, index), end in expected.items())
    args.state.joinpath("witness.tsv").write_text(witness)
    if args.partitions:
        client_ends = witness
    elif args.multi:
        client_ends = "".join(f"{name}\t{end}\n" for (name, _), end in expected.items())
    else:
        client_ends = f"{expected[(args.topic, 0)]}\n"
    args.state.joinpath("expected").write_text(client_ends)
    print(f"PIT_CUT utc={cut} observed_ends={expected} root_before_cli={before} "
          f"root_after_cli={after} fork_ends={db_ends} concurrent_waiters={len(active) + 1}")


def prove():
    cut = args.state.joinpath("cut").read_text().strip()
    # Check the witness against the creation transaction of EVERY immutable root batch.
    # The checkpoint index being tested is deliberately absent from this query.
    assert re.fullmatch(r"[0-9T:Z.\-]+", cut)
    rows = query(f"""
        SELECT t.name, p.partition_index, b.base_offset, b.record_count, b.object_key, b.object_offset, b.size_bytes,
               pg_xact_commit_timestamp(b.xmin) <= '{cut}'::timestamptz
        FROM kafka_diskless.batches b JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
        JOIN kafka_diskless.topics t ON t.id=p.topic_id
        WHERE t.name IN ({TRAFFIC_TOPICS}) ORDER BY t.name,p.partition_index,b.base_offset;
    """).splitlines()
    expected = offsets(args.state.joinpath("witness.tsv").read_text().splitlines(), "\t")
    ends = dict.fromkeys(traffic_parts, 0)
    ranges = collections.defaultdict(list)
    shared_bytes = 0
    for row in rows:
        name, index, base, count, key, start, size, by_cut = row.split("|")
        part = (name, int(index))
        assert int(base) == ends[part]
        ends[part] += int(count)
        if part in expected:
            inherited = ends[part] <= expected[part]
            assert by_cut == ("t" if inherited else "f"), row
            if inherited:
                shared_bytes += int(size)
        assert int(size) > 0 and int(start) >= 0
        ranges[key].append((int(start), int(start) + int(size)))
    # Every byte of a producer object belongs to exactly one committed batch in
    # this fixture. Overlapping or missing range assignments fail independently
    # of whether a later Kafka client happens to read the corrupt range.
    for segments in ranges.values():
        boundary = 0
        for start, end in sorted(segments):
            assert start == boundary, segments
            boundary = end
    assert all(ends[part] > expected[part] > 0 for part in active)
    assert all(ends[part] == end for part, end in stationary.items())
    if control:
        assert ends[control] == 1
    child_rows = int(query("""
        SELECT count(*) FROM kafka_diskless.branch_batches b
        JOIN kafka_diskless.branch_partitions bp ON bp.id=b.partition_id
        JOIN kafka_diskless.branch_topics bt ON bt.topic_id=bp.topic_id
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
    assert collections.Counter(observed) == collections.Counter(ranges.keys()), "unexpected or missing Blob request"
    print(f"PIT_PROOF cutoff_ends={expected} root_ends={ends} producer_puts={len(ranges)} shared_bytes={shared_bytes} "
          "extra_blob_requests=0 child_manifest_rows=0 fork_payload_bytes_copied=0")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("action", choices=["fork", "prove"])
parser.add_argument("topic")
parser.add_argument("branch")
parser.add_argument("state", type=Path)
parser.add_argument("--kbr", default="kbr")
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--multi", action="store_true", help="test three single-partition topics")
mode.add_argument("--partitions", action="store_true", help="test multiple partitions in each topic")
args = parser.parse_args()
a, b = args.topic + "-a", args.topic + "-b"
if args.partitions:
    active = [(a, 0), (a, 1)]
    stationary = {(a, 2): 0, (b, 0): 0, (b, 1): 1}
elif args.multi:
    active = [(a, 0), (b, 0)]
    stationary = {(args.topic + "-empty", 0): 0}
else:
    active = [(args.topic, 0)]
    stationary = {}
selected_parts = active + list(stationary)
control = (args.topic + "-control", 0) if args.multi or args.partitions else None
traffic_parts = selected_parts + ([control] if control else [])
selected = list(dict.fromkeys(topic for topic, _ in selected_parts))
traffic_topics = list(dict.fromkeys(topic for topic, _ in traffic_parts))
if args.action == "fork":
    fork()
else:
    prove()
