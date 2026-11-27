"""Independent SQL and Blob witnesses for the point-in-time Kafka client test."""
import argparse
import collections
import os
from pathlib import Path
import re
import subprocess
import time


def psql():
    # psql's :'variable' syntax quotes values as SQL literals.
    return ["psql", "-XAtq", "-d", os.environ["KAFKA_POSTGRES_URL"], "-v", "ON_ERROR_STOP=1",
            "-v", f"topic={args.topic}", "-v", f"branch={args.branch}"]


def query(statement):
    return subprocess.check_output(psql(), input=statement, text=True, timeout=15).strip()


def head():
    return int(query("SELECT next_offset FROM kafka_diskless.topics WHERE name=:'topic';"))


def await_writes(previous):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        current = head()
        if current >= previous + 3:
            return current
        time.sleep(0.05)
    raise RuntimeError("active producer did not advance the root head")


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
    # While holding this lock we can observe both the database clock and the
    # exact visible end. A publishing writer must take the conflicting row lock.
    result = query("""
        BEGIN;
        SELECT FROM kafka_diskless.topics WHERE name=:'topic' FOR SHARE;
        SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
               next_offset FROM kafka_diskless.topics WHERE name=:'topic';
        COMMIT;
    """)
    cut, expected = result.split("|")
    expected = int(expected)
    assert expected >= 4, "start the client writer and wait for its ready signal"
    before = await_writes(expected)
    env = {"PATH": os.environ["PATH"], "KAFKA_POSTGRES_URL": os.environ["KAFKA_POSTGRES_URL"]}
    # Hold the topic row briefly so the next publication and the CLI are
    # demonstrably in flight together. The writer is first in the lock queue.
    with subprocess.Popen(psql(), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as gate:
        try:
            gate.stdin.write("BEGIN; SELECT pg_backend_pid() FROM kafka_diskless.topics "
                             "WHERE name=:'topic' FOR UPDATE;\n")
            gate.stdin.flush()
            locker = int(gate.stdout.readline())
            wait_for_blocked(locker, 1)
            cli = subprocess.Popen([args.kbr, "branch", "create", args.branch, "--from", "prod",
                                    "--topic", args.topic, "--at", cut], env=env)
            try:
                wait_for_blocked(locker, 2)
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
    db_end = int(query("SELECT fork_offset FROM kafka_diskless.branches WHERE name=:'branch';"))
    assert db_end == expected, (cut, expected, db_end)
    args.state.joinpath("cut").write_text(cut + "\n")
    args.state.joinpath("expected").write_text(f"{expected}\n")
    print(f"PIT_CUT utc={cut} observed_end={expected} root_before_cli={before} "
          f"root_after_cli={after} fork_end={db_end} concurrent_waiters=2")


def prove():
    cut = args.state.joinpath("cut").read_text().strip()
    # Check the witness against the creation transaction of EVERY immutable root batch.
    # The checkpoint index being tested is deliberately absent from this query.
    assert re.fullmatch(r"[0-9T:Z.\-]+", cut)
    rows = query(f"""
        SELECT b.base_offset, b.record_count, b.object_key,
               pg_xact_commit_timestamp(b.xmin) <= '{cut}'::timestamptz
        FROM kafka_diskless.batches b JOIN kafka_diskless.topics t ON t.id=b.topic_id
        WHERE t.name=:'topic' ORDER BY b.base_offset;
    """).splitlines()
    expected = int(args.state.joinpath("expected").read_text())
    end = 0
    keys = []
    for row in rows:
        base, count, key, by_cut = row.split("|")
        assert int(base) == end
        end += int(count)
        assert by_cut == ("t" if end <= expected else "f"), row
        keys.append(key)
    assert end > expected > 0
    child_rows = int(query("""
        SELECT count(*) FROM kafka_diskless.branch_batches b JOIN kafka_diskless.branches c
        ON c.topic_id=b.topic_id WHERE c.name=:'branch';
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
    print(f"PIT_PROOF cutoff_end={expected} root_end={end} producer_puts={len(keys)} "
          "extra_blob_requests=0 child_manifest_rows=0 fork_payload_bytes_copied=0")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("action", choices=["fork", "prove"])
parser.add_argument("topic")
parser.add_argument("branch")
parser.add_argument("state", type=Path)
parser.add_argument("--kbr", default="kbr")
args = parser.parse_args()
if args.action == "fork":
    fork()
else:
    prove()
