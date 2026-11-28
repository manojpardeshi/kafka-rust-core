#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
topic=orders
branch=incident-4521
root_endpoint=127.0.0.1:9092
child_endpoint=127.0.0.1:19092
pids=()

stop_brokers() {
  local signal=$1 pid
  for pid in "${pids[@]}"; do
    kill -s "$signal" "$pid" 2>/dev/null || true
  done
  for pid in "${pids[@]}"; do
    wait "$pid" 2>/dev/null || true
  done
  pids=()
}

cleanup() {
  local status=$?
  stop_brokers TERM
  if (( status != 0 )); then
    for log in "$work"/*.log; do
      [[ -f $log ]] && tail -n 30 "$log" >&2
    done
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

start_broker() {
  local name=$1 endpoint=$2 log="$work/$1.log" pid attempt
  kafka-broker --diskless --branch "$name" --listen "$endpoint" >"$log" 2>&1 &
  pid=$!
  pids+=("$pid")
  for ((attempt=0; attempt<300; attempt++)); do
    kill -0 "$pid" 2>/dev/null || return 1
    if grep -Fq "listening on $endpoint, advertising $endpoint" "$log"; then
      return
    fi
    sleep .1
  done
  printf 'Timed out waiting for %s\n' "$endpoint" >&2
  return 1
}

check_branch() {
  java -Dorg.slf4j.simpleLogger.defaultLogLevel=error interop.KafkaInterop \
    "$1" "$2" "$topic" "$work/checkpoint.properties" >"$work/$1.log" 2>&1
}

start_broker prod "$root_endpoint"
check_branch branch-seed "$root_endpoint"
printf 'Wrote and read orders[0] offsets 0..41 on prod\n'
printf '$ kbr branch create %s --from prod --topic %s\n' "$branch" "$topic"
kbr branch create "$branch" --from prod --topic "$topic"
start_broker "$branch" "$child_endpoint"
check_branch branch-diverge "$root_endpoint,$child_endpoint"
printf 'Both branches share orders[0] offsets 0..41\n'
grep '^BRANCH_RECORD ' "$work/branch-diverge.log" | sed \
  -e 's/^BRANCH_RECORD root /  prod           /' \
  -e 's/^BRANCH_RECORD child /  incident-4521  /'

stop_brokers KILL
start_broker prod "$root_endpoint"
start_broker "$branch" "$child_endpoint"
check_branch branch-audit "$root_endpoint,$child_endpoint"
printf 'Both Kafka endpoints preserved their own records after restart\n'

stop_brokers TERM
printf '$ kbr branch delete %s\n' "$branch"
kbr branch delete "$branch"
printf '$ kbr gc --min-age-seconds 0\n'
collected=$(kbr gc --min-age-seconds 0)
printf '%s\n' "$collected"
if [[ $collected != 'Collected 1 objects' ]]; then
  echo 'Expected GC to collect only the branch-only Blob object' >&2
  exit 1
fi
printf 'PASS  Writable branch lifecycle\n'
