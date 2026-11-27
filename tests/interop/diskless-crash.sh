#!/usr/bin/env bash
set -euo pipefail

: "${KAFKA_POSTGRES_URL:?Set KAFKA_POSTGRES_URL to a test PostgreSQL database}"
: "${KAFKA_AZURE_CONTAINER:?Set KAFKA_AZURE_CONTAINER to an existing test Blob container}"

directory=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd -- "$directory/../.." && pwd)
base_port=${KAFKA_DISKLESS_BASE_PORT:-$((20000 + RANDOM))}
if [[ ! $base_port =~ ^[1-9][0-9]{0,4}$ ]] || (( base_port < 1024 || base_port > 65534 )); then
  echo "KAFKA_DISKLESS_BASE_PORT must be between 1024 and 65534" >&2
  exit 2
fi
primary="127.0.0.1:$base_port"
probe="127.0.0.1:$((base_port + 1))"
scratch=$(mktemp -d "${TMPDIR:-/tmp}/kafka-diskless-crash.XXXXXX")
scratch=$(cd -- "$scratch" && pwd)
export KAFKA_INTEROP_BUILD_DIR="$scratch/maven"
broker_pid=
producer_pid=

cleanup() {
  local status=$? log
  if [[ -n $producer_pid ]]; then
    kill -TERM "$producer_pid" 2>/dev/null || true
    wait "$producer_pid" 2>/dev/null || true
  fi
  if [[ -n $broker_pid ]]; then
    kill -KILL "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    for log in "$scratch"/*/*.log; do
      if [[ -f $log ]]; then
        printf '\n%s\n' "$log" >&2
        tail -n 50 "$log" >&2
      fi
    done
  fi
  if [[ ${KAFKA_DISKLESS_KEEP_WORK:-0} == 1 ]]; then
    echo "Diskless crash work directory $scratch"
  else
    rm -rf -- "$scratch"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

await_log() {
  local marker=$1 log=$2 pid=$3 attempt
  for ((attempt = 0; attempt < 600; attempt++)); do
    if grep -Fq -- "$marker" "$log"; then
      return
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "Process $pid exited before $marker" >&2
      return 1
    fi
    sleep 0.1
  done
  echo "Timed out waiting for $marker in $log" >&2
  return 1
}

start_broker() {
  local endpoint=$1 name=$2 window=${3:-}
  broker_work="$scenario/$name"
  broker_log="$scenario/$name.log"
  mkdir -- "$broker_work"
  chmod a-w -- "$broker_work"
  (
    cd -- "$broker_work"
    unset KAFKA_TEST_PAUSE_AT
    if [[ -n $window ]]; then
      export KAFKA_TEST_PAUSE_AT=$window
    fi
    exec "$broker" --diskless --listen "$endpoint" --advertise "$endpoint"
  ) >"$broker_log" 2>&1 &
  broker_pid=$!
  await_log "listening on $endpoint, advertising $endpoint" "$broker_log" "$broker_pid"
  echo "START $name pid=$broker_pid endpoint=$endpoint work=$broker_work"
}

stop_broker() {
  local signal=$1 pid=$broker_pid status=0
  kill "-$signal" "$pid"
  wait "$pid" 2>/dev/null || status=$?
  broker_pid=
  echo "STOP signal=$signal pid=$pid exit=$status"
  if [[ $signal == KILL ]]; then
    [[ $status == 137 ]]
  fi
  if [[ -n $(find "$broker_work" -mindepth 1 -print -quit) ]]; then
    echo "Broker wrote local files under $broker_work" >&2
    return 1
  fi
}

run_window() {
  local window=$1 probe_phase=$2 topic="${1}-${scratch##*.}"
  scenario="$scratch/$window"
  mkdir -- "$scenario"
  local checkpoint="$scenario/checkpoint.properties" producer_log="$scenario/producer.log"
  start_broker "$primary" original "$window"
  "$directory/run.sh" crash-producer "$primary" "$topic" "$checkpoint" >"$producer_log" 2>&1 &
  producer_pid=$!
  await_log CRASH_SEED_ACKED "$producer_log" "$producer_pid"
  grep -F CRASH_SEED_ACKED "$producer_log"
  touch -- "$checkpoint.send"
  await_log "DISKLESS_PAUSED $window" "$broker_log" "$broker_pid"
  grep -F "DISKLESS_PAUSED $window" "$broker_log"
  local boundary_identity
  boundary_identity=$(sed -n "s/^DISKLESS_PAUSED $window \(pid=[0-9]* epoch=[0-9]* sequence=1\) .*/\1/p" "$broker_log")
  [[ -n $boundary_identity ]]
  stop_broker KILL

  start_broker "$probe" probe
  "$directory/run.sh" "$probe_phase" "$probe" "$topic" "$checkpoint"
  stop_broker TERM

  start_broker "$primary" replacement
  wait "$producer_pid"
  producer_pid=
  grep -E '^(CRASH_(SEND_PENDING|RETRY_ACKED|RETRY_READ|APPEND_ACKED)|PASS crash)' "$producer_log"
  grep -Fx "DISKLESS_PUBLISHED $boundary_identity base=1" "$broker_log"
  stop_broker TERM
}

broker=${KAFKA_DISKLESS_BROKER:-}
if [[ -z $broker ]]; then
  cargo build --locked --features diskless-crash-tests --bin kafka-broker \
    --manifest-path "$root/Cargo.toml" --target-dir "$root/target"
  broker="$root/target/debug/kafka-broker"
elif [[ $broker != /* ]]; then
  broker="$PWD/$broker"
fi

run_window after-upload crash-probe-upload
run_window after-commit crash-probe-commit
