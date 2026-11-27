#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd -- "$directory/../.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/kafka-interop-local.XXXXXX")
topic="local-${scratch##*.}"
data="$scratch/data"
log="$scratch/broker.log"
checkpoint="$scratch/checkpoint.properties"
export KAFKA_INTEROP_BUILD_DIR="$scratch/maven"
pid=

cleanup() {
  local status=$?
  if [[ -n $pid ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  if (( status != 0 )) && [[ -e $log ]]; then
    cat "$log" >&2
  fi
  rm -rf -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_broker() {
  local attempt
  endpoint="127.0.0.1:$1"
  "$scratch/cargo/debug/kafka-broker" --listen "$endpoint" --advertise "$endpoint" \
    --data-dir "$data" --segment-bytes 1048576 >"$log" 2>&1 &
  pid=$!
  for ((attempt = 0; attempt < 150; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid" 2>/dev/null || true
      pid=
      return 1
    fi
    if grep -Fq "listening on $endpoint, advertising $endpoint" "$log"; then
      return
    fi
    sleep 0.1
  done
  echo "Timed out starting broker at $endpoint" >&2
  return 1
}

check_segments() {
  local partition count
  for partition in 0 1; do
    count=$(find "$data" -path "*/$partition/*.log" -type f | awk 'END { print NR + 0 }')
    echo "SEGMENTS $topic-$partition $count"
    if (( count < 2 )); then
      echo "Expected segment rollover for $topic-$partition" >&2
      return 1
    fi
  done
}

cargo build --locked --bin kafka-broker --manifest-path "$root/Cargo.toml" --target-dir "$scratch/cargo"

port=${KAFKA_LOCAL_PORT:-}
if [[ -n $port ]]; then
  start_broker "$port"
else
  for ((attempt = 0; attempt < 5; attempt++)); do
    port=$((20000 + RANDOM))
    if start_broker "$port"; then
      break
    fi
    if ! grep -q 'AddrInUse' "$log"; then
      exit 1
    fi
  done
  [[ -n $pid ]]
fi
echo "LOCAL $endpoint"
"$directory/run.sh" write "$endpoint" "$topic" "$checkpoint"
check_segments

kill -KILL "$pid"
exit_code=0
wait "$pid" 2>/dev/null || exit_code=$?
pid=
echo "KILL local broker exit=$exit_code"
if [[ $exit_code != 137 ]]; then
  exit 1
fi

start_broker "$port"
echo "RESTART local broker with the same data directory"
check_segments
"$directory/run.sh" verify "$endpoint" "$topic" "$checkpoint"
