#!/usr/bin/env bash
# Run against the disposable PostgreSQL and Azurite services in diskless.compose.yml.
set -euo pipefail
: "${KAFKA_POSTGRES_URL:?configure the test database}"
: "${KAFKA_AZURE_CONTAINER:?configure the test container}"
here=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd -- "$here/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/kbr-test.XXXXXX")
branch="replay-${work##*.}"
topic="orders-${work##*.}"
base=${KAFKA_BRANCH_BASE_PORT:-$((20000 + RANDOM))}
parent_endpoint=127.0.0.1:$base
child_endpoint=127.0.0.1:$((base + 1))
checkpoint="$work/client.properties"
pids=()
writer=

cleanup() {
  local status=$? pid
  if [[ -n $writer ]]; then
    touch "$checkpoint.stop"
    wait "$writer" || true
  fi
  for pid in "${pids[@]:-}"; do
    [[ -z $pid ]] || kill "$pid" 2>/dev/null || true
  done
  if ((status != 0)); then
    echo "Branch acceptance failed. Logs are in $work" >&2
    tail -n 15 "$work"/*.log >&2 || true
  else
    rm -rf -- "$work"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start() {
  local name=$1 endpoint=$2 generation=$3 log="$work/$1-$3.log"
  mkdir "$work/$name-$generation"
  (
    cd "$work/$name-$generation"
    exec "$root/target/debug/kafka-broker" --diskless --branch "$name" --listen "$endpoint" --advertise "$endpoint"
  ) >"$log" 2>&1 &
  local pid=$!
  pids+=("$pid")
  for ((i=0; i<150; i++)); do
    if grep -Fq "listening on $endpoint, advertising $endpoint" "$log"; then return; fi
    kill -0 "$pid" || return 1
    sleep .1
  done
  echo "Broker $name failed to start" >&2
  return 1
}

trace() {
  if [[ -n ${KAFKA_BRANCH_AZURITE_LOG:-} ]]; then
    cat "$KAFKA_BRANCH_AZURITE_LOG"
  else
    docker compose -f "$here/diskless.compose.yml" logs --no-color azurite
  fi
}

cargo build --manifest-path "$root/Cargo.toml" --target-dir "$root/target" --locked --bins
start prod "$parent_endpoint" original
trace >"$work/initial"
if [[ ${1:-} == --at || ${1:-} == --multi || ${1:-} == --partitions ]]; then
  phase=pit
  writers=$parent_endpoint
  proof=(python3 "$here/pit-proof.py")
  if [[ $1 == --multi || $1 == --partitions ]]; then
    phase=${1#--}
    second_endpoint=127.0.0.1:$((base + 2))
    start prod "$second_endpoint" second
    writers="$parent_endpoint,$second_endpoint"
    proof+=("$1")
  fi
  "$here/run.sh" "$phase-write" "$writers" "$topic" "$checkpoint" >"$work/producer.log" 2>&1 &
  writer=$!
  for ((i=0; i<600; i++)); do
    [[ ! -f $checkpoint.ready ]] || break
    kill -0 "$writer"
    sleep .1
  done
  test -f "$checkpoint.ready"
  mv "$work/initial" "$work/trace.initial"
  "${proof[@]}" fork "$topic" "$branch" "$work" --kbr "$root/target/debug/kbr"
  touch "$checkpoint.stop"
  wait "$writer"
  writer=
  trace >"$work/trace.final"
  "${proof[@]}" prove "$topic" "$branch" "$work"
  cp "$work/expected" "$checkpoint.expected"
  start "$branch" "$child_endpoint" original
  "$here/run.sh" "$phase-audit" "$parent_endpoint,$child_endpoint" "$topic" "$checkpoint"
  exit
fi
"$here/run.sh" branch-seed "$parent_endpoint" "$topic" "$checkpoint"
trace >"$work/before"
initial_lines=$(wc -l <"$work/initial")
tail -n "+$((initial_lines + 1))" "$work/before" >"$work/seed-requests"
grep -Eq '"PUT [^ ]+\.batch HTTP/' "$work/seed-requests"
# The seeding broker can satisfy all reads from its successful uploads.
"$root/target/debug/kbr" branch create "$branch" --from prod --topic "$topic"
trace >"$work/after"
cmp "$work/before" "$work/after"
echo "Fork completed with zero Azurite requests."

start "$branch" "$child_endpoint" original
"$here/run.sh" branch-diverge "$parent_endpoint,$child_endpoint" "$topic" "$checkpoint"
kill -KILL "${pids[@]}"
for pid in "${pids[@]}"; do
  status=0
  wait "$pid" 2>/dev/null || status=$?
  [[ $status == 137 ]]
done
pids=()
start prod "$parent_endpoint" replacement
start "$branch" "$child_endpoint" replacement
"$here/run.sh" branch-audit "$parent_endpoint,$child_endpoint" "$topic" "$checkpoint"
