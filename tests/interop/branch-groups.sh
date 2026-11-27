#!/usr/bin/env bash
# Run with the disposable PostgreSQL and Azurite services in diskless.compose.yml.
set -euo pipefail

case ${1:-both} in
  classic|consumer) protocols=("$1") ;;
  both) protocols=(classic consumer) ;;
  *) echo "Usage: $0 [classic|consumer|both]" >&2; exit 2 ;;
esac
if (( $# > 1 )); then
  echo "Usage: $0 [classic|consumer|both]" >&2
  exit 2
fi
: "${KAFKA_POSTGRES_URL:?configure the test database}"
: "${KAFKA_AZURE_CONTAINER:?configure the test container}"

here=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd -- "$here/../.." && pwd)
if [[ -z ${KAFKA_GROUP_BIN_DIR:-} ]]; then
  cargo build --manifest-path "$root/Cargo.toml" --target-dir "$root/target" --locked --release --bins
  bin_dir="$root/target/release"
else
  bin_dir=$(cd -- "$KAFKA_GROUP_BIN_DIR" && pwd)
fi
for binary in kafka-broker kbr; do
  if [[ ! -x $bin_dir/$binary ]]; then
    echo "Missing executable $bin_dir/$binary" >&2
    exit 2
  fi
done

work=$(mktemp -d "${TMPDIR:-/tmp}/kbr-groups.XXXXXX")
export KAFKA_INTEROP_BUILD_DIR=${KAFKA_INTEROP_BUILD_DIR:-$work/maven}
base=${KAFKA_GROUP_BASE_PORT:-$((20000 + RANDOM))}
root_endpoint=127.0.0.1:$base
child_endpoint=127.0.0.1:$((base + 1))
pids=()
case_dir=

stop_brokers() {
  local pid
  for pid in "${pids[@]:-}"; do
    [[ -z $pid ]] || kill "$pid" 2>/dev/null || true
  done
  for pid in "${pids[@]:-}"; do
    [[ -z $pid ]] || wait "$pid" 2>/dev/null || true
  done
  pids=()
}

cleanup() {
  local status=$?
  stop_brokers
  if ((status != 0)); then
    echo "Branch consumer group acceptance failed. Logs are in $work" >&2
    if [[ -n $case_dir ]]; then tail -n 20 "$case_dir"/*.log >&2 || true; fi
  elif [[ ${KAFKA_GROUP_KEEP_WORK:-0} == 1 ]]; then
    echo "Branch consumer group checkpoints and logs are in $work"
  else
    rm -rf -- "$work"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_broker() {
  local branch=$1 endpoint=$2 generation=$3 pid attempt
  local directory="$case_dir/$branch-$generation"
  local log="$directory.log"
  mkdir "$directory"
  (
    cd "$directory"
    exec "$bin_dir/kafka-broker" --diskless --branch "$branch" --listen "$endpoint" --advertise "$endpoint"
  ) >"$log" 2>&1 &
  pid=$!
  pids+=("$pid")
  for ((attempt=0; attempt<150; attempt++)); do
    if grep -Fq "listening on $endpoint, advertising $endpoint" "$log"; then return; fi
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep .1
  done
  echo "Broker $branch failed to start on $endpoint" >&2
  return 1
}

crash_brokers() {
  local pid status
  kill -KILL "${pids[@]}"
  for pid in "${pids[@]}"; do
    status=0
    wait "$pid" 2>/dev/null || status=$?
    if ((status != 137)); then
      echo "Expected SIGKILL exit 137 for broker $pid, got $status" >&2
      return 1
    fi
  done
  pids=()
}

run_case() {
  local protocol=$1 suffix="${work##*.}-$1"
  local branch="group-replay-$suffix" topic="group-orders-$suffix" checkpoint
  case_dir="$work/$protocol"
  checkpoint="$case_dir/checkpoint"
  mkdir "$case_dir"

  start_broker prod "$root_endpoint" original
  "$here/run.sh" groups-seed "$root_endpoint" "$topic" "$checkpoint" 2>&1 | tee "$case_dir/seed.log"
  "$bin_dir/kbr" branch create "$branch" --from prod --topic "$topic" 2>&1 | tee "$case_dir/fork.log"
  start_broker "$branch" "$child_endpoint" original
  "$here/run.sh" "groups-$protocol-commit" "$root_endpoint,$child_endpoint" "$topic" "$checkpoint" \
    2>&1 | tee "$case_dir/commit.log"

  crash_brokers
  echo "Both $protocol brokers exited 137 after SIGKILL."
  start_broker prod "$root_endpoint" replacement
  start_broker "$branch" "$child_endpoint" replacement
  "$here/run.sh" "groups-$protocol-audit" "$root_endpoint,$child_endpoint" "$topic" "$checkpoint" \
    2>&1 | tee "$case_dir/audit.log"
  stop_brokers
}

for protocol in "${protocols[@]}"; do
  run_case "$protocol"
done
