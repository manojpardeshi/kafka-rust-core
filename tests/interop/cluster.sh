#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd -- "$directory/../.." && pwd)
base_port=${KAFKA_CLUSTER_BASE_PORT:-$((20000 + RANDOM))}
if [[ ! $base_port =~ ^[1-9][0-9]{0,4}$ ]] || (( base_port < 1024 || base_port > 65530 )); then
  echo "KAFKA_CLUSTER_BASE_PORT must be between 1024 and 65530" >&2
  exit 2
fi
scratch=$(mktemp -d "${TMPDIR:-/tmp}/kafka-interop-cluster.XXXXXX")
topic="failover-${scratch##*.}"
checkpoint="$scratch/checkpoint.properties"
export KAFKA_INTEROP_BUILD_DIR="$scratch/maven"
pids=()
endpoints=()

cleanup() {
  local status=$? id pid log
  for id in 1 2 3; do
    pid=${pids[$id]:-}
    if [[ -n $pid ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if (( status != 0 )); then
    for log in "$scratch"/node-*/broker.log; do
      if [[ -f $log ]]; then
        tail -n 50 "$log" >&2
      fi
    done
  fi
  if [[ ${KAFKA_CLUSTER_KEEP_WORK:-0} == 1 ]]; then
    echo "Cluster work directory $scratch"
  else
    rm -rf -- "$scratch"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_node() {
  local id=$1 node="$scratch/node-$1"
  "$broker" --cluster-config "$node/config.json" --listen "${endpoints[$id]}" \
    --data-dir "$node/data" >>"$node/broker.log" 2>&1 &
  pids[$id]=$!
  echo "START node=$id pid=${pids[$id]} endpoint=${endpoints[$id]} dir=$node/data"
}

kill_node() {
  local id=$1 pid=${pids[$1]} status=0
  kill -KILL "$pid"
  wait "$pid" 2>/dev/null || status=$?
  unset 'pids[id]'
  echo "KILL node=$id pid=$pid exit=$status"
  [[ $status == 137 ]]
}

checkpoint_node() {
  local key=$1 id
  id=$(awk -F= -v key="$key" '$1 == key { print $2 }' "$checkpoint")
  if [[ ! $id =~ ^[1-3]$ ]]; then
    echo "Invalid broker ID in checkpoint field $key" >&2
    return 1
  fi
  printf '%s\n' "$id"
}

broker=${KAFKA_CLUSTER_BROKER:-}
if [[ -z $broker ]]; then
  cargo build --locked --bin kafka-broker --manifest-path "$root/Cargo.toml" --target-dir "$scratch/cargo"
  broker="$scratch/cargo/debug/kafka-broker"
fi

nodes=
for id in 1 2 3; do
  endpoints[$id]="127.0.0.1:$((base_port + id - 1))"
  peer="127.0.0.1:$((base_port + id + 2))"
  nodes="${nodes:+$nodes,}{\"id\":$id,\"peer\":\"$peer\",\"advertise\":\"${endpoints[$id]}\"}"
done
for id in 1 2 3; do
  node="$scratch/node-$id"
  mkdir -p -- "$node/data"
  cat >"$node/config.json" <<JSON
{"cluster_id":"$topic","node_id":$id,"min_insync_replicas":2,"nodes":[$nodes]}
JSON
  start_node "$id"
done
bootstrap="${endpoints[1]},${endpoints[2]},${endpoints[3]}"

"$directory/run.sh" cluster-seed "$bootstrap" "$topic" "$checkpoint"
initial=$(checkpoint_node initial.leader)
kill_node "$initial"

"$directory/run.sh" cluster-failover "$bootstrap" "$topic" "$checkpoint"
leader=$(checkpoint_node failover.leader)
follower=$(checkpoint_node remaining.follower)
kill_node "$follower"

"$directory/run.sh" cluster-minority "${endpoints[$leader]}" "$topic" "$checkpoint"
start_node "$initial"
start_node "$follower"
"$directory/run.sh" cluster-rejoin "$bootstrap" "$topic" "$checkpoint"

for id in 1 2 3; do
  kill_node "$id"
done
for id in 1 2 3; do
  start_node "$id"
done
"$directory/run.sh" cluster-audit "$bootstrap" "$topic" "$checkpoint"
