#!/usr/bin/env bash
set -euo pipefail

directory=$(cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/kafka-interop.XXXXXX")
name="kafka-interop-${scratch##*.}"
topic="reference-${scratch##*.}"
port=${KAFKA_REFERENCE_PORT:-19092}
image=apache/kafka:4.4.0
checkpoint="$scratch/checkpoint.properties"
export KAFKA_INTEROP_BUILD_DIR="$scratch/target"
container=

cleanup() {
  local status=$?
  if [[ -n $container ]]; then
    if (( status != 0 )); then
      docker logs --tail 100 "$container" >&2 || true
    fi
    docker rm -f "$container" >/dev/null || true
  fi
  rm -rf -- "$scratch"
}
trap cleanup EXIT

ready() {
  local attempt
  for ((attempt = 0; attempt < 45; attempt++)); do
    if docker exec "$container" /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server "127.0.0.1:$port" >/dev/null 2>&1; then
      return
    fi
    if [[ $(docker inspect --format '{{.State.Running}}' "$container") != true ]]; then
      echo "Reference broker exited before it became ready" >&2
      return 1
    fi
    sleep 1
  done
  echo "Reference broker did not become ready" >&2
  return 1
}

check_segments() {
  local partition files count
  for partition in 0 1; do
    files=$(docker exec "$container" ls "/var/lib/kafka/data/$topic-$partition")
    count=$(printf '%s\n' "$files" | awk '/^[0-9]+\.log$/ { count++ } END { print count + 0 }')
    echo "SEGMENTS $topic-$partition $count"
    if (( count < 2 )); then
      echo "Expected segment rollover for $topic-$partition" >&2
      return 1
    fi
  done
}

container=$(docker run -d --name "$name" -p "127.0.0.1:$port:$port" \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e "KAFKA_LISTENERS=PLAINTEXT://:$port,CONTROLLER://:9093" \
  -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$port" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
  -e KAFKA_LOG_SEGMENT_BYTES=1048576 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  "$image")
docker image inspect "$image" --format 'REFERENCE {{index .RepoDigests 0}} {{.Os}}/{{.Architecture}}'
ready
"$directory/run.sh" write "127.0.0.1:$port" "$topic" "$checkpoint"
check_segments

docker kill --signal KILL "$container" >/dev/null
exit_code=$(docker wait "$container")
echo "KILL reference exit=$exit_code"
if [[ $exit_code != 137 ]]; then
  exit 1
fi
docker start "$container" >/dev/null
echo "RESTART same reference container and data directory"
ready
check_segments
"$directory/run.sh" verify "127.0.0.1:$port" "$topic" "$checkpoint"
