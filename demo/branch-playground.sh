#!/usr/bin/env bash
set -euo pipefail

topic=orders
branch=incident-4521
bootstrap=127.0.0.1:9093

# Keep the bootstrap listener inside the container until the sample fork exists.
kafka-broker --diskless --listen "$bootstrap" &
broker_pid=$!
stop_bootstrap() {
  kill -TERM "$broker_pid" 2>/dev/null || true
  wait "$broker_pid" 2>/dev/null || true
}
trap stop_bootstrap EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

java -Dorg.slf4j.simpleLogger.defaultLogLevel=error interop.PlaygroundSeed "$bootstrap" "$topic"
if result=$(kbr branch create "$branch" --from prod --topic "$topic" 2>&1); then
  printf '%s\n' "$result"
elif [[ $result != "kbr: could not create branch '$branch': branch already exists" ]]; then
  printf '%s\n' "$result" >&2
  exit 1
fi

stop_bootstrap
trap - EXIT TERM INT
exec kafka-broker --diskless --listen 0.0.0.0:9092 --advertise 127.0.0.1:9092 \
  --branch-listener "$branch,0.0.0.0:19092,127.0.0.1:19092"
