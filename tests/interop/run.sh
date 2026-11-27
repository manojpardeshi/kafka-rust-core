#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 || ( $1 != write && $1 != verify ) ]]; then
  echo "Usage: $0 {write|verify} HOST:PORT TOPIC CHECKPOINT" >&2
  exit 2
fi

if [[ -z ${JAVA_HOME:-} && -x /usr/libexec/java_home ]]; then
  JAVA_HOME=$(/usr/libexec/java_home -v 21)
  export JAVA_HOME
fi
if [[ -n ${JAVA_HOME:-} ]]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi

directory=$(cd -- "$(dirname -- "$0")" && pwd)
checkpoint=$4
if [[ $checkpoint != /* ]]; then
  checkpoint="$PWD/$checkpoint"
fi
exec mvn -q -B -f "$directory/pom.xml" \
  "-Dinterop.build.directory=${KAFKA_INTEROP_BUILD_DIR:-$directory/target}" \
  "-Dinterop.phase=$1" "-Dinterop.bootstrap=$2" \
  "-Dinterop.topic=$3" "-Dinterop.checkpoint=$checkpoint" compile exec:exec
