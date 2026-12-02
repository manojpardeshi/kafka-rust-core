#!/usr/bin/env bash
# Provision, run and tear down within this one invocation, including on failure.
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}" "${EVIDENCE_DIR:?}"
script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
[[ ! -e $EVIDENCE_DIR ]] || { echo 'EVIDENCE_DIR must be new' >&2; exit 2; }
mkdir -m 700 "$EVIDENCE_DIR"
EVIDENCE_DIR=$(cd "$EVIDENCE_DIR" && pwd)
envfile=$(mktemp)
chmod 600 "$envfile"
cleanup() {
  status=$?
  trap - EXIT INT TERM
  exists=unknown
  for attempt in 1 2 3; do
    if exists=$(az group exists --subscription "$SUBSCRIPTION" --name "$RG" -o tsv); then
      break
    fi
    exists=unknown
    sleep 5
  done
  if [[ $exists != false ]]; then
    if ! "$script_dir/teardown.sh" > "$EVIDENCE_DIR/teardown.log" 2>&1; then
      cat "$EVIDENCE_DIR/teardown.log" >&2
      status=1
    fi
  fi
  rm -f "$envfile"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
PROVISION_ENV_FILE=$envfile "$script_dir/provision.sh" \
  > "$EVIDENCE_DIR/provision.log" 2>&1
set -a
source "$envfile"
set +a
"$script_dir/run.sh" "$EVIDENCE_DIR/results"
