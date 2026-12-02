#!/usr/bin/env bash
# Provision, run and tear down within this one invocation, including on failure.
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}" "${EVIDENCE_DIR:?}"
[[ ! -e $EVIDENCE_DIR ]] || { echo 'EVIDENCE_DIR must be new' >&2; exit 2; }
mkdir -m 700 "$EVIDENCE_DIR"
envfile=$(mktemp)
chmod 600 "$envfile"
cleanup() {
  status=$?
  trap - EXIT INT TERM
  exists=$(az group exists --subscription "$SUBSCRIPTION" --name "$RG" -o tsv) || {
    echo "Could not verify resource group $RG during cleanup" >&2
    status=1
    exists=unknown
  }
  if [[ $exists == true ]]; then
    if ! tests/interop/azure-region/teardown.sh > "$EVIDENCE_DIR/teardown.log" 2>&1; then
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
PROVISION_ENV_FILE=$envfile tests/interop/azure-region/provision.sh \
  > "$EVIDENCE_DIR/provision.log" 2>&1
set -a
source "$envfile"
set +a
tests/interop/azure-region/run.sh "$EVIDENCE_DIR/results"
