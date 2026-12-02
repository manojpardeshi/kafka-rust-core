#!/usr/bin/env bash
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}"
[[ $RG == kbr-* ]] || { echo 'Refusing to delete a group without the kbr- prefix' >&2; exit 2; }
az group delete --subscription "$SUBSCRIPTION" --name "$RG" --yes --only-show-errors
[[ $(az group exists --subscription "$SUBSCRIPTION" --name "$RG" -o tsv) == false ]]
printf 'Deleted resource group %s\n' "$RG"
