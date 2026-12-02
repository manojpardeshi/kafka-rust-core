#!/usr/bin/env bash
# Run on the operator's machine. Azure commands in this script are read-only.
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}" "${VM:?}" "${PG_SERVER:?}" "${ACCOUNT:?}" "${CONTAINER:?}" "${IDENTITY:?}" "${SSH_HOST:?}"
output=${1:?supply a new evidence directory}
umask 077
mkdir "$output"
azread() { az "$@" --subscription "$SUBSCRIPTION" --only-show-errors -o json; }

vm=$(azread vm show -g "$RG" -n "$VM")
pg=$(azread postgres flexible-server show -g "$RG" -n "$PG_SERVER")
identity=$(azread identity show -g "$RG" -n "$IDENTITY")
pg_host=$(jq -er .fullyQualifiedDomainName <<< "$pg")
region=$(jq -er '.location|ascii_downcase|gsub(" "; "")' <<< "$vm")
vm_id=$(jq -er .vmId <<< "$vm")
system_oid=$(jq -er .identity.principalId <<< "$vm")
user_oid=$(jq -er .principalId <<< "$identity")
user_client=$(jq -er .clientId <<< "$identity")
jq -e --arg cid "$user_client" 'any(.identity.userAssignedIdentities[]; .clientId==$cid)' <<< "$vm" >/dev/null
jq -e --arg r "$region" '(.location|ascii_downcase|gsub(" "; ""))==$r and (.version|tostring)=="17"' <<< "$pg" >/dev/null
store=$(azread storage account show -g "$RG" -n "$ACCOUNT")
jq -e --arg r "$region" '(.location|ascii_downcase|gsub(" "; ""))==$r' <<< "$store" >/dev/null
scope="$(jq -er .id <<< "$store")/blobServices/default/containers/$CONTAINER"
# Confirm a direct container grant for each principal before sending any traffic.
roles=$(azread role assignment list --scope "$scope")
for principal in "$system_oid" "$user_oid"; do
    jq -e --arg p "$principal" --arg s "$scope" \
       'any(.[]; .principalId==$p and (.scope|ascii_downcase)==($s|ascii_downcase)
            and .roleDefinitionName=="Storage Blob Data Contributor")' <<< "$roles" >/dev/null
done

{
    printf 'utc=%s\n' "$(date -u +%FT%TZ)"
    jq -c '{location,zones,vmSize:.hardwareProfile.vmSize}' <<< "$vm"
    jq -c '{location,availabilityZone,version,sku,storage}' <<< "$pg"
    jq -c '{location,kind,sku,accessTier}' <<< "$store"
} > "$output/resources.log"

run_phase() {
    local phase=$1 client=$2 command
    local shared
    shared=$(azread storage account show -g "$RG" -n "$ACCOUNT" --query allowSharedKeyAccess) || return 1
    if [[ $shared != false ]]; then
        echo "Expected allowSharedKeyAccess=false, saw ${shared:-missing}" >&2
        return 1
    fi
    printf 'phase=%s checked_utc=%s allowSharedKeyAccess=false identity=%s\n' \
        "$phase" "$(date -u +%FT%TZ)" "${client:-system-assigned}"
    printf -v command 'bash kbr-benchmark/tests/interop/azure-region/guest.sh %q %q %q %q %q %q %q' \
        "$phase" "$client" "$vm_id" "$region" "$pg_host" "$ACCOUNT" "$CONTAINER"
    ssh -o BatchMode=yes "$SSH_HOST" "$command"
}

status=0
for phase in system user throughput; do
    client=''
    if [[ $phase == user ]]; then client=$user_client; fi
    if run_phase "$phase" "$client" 2>&1 | tee "$output/$phase.log"; then
        echo "$phase PASS" >> "$output/status"
    else
        echo "$phase FAIL" >> "$output/status"
        status=1
    fi
done
cat "$output/status"
exit "$status"
