#!/usr/bin/env bash
# Create a disposable, single-region benchmark environment from an operator host.
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}" "${SSH_PUBLIC_KEY:?}" "${SSH_SOURCE_IP:?}" \
  "${BENCH_COMMIT:?full benchmark SHA}"
pinned_broker_commit=5d592a49ad908dbd6d4f97505dcd88518b0eb956
if [[ -n ${BROKER_COMMIT:-} && $BROKER_COMMIT != "$pinned_broker_commit" ]]; then
  echo "This benchmark is pinned to main commit $pinned_broker_commit" >&2
  exit 2
fi
BROKER_COMMIT=$pinned_broker_commit
[[ $SSH_SOURCE_IP =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'SSH_SOURCE_IP must be an IPv4 address' >&2; exit 2; }
[[ $BENCH_COMMIT =~ ^[0-9a-f]{40}$ ]] || exit 2
[[ -f $SSH_PUBLIC_KEY ]] || exit 2
[[ $RG == kbr-* ]] || { echo 'RG must start with kbr- for teardown.sh' >&2; exit 2; }
[[ $RG =~ ^kbr-[a-zA-Z0-9-]+$ ]] || exit 2
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
git -C "$repo" fetch -q origin main
git -C "$repo" merge-base --is-ancestor "$BROKER_COMMIT" origin/main || {
  echo 'BROKER_COMMIT must be reachable from current main' >&2; exit 2;
}
git -C "$repo" merge-base --is-ancestor c83df3937b0864e6523fc1728ff951300060f293 "$BROKER_COMMIT" || {
  echo 'BROKER_COMMIT must follow the PR #17 merge commit' >&2; exit 2;
}
git -C "$repo" cat-file -e "$BROKER_COMMIT:src/catalog_tls.rs" || {
  echo 'BROKER_COMMIT must contain native PostgreSQL TLS' >&2; exit 2;
}
git -C "$repo" cat-file -e "$BENCH_COMMIT^{commit}" || exit 2
git -C "$repo" merge-base --is-ancestor "$BENCH_COMMIT" origin/main || {
  echo 'BENCH_COMMIT must be a main commit containing the merged benchmark' >&2; exit 2;
}
location=${LOCATION:-centralus}
admin=${VM_ADMIN:-kbrbench}
pg_admin=${PG_ADMIN_USER:-kbradmin}
database=${PG_DATABASE:-kbrbench}
suffix=$(openssl rand -hex 4)
vm=${VM:-kbr-vm-$suffix}
identity=${IDENTITY:-kbr-id-$suffix}
pg_server=${PG_SERVER:-kbr-pg-$suffix}
account=${ACCOUNT:-kbr$suffix}
system_container=${SYSTEM_CONTAINER:-system-$suffix}
user_container=${USER_CONTAINER:-user-$suffix}
password=${PG_ADMIN_PASSWORD:-Kbr1$(openssl rand -hex 24)}
azcli() { az "$@" --subscription "$SUBSCRIPTION" --only-show-errors -o json; }

if [[ $(az group exists -n "$RG" --subscription "$SUBSCRIPTION" -o tsv) == true ]]; then
  echo "Resource group $RG already exists; choose a fresh name" >&2
  exit 1
fi
azcli group create -n "$RG" -l "$location" --tags purpose=kbr-disposable-benchmark >/dev/null
echo "Created disposable group $RG. If provisioning fails, run teardown.sh with SUBSCRIPTION and RG." >&2
azcli identity create -g "$RG" -n "$identity" -l "$location" >/dev/null
identity_json=$(azcli identity show -g "$RG" -n "$identity")
identity_id=$(jq -er .id <<< "$identity_json")
user_oid=$(jq -er .principalId <<< "$identity_json")
user_client=$(jq -er .clientId <<< "$identity_json")

nsg="$vm-nsg"
azcli network nsg create -g "$RG" -n "$nsg" -l "$location" >/dev/null
azcli network nsg rule create --nsg-name "$nsg" -g "$RG" -n operator-ssh \
  --priority 100 --direction Inbound --access Allow --protocol Tcp \
  --source-address-prefixes "$SSH_SOURCE_IP/32" --source-port-ranges '*' \
  --destination-address-prefixes '*' --destination-port-ranges 22 >/dev/null
azcli vm create -g "$RG" -n "$vm" -l "$location" \
  --image Canonical:ubuntu-24_04-lts:server:latest \
  --size Standard_D2as_v5 --os-disk-size-gb 32 --storage-sku StandardSSD_LRS \
  --admin-username "$admin" --authentication-type ssh --ssh-key-values "$SSH_PUBLIC_KEY" \
  --assign-identity '[system]' "$identity_id" --nsg "$nsg" --nsg-rule NONE >/dev/null
vm_json=$(azcli vm show -g "$RG" -n "$vm")
system_oid=$(jq -er .identity.principalId <<< "$vm_json")
vm_ip=$(azcli vm show -g "$RG" -n "$vm" -d | jq -er .publicIps)

azcli storage account create -g "$RG" -n "$account" -l "$location" \
  --kind StorageV2 --sku Standard_LRS --access-tier Hot \
  --allow-shared-key-access false --allow-blob-public-access false >/dev/null
store_id=$(azcli storage account show -g "$RG" -n "$account" | jq -er .id)
for container in "$system_container" "$user_container"; do
  azcli storage container-rm create -g "$RG" --storage-account "$account" \
    -n "$container" --public-access off >/dev/null
done
for assignment in "$system_oid:$system_container" "$user_oid:$user_container"; do
  oid=${assignment%%:*}; container=${assignment#*:}
  azcli role assignment create --assignee-object-id "$oid" --assignee-principal-type ServicePrincipal \
    --role 'Storage Blob Data Contributor' \
    --scope "$store_id/blobServices/default/containers/$container" >/dev/null
done

azcli postgres flexible-server create -g "$RG" -n "$pg_server" -l "$location" \
  --admin-user "$pg_admin" --admin-password "$password" --version 17 \
  --sku-name Standard_B2ms --tier Burstable --storage-size 32 \
  --high-availability Disabled --public-access "$vm_ip" >/dev/null
azcli postgres flexible-server db create -g "$RG" -s "$pg_server" -d "$database" >/dev/null
azcli postgres flexible-server parameter set -g "$RG" -s "$pg_server" \
  -n track_commit_timestamp -v on >/dev/null
azcli postgres flexible-server restart -g "$RG" -n "$pg_server" >/dev/null
setting=$(azcli postgres flexible-server parameter show -g "$RG" -s "$pg_server" \
  -n track_commit_timestamp | jq -er .value)
[[ $setting == on ]] || { echo "track_commit_timestamp=$setting" >&2; exit 1; }

ssh_host="$admin@$vm_ip"
ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -i "${SSH_PRIVATE_KEY:-${SSH_PUBLIC_KEY%.pub}}")
for i in {1..40}; do
  if ssh "${ssh_opts[@]}" "$ssh_host" true 2>/dev/null; then break; fi
  sleep 15
done
ssh "${ssh_opts[@]}" "$ssh_host" 'sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq git curl jq ca-certificates postgresql-client python3-venv python3-pip openjdk-21-jdk maven build-essential pkg-config libssl-dev && curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.97.0'
printf -v setup 'set -euo pipefail; git clone https://github.com/manojpardeshi/kbr.git "$HOME/kbr-broker-src"; git -C "$HOME/kbr-broker-src" checkout %q; git clone https://github.com/manojpardeshi/kbr.git "$HOME/kbr-benchmark"; git -C "$HOME/kbr-benchmark" checkout %q; cd "$HOME/kbr-broker-src"; "$HOME/.cargo/bin/cargo" build --release --locked --bins; mkdir -p "$HOME/kbr-bin"; cp target/release/kafka-broker target/release/kbr "$HOME/kbr-bin/"; (cd "$HOME/kbr-bin" && sha256sum kafka-broker kbr > SHA256SUMS); python3 -m venv "$HOME/kbr-venv"; "$HOME/kbr-venv/bin/pip" install --disable-pip-version-check "confluent-kafka==2.16.2" "psycopg[binary]==3.2.12" "azure-identity==1.27.1" "azure-storage-blob==12.31.1"' "$BROKER_COMMIT" "$BENCH_COMMIT"
ssh "${ssh_opts[@]}" "$ssh_host" "bash -lc $(printf %q "$setup")"
ssh "${ssh_opts[@]}" "$ssh_host" \
  "\"\$HOME/kbr-venv/bin/python\" \"\$HOME/kbr-benchmark/tests/interop/azure-region/identity-check.py\" $(printf '%q ' "$account" "$system_container" "$user_container" "$user_client")"
printf 'KBR_DB_USER=%q\nKBR_DB_NAME=%q\nKBR_DB_PASSWORD=%q\nKBR_BROKER_COMMIT=%q\nKBR_BENCH_COMMIT=%q\n' \
  "$pg_admin" "$database" "$password" "$BROKER_COMMIT" "$BENCH_COMMIT" |
  ssh "${ssh_opts[@]}" "$ssh_host" 'umask 077; cat > "$HOME/.kbr-region.env"'

if [[ -n ${PROVISION_ENV_FILE:-} ]]; then
  umask 077
  {
    printf 'SUBSCRIPTION=%q\nRG=%q\nVM=%q\nPG_SERVER=%q\nACCOUNT=%q\n' \
      "$SUBSCRIPTION" "$RG" "$vm" "$pg_server" "$account"
    printf 'SYSTEM_CONTAINER=%q\nUSER_CONTAINER=%q\nIDENTITY=%q\nSSH_HOST=%q\n' \
      "$system_container" "$user_container" "$identity" "$ssh_host"
    printf 'BROKER_COMMIT=%q\nBENCH_COMMIT=%q\n' "$BROKER_COMMIT" "$BENCH_COMMIT"
  } > "$PROVISION_ENV_FILE"
fi
printf 'Ready: group=%s vm=%s postgres=%s account=%s system_container=%s user_container=%s track_commit_timestamp=%s\n' \
  "$RG" "$vm" "$pg_server" "$account" "$system_container" "$user_container" "$setting"
