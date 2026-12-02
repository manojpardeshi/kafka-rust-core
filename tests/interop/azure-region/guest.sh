#!/usr/bin/env bash
# Invoked over SSH by run.sh. The database relay and broker bind only to loopback.
set -euo pipefail
phase=$1 client=$2 vm_id=$3 region=$4 pg_host=$5 account=$6 container=$7
case "$phase" in system|user|throughput) ;; *) exit 2 ;; esac
[[ $pg_host =~ ^[a-zA-Z0-9-]+\.postgres\.database\.azure\.com$ ]]
meta=$(curl --fail --silent --show-error --noproxy '*' --max-time 5 -H 'Metadata: true' \
    'http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01')
jq -e --arg vm "$vm_id" --arg r "$region" '.vmId==$vm and .location==$r' <<< "$meta" >/dev/null
cd "$HOME/kbr-benchmark"
broker_src="$HOME/kbr-broker-src"
broker="$HOME/kbr-bin/kafka-broker"
broker_commit=886653d117501a6b0f095c9e5d967a17a2d6569f
test "$(git -C "$broker_src" rev-parse HEAD)" = "$broker_commit"
(cd "$HOME/kbr-bin" && sha256sum -c SHA256SUMS)
printf 'region=%s broker_commit=%s probe_commit=%s\n' "$region" "$broker_commit" "$(git rev-parse HEAD)"
sha256sum "$broker"
set -a
source "$HOME/.kbr-region.env"
set +a
: "${KBR_DB_USER:?}" "${KBR_DB_PASSWORD:?}" "${KBR_DB_NAME:?}"
unset KAFKA_AZURE_USE_EMULATOR KAFKA_AZURE_ACCESS_KEY KAFKA_AZURE_CLIENT_ID PYTHONOPTIMIZE
export KAFKA_AZURE_AUTH=managed-identity KAFKA_AZURE_ACCOUNT="$account" KAFKA_AZURE_CONTAINER="$container"
export KAFKA_AZURE_ENDPOINT="https://$account.blob.core.windows.net"
if [[ $phase == user ]]; then export KAFKA_AZURE_CLIENT_ID="${client:?}"; fi

tmp=$(mktemp -d)
relay=''
cleanup() {
    if [[ -n $relay ]]; then kill "$relay" 2>/dev/null || true; wait "$relay" 2>/dev/null || true; fi
    rm -rf -- "$tmp"
}
trap cleanup EXIT
cat > "$tmp/pgsql.conf" <<EOF
foreground = yes
pid =
[pg]
client = yes
accept = 127.0.0.1:15432
connect = $pg_host:5432
protocol = pgsql
verifyChain = yes
checkHost = $pg_host
sni = $pg_host
CAfile = /etc/ssl/certs/ca-certificates.crt
EOF
stunnel4 "$tmp/pgsql.conf" > "$tmp/relay.log" 2>&1 &
relay=$!
export PGHOST=127.0.0.1 PGPORT=15432 PGDATABASE="$KBR_DB_NAME" PGUSER="$KBR_DB_USER" PGPASSWORD="$KBR_DB_PASSWORD" PGSSLMODE=disable
for i in {1..25}; do
    kill -0 "$relay"
    if pg_isready -q -t 1; then break; fi
    sleep .2
done
kill -0 "$relay"
# Validate TLS on the actual server session behind the local relay.
test "$(psql -XAtqw -c 'SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()')" = t
psql -XAtqw -c "SELECT version(), current_setting('track_commit_timestamp')"
python="$HOME/kbr-venv/bin/python"
KAFKA_POSTGRES_URL=$("$python" - <<'PY'
import os
from psycopg.conninfo import make_conninfo
print(make_conninfo(host="127.0.0.1", port=15432, dbname=os.environ["PGDATABASE"],
                    user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"], sslmode="disable"))
PY
)
export KAFKA_POSTGRES_URL
if [[ $phase == throughput ]]; then
    "$python" tests/interop/produce-batched.py --broker "$broker" --records 16384 --record-bytes 1024 --repeats 3
else
    "$python" "$broker_src/tests/interop/security.py" --broker "$broker"
fi
