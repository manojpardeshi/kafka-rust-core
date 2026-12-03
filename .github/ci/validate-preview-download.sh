#!/usr/bin/env bash
# Run on a native Linux Docker host with Maven and Java 21.
set -euo pipefail
case ${1:?usage: validate-preview-download.sh debian12|ubi9|ubuntu2204} in
  debian12) image=debian:12-slim; os=debian; major=12 ;;
  ubi9) image=registry.access.redhat.com/ubi9/ubi:latest; os=rhel; major=9 ;;
  ubuntu2204) image=ubuntu:22.04; os=ubuntu; major=22.04 ;;
  *) exit 2 ;;
esac
arch=$(uname -m)
case "$arch" in x86_64|aarch64) ;; *) exit 2 ;; esac
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
tag=v0.3.0-preview
bundle=kbr-$tag-$arch-unknown-linux-musl
url=https://github.com/manojpardeshi/kbr/releases/download/$tag
project=kbr-release-${work##*.}
project=${project,,}
root_broker=$project-parent
child_broker=$project-child
compose=(docker compose -p "$project" -f "$root/tests/interop/diskless.compose.yml")
cleanup() {
  status=$?
  if ((status)); then
    for name in "$root_broker" "$child_broker"; do docker logs --tail 25 "$name" 2>/dev/null || true; done
  fi
  docker rm -f "$root_broker" "$child_broker" >/dev/null 2>&1 || true
  "${compose[@]}" down -v
  rm -rf -- "$work"
}
trap cleanup EXIT
cd "$work"
curl --fail --silent --show-error --location --retry 3 "$url/SHA256SUMS" -o SHA256SUMS
curl --fail --silent --show-error --location --retry 3 "$url/$bundle.tar.gz" -o "$bundle.tar.gz"
# Require exactly one manifest entry for this download before extraction.
awk -v file="$bundle.tar.gz" '$2 == file { print; n++ } END { if (n != 1) exit 1 }' SHA256SUMS > selected.sum
sha256sum -c selected.sum
cat selected.sum
tar -xzf "$bundle.tar.gz"
docker pull "$image"
image_id=$(docker image inspect --format '{{.Id}}' "$image")
docker image inspect --format '{{index .RepoDigests 0}} arch={{.Architecture}}' "$image_id"
docker run --rm "$image_id" /bin/sh -ec '
  . /etc/os-release
  echo "$PRETTY_NAME; kernel $(uname -r); $(uname -m)"
  test "$ID" = "$1"
  test "$(uname -m)" = "$3"
  case "$VERSION_ID" in "$2"|"$2".*) ;; *) exit 1 ;; esac
' sh "$os" "$major" "$arch"
opts=(--network host --user 10001:10001 -v "$work/$bundle:/bundle:ro"
  -e KAFKA_POSTGRES_URL=postgresql://kafka:kafka-test@127.0.0.1:25432/kafka_slice?sslmode=disable
  -e KAFKA_AZURE_USE_EMULATOR=true -e KAFKA_AZURE_ENDPOINT=http://127.0.0.1:21000/devstoreaccount1
  -e KAFKA_AZURE_CONTAINER=kafka-slice)
for binary in kafka-broker kbr; do
  docker run --rm "${opts[@]}" "$image_id" "/bundle/$binary" --license | cmp "$root/LICENSE" -
done
"${compose[@]}" up -d --wait postgres azurite
start() {
  local name=$1 branch=$2 endpoint="127.0.0.1:$3"
  docker run -d --name "$name" "${opts[@]}" "$image_id" /bundle/kafka-broker \
    --diskless --branch "$branch" --listen "$endpoint" --advertise "$endpoint" >/dev/null
  for ((i=0; i<120; i++)); do
    if docker logs "$name" 2>&1 | grep -F "advertising $endpoint" >/dev/null; then return; fi
    [[ $(docker inspect -f '{{.State.Running}}' "$name") == true ]] || return 1
    sleep .25
  done
  return 1
}
client() { "$root/tests/interop/run.sh" "$1" "$2" orders "$work/checkpoint"; }
endpoints=127.0.0.1:29092,127.0.0.1:29093
start "$root_broker" prod 29092
client branch-seed 127.0.0.1:29092
docker run --rm "${opts[@]}" "$image_id" /bundle/kbr branch create fork --from prod --topic orders
start "$child_broker" fork 29093
client branch-diverge "$endpoints"
docker kill --signal KILL "$root_broker" "$child_broker" >/dev/null
for name in "$root_broker" "$child_broker"; do
  test "$(docker wait "$name")" = 137
  docker rm "$name" >/dev/null
done
start "$root_broker" prod 29092
start "$child_broker" fork 29093
client branch-audit "$endpoints"
echo "PASS $tag $image $arch published binaries, fork, divergent offsets and crash restart"
