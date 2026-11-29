#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 4 ]]; then
  echo 'Usage: package-binaries.sh SOURCE_DIR RELEASE_TAG RUST_TARGET OUTPUT_DIR' >&2
  exit 2
fi

source_dir=$(cd -- "$1" && pwd -P)
tag=$2
target=$3
mkdir -p -- "$4"
output_dir=$(cd -- "$4" && pwd -P)
cd -- "$source_dir"

version=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c '
import json
import sys

metadata = json.load(sys.stdin)
print(next(package["version"] for package in metadata["packages"]
           if package["name"] == "kafka-rust-core"))
')
if [[ $tag != "v$version" ]]; then
  printf 'Release tag %s does not match Cargo version %s\n' "$tag" "$version" >&2
  exit 1
fi

host=$(rustc -vV | sed -n 's/^host: //p')
case "$host:$target" in
  x86_64-unknown-linux-gnu:x86_64-unknown-linux-musl) platform=linux/amd64 ;;
  aarch64-unknown-linux-gnu:aarch64-unknown-linux-musl) platform=linux/arm64 ;;
  aarch64-apple-darwin:aarch64-apple-darwin) platform= ;;
  *)
    printf 'Cannot build target %s natively on %s\n' "$target" "$host" >&2
    exit 1
    ;;
esac
if [[ -n $platform ]]; then
  musl_cc=$(command -v musl-gcc || command -v "${target/-unknown-/-}-gcc")
  cargo_target=$(printf '%s' "$target" | tr '[:lower:]-' '[:upper:]_')
  export "CC_${target//-/_}=$musl_cc"
  export "CARGO_TARGET_${cargo_target}_LINKER=$musl_cc"
  export "CARGO_TARGET_${cargo_target}_RUSTFLAGS=-C target-feature=+crt-static"
fi

bundle="kbr-$tag-$target"
work=$(mktemp -d "$output_dir/.package.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
package="$work/$bundle"
mkdir "$package"

# Run from the source tree for its pinned toolchain and lockfile.
cargo build --locked --release --target "$target" --target-dir "$source_dir/target" --bin kbr --bin kafka-broker
for binary in kbr kafka-broker; do
  cp -- "$source_dir/target/$target/release/$binary" "$package/"
  "$package/$binary" --license | cmp LICENSE -
  "$package/$binary" --help
  if [[ -n $platform ]]; then
    elf=$(LC_ALL=C readelf -lW -dW "$package/$binary")
    if grep -Eq '^[[:space:]]*INTERP[[:space:]]|\(NEEDED\)' <<< "$elf"; then
      printf '%s has an ELF interpreter or a shared library dependency\n' "$binary" >&2
      exit 1
    fi
    printf 'Verified static ELF for %s\n' "$binary"
  fi
done
cp -- LICENSE "$package/"

if [[ -n $platform ]]; then
  cat LICENSE LICENSE > "$work/licenses"
  for image in ubuntu:22.04 debian:12-slim rockylinux/rockylinux:9 amazonlinux:2023; do
    printf 'Smoke testing bundled binaries on %s (%s)\n' "$image" "$platform"
    docker run --rm --network none --platform "$platform" \
      --mount "type=bind,src=$package,dst=/bundle,readonly" --entrypoint /bin/sh "$image" -ec '
        for binary in kbr kafka-broker; do
          "/bundle/$binary" --help >&2
          "/bundle/$binary" --license
        done
      ' | cmp "$work/licenses" -
  done
fi

python3 - "$package/kafka-broker" "$work" <<'PY'
import re
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

binary, scratch = sys.argv[1:]
log = Path(scratch) / "broker.log"
with log.open("wb") as output:
    broker = subprocess.Popen(
        [binary, "--listen", "127.0.0.1:0", "--advertise", "127.0.0.1:9092",
         "--data-dir", str(Path(scratch) / "broker-data")],
        stdout=output, stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and broker.poll() is None:
            ready = re.search(r"listening on 127\.0\.0\.1:(\d+), advertising", log.read_text())
            if ready:
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("local broker did not become ready")

        api_key, correlation_id = 18, 42
        request = struct.pack(">hhih", api_key, 0, correlation_id, -1)
        with socket.create_connection(("127.0.0.1", int(ready[1])), timeout=5) as sock:
            sock.sendall(struct.pack(">i", len(request)) + request)
            with sock.makefile("rb") as response:
                size, = struct.unpack(">i", response.read(4))
                if not 10 <= size <= 1024:
                    raise RuntimeError(f"unexpected ApiVersions frame length {size}")
                frame = response.read(size)

        returned_id, error, count = struct.unpack_from(">ihi", frame)
        entries = tuple(struct.iter_unpack(">hhh", frame[10:]))
        if (len(frame) != size or returned_id != correlation_id or error != 0
                or count != len(entries)
                or not any(key == api_key and first <= 0 <= last for key, first, last in entries)):
            raise RuntimeError("unexpected Kafka ApiVersions v0 response")
        print("Local Kafka ApiVersions v0 smoke check passed")
    except Exception:
        print(log.read_text(), file=sys.stderr)
        raise
    finally:
        broker.terminate()
        try:
            broker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            broker.kill()
            broker.wait()
PY

COPYFILE_DISABLE=1 tar -C "$work" -czf "$work/$bundle.tar.gz" "$bundle"
mv -- "$work/$bundle.tar.gz" "$output_dir/"
printf 'Packaged %s\n' "$output_dir/$bundle.tar.gz"
