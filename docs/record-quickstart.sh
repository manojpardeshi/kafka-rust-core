#!/usr/bin/env bash
# Run on Linux with Docker Compose, asciinema, agg, and util-linux script.
set -euo pipefail

if (( $# > 2 )); then
  printf 'Usage: %s [output.gif] [output.cast]\n' "$0" >&2
  exit 2
fi

repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
gif="$(realpath -m -- "${1:-$repo/docs/assets/quickstart.gif}")"
cast_output=""
if (( $# == 2 )); then
  cast_output="$(realpath -m -- "$2")"
fi

work="$(mktemp -d)"
cd "$repo"
unset COMPOSE_PATH_SEPARATOR COMPOSE_PROFILES COMPOSE_ENV_FILES
export COMPOSE_FILE="$repo/compose.yaml" COMPOSE_DISABLE_ENV_FILE=1
export COMPOSE_PROJECT_NAME="quickstart-${work##*.}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME,,}"
export COMPOSE_ANSI=never
export TERM=xterm-256color SHELL=/bin/bash
export QUICKSTART_CAST="$work/quickstart.cast"
export QUICKSTART_STATUS="$work/exit-code"
export QUICKSTART_SCRIPT="$work/launch.sh"

cleanup() {
  docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  rm -rf -- "$work"
}
trap cleanup EXIT

cat > "$QUICKSTART_SCRIPT" <<'RUN'
#!/usr/bin/env bash
PS4='$ '
set -x
docker compose --progress quiet up --build --exit-code-from demo --attach demo
{ status=$?; set +x; } 2>/dev/null
printf '%s\n' "$status" > "$QUICKSTART_STATUS"
exit "$status"
RUN

script --quiet --return --command '
  stty cols 86 rows 24
  exec asciinema rec --quiet --command '\''bash "$QUICKSTART_SCRIPT"'\'' "$QUICKSTART_CAST"
' /dev/null </dev/null

if [[ "$(cat "$QUICKSTART_STATUS")" != 0 ]]; then
  printf 'Compose quickstart failed.\n' >&2
  exit 1
fi

agg --cols 86 --rows 24 --theme github-dark --font-family "DejaVu Sans Mono" \
  --font-size 16 --line-height 1.28 --idle-time-limit 1.8 \
  --fps-cap 16 --last-frame-duration 4 "$QUICKSTART_CAST" "$work/quickstart.gif"
mkdir -p -- "$(dirname -- "$gif")"
mv -- "$work/quickstart.gif" "$gif"
if [[ -n "$cast_output" ]]; then
  mkdir -p -- "$(dirname -- "$cast_output")"
  mv -- "$QUICKSTART_CAST" "$cast_output"
fi
