#!/usr/bin/env bash
# Start the stock Hello World SK from compose.yaml in the order it needs, then
# (optionally) the bridge. Works with podman or docker.
#
#   scripts/kit-up.sh              # kit only
#   scripts/kit-up.sh --bridge     # kit + nominal-bridge streaming to Nominal (needs .env)
#   scripts/kit-up.sh --down       # stop everything
#
# With the kit running, try the bridge without sending anything:
#   podman compose run --rm --no-deps nominal-bridge run --dry-run --duration 60
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v podman >/dev/null && podman info >/dev/null 2>&1; then
  tool=podman
elif command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  tool=docker
else
  echo "Neither podman nor docker is reachable. On a Mac run: podman machine start" >&2
  exit 1
fi
compose() { "$tool" compose "$@"; }

if [[ "${1:-}" == "--down" ]]; then
  compose down
  exit 0
fi

# The kit reads NAMESPACE_UUID / MISSION_NAME from .env; create it with defaults if missing.
[[ -f .env ]] || printf 'NAMESPACE_UUID=507e1ce1-1111-4444-8888-507e1ce11111\nMISSION_NAME=mission\n' > .env

wait_for() {  # wait_for <description> <command...>
  local what="$1"; shift
  for _ in $(seq 1 90); do "$@" >/dev/null 2>&1 && return 0; sleep 2; done
  echo "timed out waiting for $what" >&2; exit 1
}
running() { "$tool" ps --format '{{.Names}} {{.Status}}' | grep -q "^$1 Up"; }
healthy() { "$tool" ps --format '{{.Names}} {{.Status}}' | grep -q "^$1 Up.*healthy"; }

echo "1/4 flight dynamics + message router"
compose up -d --force-recreate supercell-jsbsim-bandit supercell-jsbsim-bandit-2 \
  supercell-jsbsim-ownship sleet
wait_for "sleet" running sleet

echo "2/4 environment sim"
compose up -d --no-deps supercell
compose up --no-start --no-deps couloir
vol="$("$tool" volume ls --format '{{.Name}}' | grep backend-sockets | head -1)"
"$tool" run --rm -v "$vol:/sockets" docker.io/library/busybox chmod 0777 /sockets

echo "3/4 sensors"
compose up -d --no-deps couloir squall-rf squall-optical
wait_for "couloir" healthy couloir

echo "4/4 adapters + skills"
compose up -d --no-deps squall-rf-oms-adapter squall-ir-oms-adapter \
  ir-search-and-track-skill rf-fm-demod-skill
wait_for "rf-fm-demod skill" sh -c "$tool logs rf-fm-demod-skill 2>&1 | grep -q 'Received first IQ frame'"

if [[ "${1:-}" == "--bridge" ]]; then
  echo "starting nominal-bridge"
  compose up -d --no-deps --build nominal-bridge
  echo "follow it with: $tool logs -f nominal-bridge"
fi
"$tool" ps --format '{{.Names}}\t{{.Status}}'
echo "kit is up"
