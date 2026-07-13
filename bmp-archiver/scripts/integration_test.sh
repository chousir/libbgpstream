#!/usr/bin/env bash
# End-to-end offline test (req 8): brings up mocks + archiver in Docker, lets it
# capture for a while, gracefully stops it (proving flush/finalize), then verifies
# every produced file. Nothing touches the public internet.
#
#   scripts/integration_test.sh [--seconds N] [--bgpkit] [--framing raw_bmp|openbmp]
#
# --bgpkit also builds and runs the Rust BGPKit verifier (needs crates.io at build).
set -euo pipefail

cd "$(dirname "$0")/.."

SECONDS_RUN=25
RUN_BGPKIT=0
FRAMING=raw_bmp
while [[ $# -gt 0 ]]; do
  case "$1" in
    --seconds) SECONDS_RUN="$2"; shift 2 ;;
    --bgpkit)  RUN_BGPKIT=1; shift ;;
    --framing) FRAMING="$2"; shift 2 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

DC="docker compose -f docker-compose.test.yml"

# Run the container as the host user so the entrypoint chowns ./out back to us
# (this is exactly the bind-mount permission fix under test -- note: NO chmod 777).
export PUID="$(id -u)" PGID="$(id -g)"

cleanup() { echo "--- tearing down ---"; $DC down -v --remove-orphans || true; }
trap cleanup EXIT

echo "--- preparing output dir (root-owned to prove the entrypoint fixes perms) ---"
rm -rf out && mkdir -p out   # intentionally NOT chmod 777

echo "--- building archiver image (tagged bmp-archiver:latest, used by all services) ---"
docker build -t bmp-archiver:latest .

echo "--- starting redpanda + mocks + archiver (framing=$FRAMING) ---"
export MOCK_KAFKA_FRAMING="$FRAMING"
# route RouteViews per-router from the OpenBMP header when testing that framing
[[ "$FRAMING" == "openbmp" ]] && export BMP_RV_NODE_FROM="openbmp"
$DC up -d redpanda mock-ris
$DC up -d --no-deps mock-prod
$DC up -d archiver

echo "--- capturing for ${SECONDS_RUN}s ---"
sleep "$SECONDS_RUN"

echo "--- archiver stats before shutdown ---"
$DC logs --tail=5 archiver || true

echo "--- gracefully stopping archiver (SIGTERM -> flush/finalize) ---"
$DC stop -t 30 archiver mock-prod mock-ris

echo
echo "=== produced files ==="
ls -la out/ | head -6 || true
echo "total files: $(ls out/ | wc -l)"
echo "no .part files remain:"; ! ls out/*.part >/dev/null 2>&1 && echo "  confirmed" || { echo "  FAIL: .part left"; exit 1; }

echo "bind-mount permission fix (task 2): files owned by host uid $PUID?"
owner="$(stat -c '%u' "$(ls -1 out/*.bz2 2>/dev/null | head -1)" 2>/dev/null || echo '?')"
if [[ "$owner" == "$PUID" ]]; then echo "  confirmed (owner uid=$owner)"; \
  else echo "  FAIL: files owned by uid=$owner, expected $PUID"; exit 1; fi

echo
echo "=== structural verification ==="
$DC --profile verify run --rm structural-verify /data

if [[ "$RUN_BGPKIT" == "1" ]]; then
  echo
  echo "=== BGPKit verification ==="
  $DC --profile verify build bgpkit-verify
  $DC --profile verify run --rm bgpkit-verify /data
fi

echo
echo "ALL CHECKS PASSED"
