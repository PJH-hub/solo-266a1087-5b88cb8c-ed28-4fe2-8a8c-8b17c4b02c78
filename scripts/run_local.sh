#!/usr/bin/env bash
# Start the origin and cache API directly on the host (no Docker needed).
# Requires: python3 with aiohttp installed (pip install -r requirements.txt).
#
# Usage: bash scripts/run_local.sh
# Stop with Ctrl-C (or kill the PIDs printed at startup).

set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONIOENCODING=utf-8

ORIGIN_PORT="${ORIGIN_PORT:-8081}"
CACHE_PORT="${CACHE_PORT:-8080}"

cleanup() {
  kill "${ORIGIN_PID:-}" "${CACHE_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

python3 -m app.origin_server --host 127.0.0.1 --port "$ORIGIN_PORT" \
  --clip-size "${ORIGIN_CLIP_SIZE:-1048576}" &
ORIGIN_PID=$!

python3 -m app.cache_api --host 127.0.0.1 --port "$CACHE_PORT" \
  --origin "http://127.0.0.1:${ORIGIN_PORT}" &
CACHE_PID=$!

echo "origin  http://127.0.0.1:${ORIGIN_PORT}  (pid ${ORIGIN_PID})"
echo "cache   http://127.0.0.1:${CACHE_PORT}  (pid ${CACHE_PID})"
echo "example: python3 examples/api_example.py --origin http://127.0.0.1:${ORIGIN_PORT} --cache http://127.0.0.1:${CACHE_PORT}"
echo "concur:  python3 examples/concurrency_example.py --origin http://127.0.0.1:${ORIGIN_PORT} --cache http://127.0.0.1:${CACHE_PORT}"
echo "curl:    bash examples/curl_walkthrough.sh"
wait -n "$ORIGIN_PID" "$CACHE_PID"
