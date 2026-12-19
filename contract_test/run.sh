#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
URL_FILE="$(mktemp)"

cleanup() {
  if [[ -n "${SERVER_PID:-}" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -f "$URL_FILE"
}
trap cleanup EXIT

python3 "$ROOT/contract_test/mock_burst_server.py" >"$URL_FILE" &
SERVER_PID=$!

for _ in $(seq 1 50); do
  if grep -q "^READY " "$URL_FILE" 2>/dev/null; then
    break
  fi
  sleep 0.05
done

MOCK_BURST_URL="$(awk '/^READY /{print $2; exit}' "$URL_FILE")"
if [[ -z "$MOCK_BURST_URL" ]]; then
  echo "ERROR: mock Burst server failed to start" >&2
  exit 1
fi
export MOCK_BURST_URL

echo "Running shared SDK contract tests against $MOCK_BURST_URL"
PYTHONPATH="$ROOT/python/src" python3 "$ROOT/contract_test/test_python_sdk.py"
node "$ROOT/contract_test/test_ts_sdk.mjs"
