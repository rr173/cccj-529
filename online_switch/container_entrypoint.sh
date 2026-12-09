#!/bin/sh
# Container entrypoint for the pool target-switch acceptance client.
set -eu

STAMP="$(date +%Y%m%d-%H%M%S)"
OUTPUT_DIR="${OUTPUT_DIR:-/evidence/run-$STAMP}"

echo "Starting pool target-switch acceptance; evidence: $OUTPUT_DIR"
exec python /app/lab/acceptance_client.py \
  --old-dsn "${OLD_DSN}" \
  --new-dsn "${NEW_DSN}" \
  --output-dir "$OUTPUT_DIR" \
  --threads "${LOAD_THREADS:-8}" \
  --pre-switch "${PRE_SWITCH:-4}" \
  --post-switch "${POST_SWITCH:-8}" \
  --fence-hold "${FENCE_HOLD:-0.6}" \
  --request-timeout "${REQUEST_TIMEOUT:-15}"
