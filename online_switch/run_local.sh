#!/usr/bin/env bash
# Run the online-switch acceptance and pytest suite against two local PostgreSQL
# processes.  This is the no-Docker fallback used in the development sandbox;
# the supported container topology is docker-compose.yml.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${POOL_SWITCH_LOCAL_ROOT:-$HOME/pool-switch-local}"
PG_BIN="${PG_BIN:-/usr/lib/postgresql/15/bin}"
OLD_PORT="${OLD_PORT:-55452}"
NEW_PORT="${NEW_PORT:-55453}"
OLD_LABEL="${OLD_LABEL:-pg-old}"
NEW_LABEL="${NEW_LABEL:-pg-new}"
RUN_STAMP="$(date +%Y%m%d-%H%M%S)"
EVIDENCE_DIR="${EVIDENCE_DIR:-$HERE/evidence/local-$RUN_STAMP}"

mkdir -p "$ROOT" "$EVIDENCE_DIR"

ensure_cluster() {
  local name="$1" port="$2" label="$3"
  local data="$ROOT/$name/data" run="$ROOT/$name/run" log="$ROOT/$name/server.log"
  mkdir -p "$data" "$run"

  if "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$port" -U postgres >/dev/null 2>&1; then
    echo "PostgreSQL $name already ready on port $port"
  else
    if [[ ! -s "$data/PG_VERSION" ]]; then
      echo "Initializing $name data directory at $data"
      "$PG_BIN/initdb" -D "$data" -U postgres --auth=trust --locale=C --encoding=UTF8 \
        >"$ROOT/$name/initdb.log" 2>&1
    fi

    echo "Starting PostgreSQL $name ($label) on port $port"
    "$PG_BIN/pg_ctl" -D "$data" \
      -o "-p $port -k $run -c cluster_name=$label -c listen_addresses=127.0.0.1" \
      -l "$log" start

    for _ in $(seq 1 60); do
      if "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$port" -U postgres >/dev/null 2>&1; then
        break
      fi
      sleep 0.25
    done
    "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$port" -U postgres
  fi

  "$PG_BIN/psql" -h 127.0.0.1 -p "$port" -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -f "$HERE/postgres-init/01_readonly_business.sql" >/dev/null
}

ensure_cluster old "$OLD_PORT" "$OLD_LABEL"
ensure_cluster new "$NEW_PORT" "$NEW_LABEL"

OLD_DSN="postgresql://postgres@127.0.0.1:$OLD_PORT/postgres"
NEW_DSN="postgresql://postgres@127.0.0.1:$NEW_PORT/postgres"

# Allow a sandbox-local wheel target containing psycopg/pytest to be used.
PYTHON_PATH_PARTS=(
  "$HERE"
  "$HERE/../psycopg_pool"
  "$HOME/lab/pylibs"
)
if [[ -n "${PYTHONPATH:-}" ]]; then
  PYTHON_PATH_PARTS+=("$PYTHONPATH")
fi
export PYTHONPATH="$(IFS=:; echo "${PYTHON_PATH_PARTS[*]}")"

echo "Running acceptance client; evidence: $EVIDENCE_DIR"
python3 "$HERE/acceptance_client.py" \
  --old-dsn "$OLD_DSN" \
  --new-dsn "$NEW_DSN" \
  --output-dir "$EVIDENCE_DIR" \
  --threads "${LOAD_THREADS:-4}" \
  --pre-switch "${PRE_SWITCH:-3}" \
  --post-switch "${POST_SWITCH:-6}" \
  --fence-hold "${FENCE_HOLD:-0.25}"

echo "Running pytest target-switch suite"
POOL_SWITCH_OLD_DSN="$OLD_DSN" \
POOL_SWITCH_NEW_DSN="$NEW_DSN" \
POOL_SWITCH_OLD_LABEL="$OLD_LABEL" \
POOL_SWITCH_NEW_LABEL="$NEW_LABEL" \
  python3 -m pytest "$HERE/test_target_switch.py" -q -p no:cacheprovider \
  | tee "$EVIDENCE_DIR/pytest.log"

echo "All local checks passed. Evidence: $EVIDENCE_DIR"
