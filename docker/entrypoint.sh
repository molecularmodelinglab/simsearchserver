#!/usr/bin/env bash
#
# Starts one index server per local library in the service config, waits for
# each to answer, then starts the query service.

set -euo pipefail

CONFIG=${SIMSEARCH_API_CONFIG:-/config/service.yaml}
INDEX_ROOT=${INDEX_ROOT:-/indexes}
# Flags for every index server, unless INDEX_ARGS_<library name> overrides them.
DEFAULT_ARGS=${INDEX_ARGS---no-warm}
# Warming a large index can take minutes; how long to wait before giving up.
START_TIMEOUT=${INDEX_START_TIMEOUT:-1800}
API_PORT=${API_PORT:-8000}

log() { echo "[smallsa] $*"; }

stop_all() {
  trap - EXIT TERM INT
  local running
  running=$(jobs -pr)
  if [[ -n $running ]]; then
    kill $running 2>/dev/null || true
    wait 2>/dev/null || true
  fi
}
trap stop_all EXIT
trap 'log "stopping"; exit 0' TERM INT

if [[ ! -f $CONFIG ]]; then
  log "no service config at $CONFIG; mount one there (see compose.yaml)"
  exit 1
fi

# "name port" for every library served from this container. A library whose
# url points at another host is someone else's to run, so it is skipped.
mapfile -t LIBRARIES < <(python - "$CONFIG" <<'EOF'
import sys
from urllib.parse import urlsplit

import yaml

for library in yaml.safe_load(open(sys.argv[1]))["libraries"]:
    url = urlsplit(library["url"])
    if url.hostname in ("127.0.0.1", "localhost"):
        print(library["name"], url.port or 80)
EOF
)

if [[ ${#LIBRARIES[@]} -eq 0 ]]; then
  log "the config names no library at 127.0.0.1 or localhost to serve"
  exit 1
fi

for entry in "${LIBRARIES[@]}"; do
  read -r name port <<<"$entry"
  directory="$INDEX_ROOT/$name"

  if [[ ! -d $directory ]]; then
    log "no index for $name at $directory; the index directory must be named after the library"
    exit 1
  fi

  # Library names may hold characters a variable name cannot.
  override="INDEX_ARGS_${name//[^A-Za-z0-9_]/_}"
  if [[ -v $override ]]; then
    args=${!override}
  else
    args=$DEFAULT_ARGS
  fi

  log "starting $name on port $port ${args:+($args)}"
  # $args is split into separate flags on purpose.
  # shellcheck disable=SC2086
  server --dirname "$directory" --port "$port" $args &
  pid=$!

  waited=0
  until curl -fs -o /dev/null "http://127.0.0.1:$port/health"; do
    if ! kill -0 "$pid" 2>/dev/null; then
      log "$name exited while starting"
      exit 1
    fi
    if (( waited >= START_TIMEOUT )); then
      log "$name did not answer within ${START_TIMEOUT}s"
      exit 1
    fi
    sleep 1
    waited=$((waited + 1))
  done

  log "$name is ready after ${waited}s"
done

log "starting the query service on port $API_PORT"
python -m uvicorn simsearch_api.app:app --host 0.0.0.0 --port "$API_PORT" &

# Whichever process exits first takes the container down with it.
set +e
wait -n
status=$?
log "a process exited with status $status; stopping the rest"
exit "$status"
