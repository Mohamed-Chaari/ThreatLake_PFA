#!/usr/bin/env bash
# Start, stop, or check the local ThreatLake stack.
#   ./manage.sh start   fetch 7 days of HoneyDB data (first time only), run the pipeline,
#                       start the API (port 8000) and the dashboard (port 5173)
#   ./manage.sh stop    stop the API and the dashboard (data is untouched)
#   ./manage.sh status  show what is running
set -euo pipefail
cd "$(dirname "$0")"            # run from the repo root: config paths are relative to it
mkdir -p logs .run

is_running() {                  # $1 = api | dashboard
    [ -f ".run/$1.pid" ] && kill -0 "$(cat ".run/$1.pid")" 2>/dev/null
}

launch() {                      # $1 = name, then the command to run in the background
    local name=$1; shift
    if is_running "$name"; then echo "$name already running"; return; fi
    nohup "$@" >"logs/$name.log" 2>&1 &
    echo $! >".run/$name.pid"
    echo "$name started (log: logs/$name.log)"
}

start() {
    export JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}"   # Spark needs Java 21
    # Fetched files are moved to _processed/ once ingested, so look recursively.
    if ! find data/landing -name '*.ndjson' 2>/dev/null | grep -q .; then
        .venv/bin/python scripts/fetch_honeydb.py --days 7   # 7 days x 7 requests = 49
    fi
    .venv/bin/python scripts/run_pipeline.py
    launch api .venv/bin/uvicorn threatlake.api.app:app --app-dir src --port 8000
    launch dashboard dashboard/node_modules/.bin/vite dashboard --host 127.0.0.1 --port 5173
    echo "Dashboard: http://127.0.0.1:5173   API: http://127.0.0.1:8000/docs"
}

stop() {
    for name in api dashboard; do
        if is_running "$name"; then kill "$(cat ".run/$name.pid")" && echo "$name stopped"
        else echo "$name not running"; fi
        rm -f ".run/$name.pid"
    done
}

status() {
    for name in api dashboard; do
        if is_running "$name"; then echo "$name: running"; else echo "$name: not running"; fi
    done
}

case "${1:-}" in
    start) start ;;
    stop) stop ;;
    status) status ;;
    *) echo "Usage: $0 {start|stop|status}" >&2; exit 1 ;;
esac
