#!/usr/bin/env bash
# Start, stop, or check the local ThreatLake PFA stack.
#   ./manage.sh start    fetch HoneyDB data (first time only), run the pipeline,
#                        then start the API (port 8000) and dashboard (port 5173)
#   ./manage.sh stop     stop the API and dashboard (data on disk is untouched)
#   ./manage.sh status   show whether each one is running
set -euo pipefail

# Run from the repo root, so config/local.yaml's relative paths resolve.
cd "$(dirname "$0")"
PY=.venv/bin/python
mkdir -p logs .run

# Spark needs Java 21.
export JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}"

is_running() {  # $1 = name; true if its saved PID is a live process
    [ -f ".run/$1.pid" ] && kill -0 "$(cat ".run/$1.pid")" 2>/dev/null
}

launch() {  # $1 = name, rest = command; runs it in the background
    name=$1; shift
    if is_running "$name"; then echo "$name already running"; return; fi
    nohup "$@" >"logs/$name.log" 2>&1 &
    echo $! >".run/$name.pid"
    echo "$name started (pid $!, log: logs/$name.log)"
}

start() {
    # Bronze ingestion moves fetched files into _processed/, so search
    # recursively: "has data ever been fetched", not "is landing empty now".
    if ! find data/landing -name '*.ndjson' 2>/dev/null | grep -q .; then
        "$PY" scripts/fetch_honeydb.py
    fi
    "$PY" scripts/run_pipeline.py
    launch api .venv/bin/uvicorn threatlake.api.app:app --app-dir src --port 8000
    # Call vite directly (not `npm run dev`) so the saved PID is the server itself.
    # --host 127.0.0.1 because vite otherwise listens on IPv6 only.
    launch dashboard dashboard/node_modules/.bin/vite dashboard --host 127.0.0.1 --port 5173
    echo "API: http://127.0.0.1:8000/docs   Dashboard: http://127.0.0.1:5173"
}

stop() {
    for name in api dashboard; do
        if is_running "$name"; then
            kill "$(cat ".run/$name.pid")" && echo "$name stopped"
        else
            echo "$name not running"
        fi
        rm -f ".run/$name.pid"
    done
}

status() {
    for name in api dashboard; do
        if is_running "$name"; then echo "$name: running (pid $(cat ".run/$name.pid"))"
        else echo "$name: not running"; fi
    done
}

case "${1:-}" in
    start) start ;;
    stop) stop ;;
    status) status ;;
    *) echo "Usage: $0 {start|stop|status}" >&2; exit 1 ;;
esac
