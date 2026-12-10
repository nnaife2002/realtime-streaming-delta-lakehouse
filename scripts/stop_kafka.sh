#!/usr/bin/env bash
# Stop the Kafka started by scripts/start_kafka.sh.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1 \
    && docker compose ps -q kafka 2>/dev/null | grep -q .; then
    echo "Stopping Kafka (Docker Compose) ..."
    docker compose down
    exit 0
fi

PID_FILE="$REPO_ROOT/data/kafka/kafka.pid"
if [ -f "$PID_FILE" ]; then
    PID="$(cat "$PID_FILE")"
    if kill -0 "$PID" 2>/dev/null; then
        echo "Stopping local Kafka broker (pid $PID) ..."
        kill "$PID"
        for _ in $(seq 1 15); do
            kill -0 "$PID" 2>/dev/null || break
            sleep 1
        done
        kill -9 "$PID" 2>/dev/null || true
    fi
    rm -f "$PID_FILE"
    echo "Kafka stopped."
    exit 0
fi

echo "No running Kafka found (no Docker container, no pid file)."
