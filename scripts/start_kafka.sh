#!/usr/bin/env bash
# Start a single-node Kafka (KRaft mode) for the streaming lakehouse.
#
# Prefers Docker Compose when Docker is available; otherwise starts a local
# KRaft broker from a Kafka distribution pointed to by KAFKA_HOME.
#
#   KAFKA_HOME=/opt/kafka ./scripts/start_kafka.sh
#
# Creates the `sensor-readings` topic if it does not exist, then waits for
# the broker to accept connections on localhost:9092.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

TOPIC="${KAFKA_TOPIC:-sensor-readings}"
KAFKA_DATA="${KAFKA_DATA:-$REPO_ROOT/data/kafka}"

wait_for_kafka() {
    echo "Waiting for Kafka on localhost:9092 ..."
    for _ in $(seq 1 30); do
        if (exec 3<>/dev/tcp/localhost/9092) 2>/dev/null; then
            echo "Kafka is up."
            return 0
        fi
        sleep 2
    done
    echo "ERROR: Kafka did not come up within 60s." >&2
    exit 1
}

create_topic() {
    local topics_cmd=("$@")
    if "${topics_cmd[@]}" --bootstrap-server localhost:9092 --list 2>/dev/null | grep -qx "$TOPIC"; then
        echo "Topic '$TOPIC' already exists."
    else
        "${topics_cmd[@]}" --bootstrap-server localhost:9092 \
            --create --topic "$TOPIC" --partitions 3 --replication-factor 1
        echo "Created topic '$TOPIC'."
    fi
}

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    echo "Starting Kafka with Docker Compose ..."
    docker compose up -d
    wait_for_kafka
    create_topic docker compose exec -T kafka kafka-topics.sh
    exit 0
fi

if [ -n "${KAFKA_HOME:-}" ] && [ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
    echo "Starting local KRaft broker from \$KAFKA_HOME=$KAFKA_HOME ..."
    mkdir -p "$KAFKA_DATA/logs"
    PROPS="$KAFKA_DATA/server.properties"
    CLUSTER_ID_FILE="$KAFKA_DATA/cluster.id"
    if [ ! -f "$CLUSTER_ID_FILE" ]; then
        "$KAFKA_HOME/bin/kafka-storage.sh" random-uuid | tr -d '\n' > "$CLUSTER_ID_FILE"
    fi
    CLUSTER_ID="$(cat "$CLUSTER_ID_FILE")"
    cat > "$PROPS" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$KAFKA_DATA/logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
num.partitions=3
EOF
    if [ ! -d "$KAFKA_DATA/logs/meta.properties" ] && [ ! -f "$KAFKA_DATA/logs/meta.properties" ]; then
        "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$PROPS" --ignore-formatted
    fi
    nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$PROPS" \
        > "$KAFKA_DATA/kafka.log" 2>&1 &
    echo $! > "$KAFKA_DATA/kafka.pid"
    wait_for_kafka
    create_topic "$KAFKA_HOME/bin/kafka-topics.sh"
    exit 0
fi

cat >&2 <<'EOF'
ERROR: cannot start Kafka automatically.

Either install Docker and use `docker compose up -d`, or download a Kafka
binary distribution and set KAFKA_HOME, e.g.:

    curl -O https://archive.apache.org/dist/kafka/3.8.0/kafka_2.13-3.8.0.tgz
    tar xzf kafka_2.13-3.8.0.tgz
    export KAFKA_HOME=$PWD/kafka_2.13-3.8.0
    ./scripts/start_kafka.sh

See README.md for details.
EOF
exit 1
