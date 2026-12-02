#!/bin/sh
# Creates every topic listed in topics.yaml. Owner: member 2.
# Runs inside the kafka-init container (apache/kafka image). Safe to run many times.
set -eu

BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:29092}
TOPICS_FILE=${TOPICS_FILE:-/infra/kafka/topics.yaml}
BIN=/opt/kafka/bin

echo "waiting for Kafka at $BOOTSTRAP ..."
until $BIN/kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; do
  sleep 2
done

# Turn topics.yaml into lines: name partitions replication retention_ms
awk '
  /- name:/            { if (name) print name, p, r, ret; name=$3; p=1; r=1; ret="" }
  /partitions:/        { p=$2 }
  /replication_factor:/{ r=$2 }
  /retention_ms:/      { ret=$2 }
  END                  { if (name) print name, p, r, ret }
' "$TOPICS_FILE" | while read -r name partitions replication retention; do
  config=""
  [ -n "$retention" ] && config="--config retention.ms=$retention"
  # shellcheck disable=SC2086
  $BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$replication" $config
done

$BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
echo "topics ready"
