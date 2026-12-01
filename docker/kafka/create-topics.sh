#!/bin/bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP_SERVERS:-kafka:19092}"
PARTITIONS="${PARTITIONS:-6}"
KAFKA_BIN=/opt/kafka/bin

for topic in listing-events order-events listing-events.dlq order-events.dlq; do
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$PARTITIONS" \
    --replication-factor 1
done

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
