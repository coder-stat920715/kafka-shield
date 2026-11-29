#!/bin/sh
# Creates KafkaShield topics idempotently. Inputs (env): BOOTSTRAP_SERVERS, REPLICATION_FACTOR, MIN_ISR.
# Partition counts follow architecture ADR-002/003: retry topics use the same count as payment-events
# so that a key maps to the same partition index in every topic.
set -eu
BOOTSTRAP="${BOOTSTRAP_SERVERS:?BOOTSTRAP_SERVERS is required}"
RF="${REPLICATION_FACTOR:?REPLICATION_FACTOR is required}"
ISR="${MIN_ISR:?MIN_ISR is required}"
BIN=/opt/kafka/bin

create_topic() {
  name="$1"; partitions="$2"; retention_ms="$3"
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$RF" \
    --config "min.insync.replicas=$ISR" \
    --config "retention.ms=$retention_ms" \
    --config "cleanup.policy=delete" \
    --config "compression.type=producer" \
    --config "max.message.bytes=1048576"
}

DAY=86400000
create_topic payment-events              12 $((7 * DAY))
create_topic payment-events-retry-1s     12 $((1 * DAY))
create_topic payment-events-retry-5s     12 $((1 * DAY))
create_topic payment-events-retry-30s    12 $((1 * DAY))
create_topic payment-events-dlt           6 $((30 * DAY))
create_topic payment-audit-events        12 $((3 * DAY))
create_topic payment-notification-events  3 $((3 * DAY))

"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe
echo "topic creation finished"
