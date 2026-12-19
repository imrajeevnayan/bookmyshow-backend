#!/usr/bin/env bash
set -Eeuo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"

create_topic() {
  local name="$1"
  local partitions="$2"
  local retention_ms="$3"
  echo "Creating topic ${name} (partitions=${partitions}, retention.ms=${retention_ms})"
  "${TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}" \
    --config "cleanup.policy=delete"
}

# Required topics (partition counts and retention from docs/kafka-event-design.md §3)
create_topic booking.created        12 604800000
create_topic booking.confirmed      12 2592000000
create_topic booking.cancelled      12 2592000000
create_topic booking.expired        12 2592000000
create_topic payment.initiated      12 2592000000
create_topic payment.success        12 2592000000
create_topic payment.failed         12 2592000000
create_topic seat.locked            24 604800000
create_topic seat.released          24 604800000
create_topic notification.requested 12 604800000

# Supplemental topics
create_topic booking.failed         12 604800000
create_topic payment.refunded       12 2592000000
create_topic movie.changed           6 2592000000
create_topic theatre.changed         6 2592000000
create_topic show.changed            6 2592000000

# Dead-letter companions (30 days)
for topic in \
  booking.created booking.confirmed booking.cancelled booking.expired booking.failed \
  payment.initiated payment.success payment.failed payment.refunded \
  seat.locked seat.released notification.requested \
  movie.changed theatre.changed show.changed; do
  create_topic "${topic}.dlq" 1 2592000000
done

echo "Topic initialization complete."
"${TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
