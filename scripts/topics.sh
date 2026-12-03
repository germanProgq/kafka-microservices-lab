#!/usr/bin/env bash
set -euo pipefail
BOOTSTRAP=${BOOTSTRAP:-kafka-1:19092,kafka-2:19092,kafka-3:19092}
for t in person.events job.requests job.events card.requests card.events; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$t" --partitions 3 --replication-factor 3 \
    --config min.insync.replicas=2 --config retention.ms=604800000
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal
