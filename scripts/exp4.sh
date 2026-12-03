#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

leader=$(kt kafka-topics --describe --topic person.events 2>/dev/null | awk '/Partition: 0/ {print $6}')
victim=kafka-$leader
NODE=kafka-$(( leader % 3 + 1 ))
BS=$(echo kafka-1:19092,kafka-2:19092,kafka-3:19092 | tr ',' '\n' | grep -v "^$victim:" | paste -sd, -)

step "До отказа: person.events и кворум контроллеров"
kt kafka-topics --describe --topic person.events
kt kafka-metadata-quorum describe --status
kt kafka-get-offsets --topic person.events
before=$(kt kafka-console-consumer --topic person.events --from-beginning --timeout-ms 8000 2>/dev/null | wc -l | tr -d ' ')
echo "сообщений в person.events: $before"

step "Останавливаем $victim (лидер партиции 0)"
run docker compose stop "$victim"
sleep 10

step "После отказа: новые лидеры и ISR (команды через $NODE)"
kt kafka-topics --describe --topic person.events
kt kafka-topics --describe --under-replicated-partitions --exclude-internal
kt kafka-metadata-quorum describe --status

step "Запись и чтение продолжаются: 3 пользователя через приложение + console producer acks=all"
ids=$(scripts/seed.sh 3)
echo "$ids"
echo "broker-down-check|{\"test\":\"written while $victim is down\"}" |
  kt kafka-console-producer --topic person.events --command-property acks=all \
    --reader-property parse.key=true --reader-property key.separator='|'
after=$(kt kafka-console-consumer --topic person.events --from-beginning --timeout-ms 8000 2>/dev/null | wc -l | tr -d ' ')
echo "сообщений в person.events: было $before, стало $after (старые данные на месте)"
sleep 5
list=$(echo "$ids" | sed "s/.*/'&'/" | paste -sd, -)
sql manage "select person_id, full_name, position, card_number from profiles where person_id in ($list)"

step "Возвращаем $victim"
run docker compose start "$victim"
for i in $(seq 1 30); do
  under=$(kt kafka-topics --describe --under-replicated-partitions --exclude-internal 2>/dev/null | grep -c Partition || true)
  echo "$(date +%T) under-replicated partitions: $under"
  [ "$under" = 0 ] && break
  sleep 3
done
kt kafka-topics --describe --topic person.events
kt kafka-metadata-quorum describe --replication
