#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

step "Останавливаем Manage"
run docker compose stop manage

step "Создаём 8 пользователей, пока Manage остановлен"
ids=$(scripts/seed.sh 8)
echo "$ids"
sleep 3

step "События лежат в Kafka (конечные offsets person.events)"
kt kafka-get-offsets --topic person.events

step "LAG группы manage-group, пока Manage остановлен"
kt kafka-consumer-groups --describe --group manage-group
echo "суммарный LAG: $(lag manage-group)"

step "Запускаем Manage и смотрим, как LAG уменьшается"
t0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
run docker compose start manage
for i in $(seq 1 30); do
  l=$(lag manage-group)
  echo "$(date +%T) LAG=$l"
  [ "$l" = 0 ] && break
  sleep 2
done
kt kafka-consumer-groups --describe --group manage-group
echo "Manage после старта обработал накопленных событий: $(docker compose logs --no-log-prefix --since "$t0" manage | grep -c 'profile updated')"

step "Профили, собранные после перезапуска"
list=$(echo "$ids" | sed "s/.*/'&'/" | paste -sd, -)
sql manage "select person_id, full_name, position, salary, card_number from profiles where person_id in ($list) order by full_name"
sql manage "select count(*) as profiles, count(card_number) as with_card from profiles where person_id in ($list)"
