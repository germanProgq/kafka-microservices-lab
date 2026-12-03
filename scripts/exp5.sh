#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
URL=${MANAGE_URL:-http://localhost:3001}

step "Перезапускаем Manage с DEBUG=1 (включает /manage/debug/crash-next)"
DEBUG=1 docker compose up -d manage
for i in $(seq 1 30); do curl -sf -o /dev/null ${AUTH:+-u "$AUTH"} "$URL/manage" && break; sleep 1; done
restarts=$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q manage)")

step "Взводим аварию: Manage упадёт после commit транзакции в БД, но до commitOffsets"
run curl -s ${AUTH:+-u "$AUTH"} -X POST -H "content-type: application/json" "$URL/manage/debug/crash-next"
echo

step "Создаём пользователя"
id=$(scripts/seed.sh 1)
echo "personId: $id"

step "Ждём падения и автоматического перезапуска (restart: unless-stopped)"
for i in $(seq 1 60); do
  now=$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q manage)")
  [ "$now" -gt "$restarts" ] && break
  sleep 1
done
echo "RestartCount: $restarts -> $now"
sleep 15

step "Логи Manage: авария, повторное получение того же offset и пропуск дубликата"
crash=$(docker compose logs --no-log-prefix manage | grep 'crash-next: exiting' | tail -1)
event=$(echo "$crash" | sed 's/.*"eventId":"\([^"]*\)".*/\1/')
docker compose logs --no-log-prefix manage | grep -- "$event"

step "В БД событие учтено один раз, профиль один"
sql manage "select event_id, event_type, at from inbox where event_id = '$event'"
sql manage "select person_id, full_name, position, card_number from profiles where person_id = '$id'"
sql manage "select (select count(*) from inbox where event_id = '$event') as inbox_rows, (select count(*) from profiles where person_id = '$id') as profile_rows"

step "Возвращаем Manage без DEBUG"
docker compose up -d manage 2>&1 | tail -1
