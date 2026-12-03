#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

step "Возвращаем лидерство preferred-репликам (первым в списке Replicas), если его сдвинул прошлый эксперимент"
kt kafka-leader-election --election-type preferred --all-topic-partitions 2>&1 | grep -v 'already elected' || true

step "Топики: партиции, лидеры, реплики, ISR"
kt kafka-topics --describe --exclude-internal

step "Создаём 10 пользователей через тот же endpoint, что и веб-форма"
ids=$(scripts/seed.sh 10)
echo "$ids"
key=$(echo "$ids" | tail -1)
sleep 2

step "Отправляем 5 сообщений с одинаковым ключом $key в person.events (console producer, acks=all)"
for i in 1 2 3 4 5; do echo "$key|{\"test\":\"same key #$i\"}"; done |
  kt kafka-console-producer --topic person.events --command-property acks=all \
    --reader-property parse.key=true --reader-property key.separator='|'

step "Читаем person.events с начала: партиция, offset, ключ (только ключ $key)"
kt kafka-console-consumer --topic person.events --from-beginning --timeout-ms 8000 \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --formatter-property print.key=true --formatter-property key.separator=' | ' |
  grep -- "$key" || true

step "Распределение всех событий person.events по партициям"
kt kafka-console-consumer --topic person.events --from-beginning --timeout-ms 8000 \
  --formatter-property print.partition=true --formatter-property print.value=false |
  sort | uniq -c

step "Manage пропустил тестовые сообщения как невалидные (poison pill) и закоммитил offset"
sleep 2
docker compose logs --no-log-prefix manage | grep 'invalid message, skipped' | grep -- "$key" | cut -c1-260

step "Конечные offsets по партициям всех топиков"
kt kafka-get-offsets --topic '(person|job|card)\..*'
