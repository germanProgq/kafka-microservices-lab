#!/usr/bin/env bash
set -euo pipefail
N=${1:-10}
URL=${PERSON_URL:-http://localhost:3000}
men=(Иванов Петров Смирнов Кузнецов Попов Соколов Лебедев Козлов Новиков Морозов)
women=(Иванова Петрова Смирнова Кузнецова Попова Соколова Лебедева Козлова Новикова Морозова)
mnames=(Иван Пётр Алексей Сергей Дмитрий Андрей)
wnames=(Анна Мария Елена Ольга Наталья Ирина)
jobs=(Инженер Бухгалтер Аналитик Тестировщик Дизайнер Менеджер)
for i in $(seq 1 "$N"); do
  if (( RANDOM % 2 )); then
    g=male; name="${men[RANDOM % 10]} ${mnames[RANDOM % 6]}"
  else
    g=female; name="${women[RANDOM % 10]} ${wnames[RANDOM % 6]}"
  fi
  job=""
  (( RANDOM % 3 )) && job=",\"position\":\"${jobs[RANDOM % 6]}\",\"salary\":$(( (RANDOM % 200 + 50) * 1000 ))"
  body="{\"fullName\":\"$name\",\"age\":$(( RANDOM % 45 + 18 )),\"gender\":\"$g\"$job}"
  curl -sf ${AUTH:+-u "$AUTH"} -X POST "$URL/api/persons" -H 'content-type: application/json' -d "$body" \
    | sed 's/.*"personId":"\([^"]*\)".*/\1/'
  echo
done
