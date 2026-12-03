#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

net=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$(docker compose ps -q kafka-2)")
names=()
start() {
  local name=$1 group=$2
  docker run -d --rm --name "$name" --network "$net" -e KAFKA_HEAP_OPTS=$TOOL_HEAP apache/kafka:4.4.0 \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BS" --topic person.events --group "$group" \
    --formatter-property print.partition=true --formatter-property print.key=true >/dev/null
  names+=("$name")
  echo "запущен $name (группа $group)"
}
cleanup() { [ ${#names[@]} -gt 0 ] && docker stop -t 10 "${names[@]}" >/dev/null 2>&1 || true; }
trap cleanup EXIT
state() { kt kafka-consumer-groups --describe --group "$1" --state 2>/dev/null | awk 'NR>2 && NF {print $(NF-1), $NF}'; }
wait_group() {
  local want=$2 now
  for i in $(seq 1 60); do
    now=$(state "$1")
    case "$want:$now" in "0:Empty 0" | "0:Dead 0" | "0:" | "$want:Stable $want") echo "группа $1: ${now:-нет}"; return ;; esac
    sleep 2
  done
  echo "группа $1 не стабилизировалась: $now"
}
members() { kt kafka-consumer-groups --describe --group "$1" --members --verbose; }
received() {
  for n in "$@"; do
    echo "-- $n получил:"
    docker logs "$n" 2>/dev/null | awk '{print "   " $1}' | sort | uniq -c || true
  done
}

step "Ждём, пока в test-consumers не останется участников прошлых запусков"
wait_group test-consumers 0
for g in test-consumers other-group; do
  kt kafka-consumer-groups --reset-offsets --to-latest --group "$g" --topic person.events --execute >/dev/null 2>&1 || true
done

step "Два consumer-а в группе test-consumers"
start tc-1 test-consumers
start tc-2 test-consumers
wait_group test-consumers 2
members test-consumers

step "Отправляем 9 новых пользователей"
scripts/seed.sh 9 >/dev/null
sleep 5
received tc-1 tc-2

step "Добавляем ещё 4 consumer-а (всего 6)"
for i in 3 4 5 6; do start tc-$i test-consumers; done
wait_group test-consumers 6
members test-consumers

step "Consumer в другой группе other-group"
start other-1 other-group
wait_group other-group 1
scripts/seed.sh 6 >/dev/null
sleep 5
received tc-1 tc-2 tc-3 tc-4 tc-5 tc-6 other-1

step "Останавливаем один consumer, у которого есть партиции"
state=$(members test-consumers)
echo "$state"
host=$(echo "$state" | awk 'NR>2 && $5 > 0 {print $3}' | head -1)
for n in tc-1 tc-2 tc-3 tc-4 tc-5 tc-6; do
  ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$n")
  [ "/$ip" = "$host" ] && victim=$n
done
echo "останавливаем $victim ($host)"
run docker stop "$victim" >/dev/null
wait_group test-consumers 5
members test-consumers

step "Сводка по группам"
kt kafka-consumer-groups --list
kt kafka-consumer-groups --describe --group other-group
