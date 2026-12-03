set -euo pipefail
cd "$(dirname "$0")/.."

BS=kafka-1:19092,kafka-2:19092,kafka-3:19092
NODE=${NODE:-kafka-2}
TOOL_HEAP=-Xmx128m

step() { printf '\n== %s\n' "$*"; }
run() { printf '$ %s\n' "$*" >&2; "$@"; }
kt() {
  local tool=$1
  shift
  printf '$ %s.sh %s\n' "$tool" "$*" >&2
  docker compose exec -T -e KAFKA_HEAP_OPTS=$TOOL_HEAP "$NODE" /opt/kafka/bin/$tool.sh --bootstrap-server "$BS" "$@"
}
sql() {
  printf '$ psql %s: %s\n' "$1" "$2" >&2
  docker compose exec -T postgres psql -U postgres -d "$1" -c "$2"
}
lag() { kt kafka-consumer-groups --describe --group "$1" 2>/dev/null | awk 'NR>2 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'; }
