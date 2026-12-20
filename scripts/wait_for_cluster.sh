#!/usr/bin/env bash
# Așteaptă până când HDFS (2 DataNode-uri), Spark (2 workeri) și HiveServer2 răspund.
set -u   # fără pipefail: grep -q închide pipe-ul devreme și ar marca verificarea drept eșuată
cd "$(dirname "$0")/.."

wait_for() {
  local name="$1" check="$2"
  printf "  %-28s" "$name"
  for _ in $(seq 1 60); do
    if eval "$check" >/dev/null 2>&1; then echo "gata"; return 0; fi
    sleep 5
  done
  echo "NU răspunde după 5 minute (vezi: docker compose logs)"; exit 1
}

echo ">>> Aștept clusterul"
wait_for "HDFS (2 DataNode-uri)" \
  "docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (2)'"
wait_for "Spark (2 workeri)" \
  "curl -s localhost:8080/json/ | grep -q '\"aliveworkers\" *: *2'"
wait_for "HiveServer2" \
  "docker compose exec -T hive beeline -u jdbc:hive2://localhost:10000/ -e 'SELECT 1' 2>/dev/null | grep -q 1"
echo ">>> HDFS: http://localhost:9870   Spark: http://localhost:8080   Hive: http://localhost:10002"
