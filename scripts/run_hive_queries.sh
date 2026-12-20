#!/usr/bin/env bash
# Rulează toate fișierele .sql dintr-un director prin beeline (JDBC către HiveServer2)
# și salvează rezultatul fiecăruia ca CSV. CSV-urile pot fi importate și în Power BI / Looker Studio.
#
# Utilizare (de pe mașina gazdă, din folderul proiectului):
#   bash scripts/run_hive_queries.sh o3_scenariu_a/queries results/scenario_a
set -euo pipefail
cd "$(dirname "$0")/.."

QUERIES="$1"
OUT="$2"
mkdir -p "$OUT"

for q in "$QUERIES"/*.sql; do
  name=$(basename "$q" .sql)
  start=$(date +%s)
  if ! docker compose exec -T hive beeline -u jdbc:hive2://localhost:10000/reddit \
        --silent=true --outputformat=csv2 -f "/opt/project/$q" \
        > "$OUT/$name.csv" 2> "$OUT/$name.log"; then
    echo "EROARE la $name:" >&2
    grep -E "Error|Exception" "$OUT/$name.log" | head -5 >&2
    exit 1
  fi
  rm -f "$OUT/$name.log"
  echo "  $name: $(($(grep -c . "$OUT/$name.csv") - 1)) rânduri în $(($(date +%s) - start)) s"
done
