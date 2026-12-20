#!/usr/bin/env bash
# O1 (pasul 2) - Încărcarea datelor brute în HDFS, în zona "raw".
#
# Rulează în containerul namenode (proiectul este montat în /opt/project):
#   docker compose exec namenode bash /opt/project/o1_colectare/load_to_hdfs.sh      (sau: make load)
#
# Zona raw păstrează fișierele exact cum au venit de la sursă (imuabile), ca orice
# prelucrare să poată fi refăcută de la zero fără o nouă descărcare.
set -euo pipefail

LOCAL=/opt/project/data/raw
HDFS_RAW=/data/reddit/raw

if ! ls "$LOCAL"/posts/*.csv >/dev/null 2>&1; then
  echo "Nu există fișiere în $LOCAL/posts. Rulează întâi: make download" >&2
  exit 1
fi

echo ">>> Creez structura de directoare în HDFS"
hdfs dfs -mkdir -p "$HDFS_RAW/posts" "$HDFS_RAW/subreddits"

echo ">>> Încarc $(ls "$LOCAL"/posts/*.csv | wc -l) fișiere CSV (8 fire de execuție)"
hdfs dfs -put -f -t 8 "$LOCAL"/posts/*.csv "$HDFS_RAW/posts/"
hdfs dfs -put -f "$LOCAL/subreddits.csv" "$HDFS_RAW/subreddits/"

echo ">>> Verificare: directoare / fișiere / octeți"
hdfs dfs -count -h "$HDFS_RAW/posts" "$HDFS_RAW/subreddits"
echo ">>> Spațiu ocupat (dimensiune logică / spațiu real cu replicare 2)"
hdfs dfs -du -s -h "$HDFS_RAW"
echo ">>> Starea blocurilor (replicare, blocuri lipsă)"
hdfs fsck "$HDFS_RAW" 2>/dev/null | sed "/Erasure Coded/q" | grep -E "Total size|Total files|Total blocks|Minimally replicated|Under-replicated|Missing blocks|Average block replication|Status"
