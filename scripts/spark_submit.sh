#!/usr/bin/env bash
# Trimite un job PySpark către clusterul Spark standalone.
# Setările de memorie sunt alese pentru un Docker Desktop cu 8 GB: heap mic pentru executori și
# memorie off-heap (buffere directe Netty) limitată, altfel executorii sunt opriți de sistem (exit 137).
# Rulează în containerul spark-master (driver-ul rămâne aici, executorii pe cei 2 workeri):
#   docker compose exec spark-master bash /opt/project/scripts/spark_submit.sh <job.py> [argumente]
set -euo pipefail

JOB="$1"; shift

exec /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --driver-memory "${DRIVER_MEMORY:-768m}" \
  --executor-memory "${EXECUTOR_MEMORY:-1g}" \
  --executor-cores 2 \
  --total-executor-cores 4 \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
  --conf spark.hadoop.dfs.replication=2 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-16}" \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.executor.extraJavaOptions=-XX:MaxDirectMemorySize=256m \
  --conf spark.shuffle.io.preferDirectBufs=false \
  --conf spark.network.io.preferDirectBufs=false \
  --py-files /opt/project/lib/common.py,/opt/project/lib/plot_style.py \
  "/opt/project/$JOB" "$@"
