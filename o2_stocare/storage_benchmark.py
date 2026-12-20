"""
O2 - De ce stocăm datele curate ca Parquet partiționat? Măsurători pe clusterul nostru.

Compară zona raw (CSV, 2499 fișiere mici) cu zona curated (Parquet + Snappy, partiționat pe an):
  1. spațiul ocupat în HDFS (logic și fizic, cu replicarea 2) și numărul de fișiere / blocuri;
  2. timpul pentru o agregare care parcurge tot setul (scor mediu pe an);
  3. timpul pentru o interogare selectivă (anul 2012, doar postări self, 2 coloane), unde
     Parquet poate aplica partition pruning, column pruning și predicate pushdown.

Ieșire: results/o2_storage_benchmark.json, results/o2_storage_benchmark.png,
        results/o2_explain_parquet.txt (planul fizic, unde se văd filtrele împinse în citire)

Rulare: make benchmark
"""
import time

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

import plot_style as ps
from common import CURATED_POSTS, HDFS, RAW_POSTS, get_spark, results_path, save_json

RUNS = 3   # fiecare interogare se rulează de 3 ori; raportăm mediana


def hdfs_usage(spark, path):
    """Folosește API-ul Java al HDFS (prin py4j) pentru dimensiuni și numărul de fișiere."""
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(HDFS), spark._jsc.hadoopConfiguration())
    summary = fs.getContentSummary(jvm.org.apache.hadoop.fs.Path(path))
    return {"files": summary.getFileCount(),
            "logical_mb": round(summary.getLength() / 1e6, 1),
            "physical_mb_with_replication": round(summary.getSpaceConsumed() / 1e6, 1)}


def timed(fn):
    times = []
    for _ in range(RUNS):
        t = time.time()
        fn()
        times.append(time.time() - t)
    return round(sorted(times)[RUNS // 2], 2)


def main():
    spark = get_spark("O2-storage-benchmark")

    csv = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
           .csv(RAW_POSTS)
           .withColumn("year", F.year(F.timestamp_seconds(F.col("created_utc").cast("double").cast("long"))))
           .withColumn("score", F.col("score").cast("int"))
           .withColumn("is_self", F.col("is_self").cast("boolean")))
    parquet = spark.read.parquet(CURATED_POSTS)

    def full_scan(df):
        return lambda: df.groupBy("year").agg(F.avg("score")).collect()

    def selective(df):
        return lambda: df.filter((F.col("year") == 2012) & F.col("is_self")).agg(F.count("*"), F.avg("score")).collect()

    print(">>> Măsor spațiul ocupat în HDFS")
    storage = {"csv_raw": hdfs_usage(spark, RAW_POSTS), "parquet_curated": hdfs_usage(spark, CURATED_POSTS)}

    print(f">>> Interogări (mediana din {RUNS} rulări)")
    queries = {
        "full_scan_avg_score_by_year": {"csv_raw": timed(full_scan(csv)), "parquet_curated": timed(full_scan(parquet))},
        "selective_2012_self_posts": {"csv_raw": timed(selective(csv)), "parquet_curated": timed(selective(parquet))},
    }

    plan = parquet.filter((F.col("year") == 2012) & F.col("is_self")).select("score")._jdf.queryExecution() \
        .executedPlan().toString()
    with open(results_path("o2_explain_parquet.txt"), "w", encoding="utf-8") as fh:
        fh.write(plan)

    s_csv, s_pq = storage["csv_raw"], storage["parquet_curated"]
    result = {
        "storage": storage,
        "compression_ratio": round(s_csv["logical_mb"] / s_pq["logical_mb"], 2),
        "query_seconds": queries,
        "speedup": {q: round(v["csv_raw"] / v["parquet_curated"], 1) for q, v in queries.items()},
    }
    for k, v in result.items():
        print(f"    {k}: {v}")
    save_json(result, "o2_storage_benchmark.json")

    # ------------------------------------------------------------------ grafic
    # Trei mărimi cu unități diferite -> trei grafice separate (fără axă Y dublă)
    ps.apply()
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.8))
    labels = ["CSV (raw)", "Parquet (curated)"]
    panels = [
        ("Spațiu în HDFS (MB)", [s_csv["logical_mb"], s_pq["logical_mb"]], "%.0f"),
        ("Agregare pe tot setul (secunde)", list(queries["full_scan_avg_score_by_year"].values()), "%.2f"),
        ("Selectivă: 2012 + self (secunde)", list(queries["selective_2012_self_posts"].values()), "%.2f"),
    ]
    for ax, (title, values, fmt) in zip(axes, panels):
        bars = ax.bar(labels, values, color=ps.SERIES[:2], width=0.55)
        ax.bar_label(bars, fmt=fmt, padding=3, color=ps.INK)
        ax.set_title(title)
        ax.grid(axis="x", visible=False)
        ax.margins(y=0.15)
    fig.suptitle(f"CSV vs Parquet în HDFS: {s_csv['files']} fișiere vs {s_pq['files']} fișiere",
                 x=0.01, ha="left", fontsize=12, color=ps.INK)
    fig.tight_layout()
    ps.save(fig, results_path("o2_storage_benchmark.png"))
    spark.stop()


if __name__ == "__main__":
    main()
