"""
O1 (pasul 3) - Curățarea și pregătirea datelor cu Spark: zona raw (CSV) -> zona curated (Parquet).

Probleme ale datelor brute și cum le rezolvă job-ul:
  * 2499 de fișiere mici (unul per subreddit)       -> sunt compactate în câteva fișiere Parquet mari
  * câmpul selftext conține salturi de linie        -> citire CSV cu multiLine + escape pentru ghilimele
  * numele subreddit-ului nu e o coloană            -> este extras din numele fișierului sursă
  * toate valorile sunt text                        -> conversie explicită la int / boolean / timestamp
  * "edited" amestecă False/True cu timestamp-uri   -> transformat într-un boolean is_edited
  * domenii diferite pentru aceeași sursă           -> domain_group (i.imgur.com -> imgur.com, youtu.be -> youtube.com)
  * rânduri corupte / invalide / duplicate          -> eliminate și numărate într-un raport de calitate
  * scorurile nu se pot compara între subreddit-uri -> score_rank_pct = percentila scorului în subreddit-ul lui

Ieșire: hdfs:///data/reddit/curated/posts       (Parquet + Snappy, partiționat pe an)
        hdfs:///data/reddit/curated/subreddits  (dimensiunea subreddit: abonați, rang)
        results/o1_data_quality.json            (raportul de calitate a datelor)

Rulare: make curate
"""
import time

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common import CURATED_POSTS, CURATED_SUBREDDITS, RAW_POSTS, RAW_SUBREDDITS, get_spark, save_json

RAW_COLUMNS = [
    "created_utc", "score", "domain", "id", "title", "ups", "downs", "num_comments", "permalink",
    "selftext", "link_flair_text", "over_18", "thumbnail", "subreddit_id", "edited",
    "link_flair_css_class", "author_flair_css_class", "is_self", "name", "url", "distinguished",
]

# Reddit a fost lansat în iunie 2005, iar setul a fost descărcat în 15-20 august 2013.
MIN_TS, MAX_TS = "2005-06-01 00:00:00", "2013-08-21 00:00:00"

FINAL_COLUMNS = [
    "id", "subreddit", "title", "selftext", "domain", "domain_group", "url", "permalink",
    "created_ts", "month", "day_of_week", "hour_utc",
    "score", "ups", "downs", "num_comments", "upvote_ratio", "score_rank_pct",
    "is_self", "over_18", "is_edited", "distinguished", "link_flair_text",
    "title_len", "title_words", "is_question", "has_number", "selftext_len",
    "year",                                                    # coloana de partiționare
]


def read_raw(spark):
    """Citește toate CSV-urile ca text; tipurile se stabilesc explicit în clean()."""
    schema = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS]
                        + [StructField("_corrupt_record", StringType(), True)])
    return (spark.read
            .option("header", True)
            .option("multiLine", True)                     # selftext are salturi de linie în ghilimele
            .option("quote", '"')
            .option("escape", '"')                         # ghilimelele din text sunt dublate: ""
            .option("mode", "PERMISSIVE")                  # rândurile stricate nu opresc job-ul...
            .option("columnNameOfCorruptRecord", "_corrupt_record")   # ...ci sunt marcate aici
            .schema(schema)
            .csv(RAW_POSTS)
            .withColumn("subreddit", F.regexp_extract(F.input_file_name(), r"([^/]+)\.csv$", 1)))


def clean(raw):
    """Conversii de tip, normalizări și indicatorul de validitate al fiecărui rând."""
    domain = F.lower(F.regexp_replace(F.trim("domain"), r"^www\.", ""))
    is_self = F.col("is_self").cast("boolean")
    # domeniul "înregistrat": ultimele două etichete (sau trei pentru co.uk, com.au, ...)
    base_domain = F.regexp_extract(domain, r"([a-z0-9-]+\.(?:co\.uk|com\.au|co\.nz|co\.jp|com\.br|[a-z]+))$", 1)
    domain_group = (F.when(is_self | domain.startswith("self."), "self")
                    .when(domain == "youtu.be", "youtube.com")
                    .when(base_domain == "", domain)
                    .otherwise(base_domain))
    created_ts = F.timestamp_seconds(F.col("created_utc").cast("double").cast("long"))

    df = raw.select(
        "id", "subreddit",
        F.trim("title").alias("title"),
        "selftext",
        domain.alias("domain"),
        domain_group.alias("domain_group"),
        "url", "permalink",
        created_ts.alias("created_ts"),
        F.col("score").cast("int").alias("score"),
        F.col("ups").cast("int").alias("ups"),
        F.col("downs").cast("int").alias("downs"),
        F.col("num_comments").cast("int").alias("num_comments"),
        is_self.alias("is_self"),
        F.col("over_18").cast("boolean").alias("over_18"),
        F.coalesce(F.col("edited") != "False", F.lit(False)).alias("is_edited"),
        "distinguished", "link_flair_text",
        "_corrupt_record",
    )

    checks = {
        "corrupt_csv_row": F.col("_corrupt_record").isNotNull(),
        "invalid_id": ~F.coalesce(F.col("id").rlike(r"^[a-z0-9]+$"), F.lit(False)),
        "timestamp_missing_or_out_of_range": ~F.coalesce(F.col("created_ts").between(MIN_TS, MAX_TS), F.lit(False)),
        "score_or_comments_missing": F.col("score").isNull() | F.col("num_comments").isNull(),
        "title_empty": F.coalesce(F.length("title"), F.lit(0)) == 0,
        "boolean_flags_missing": F.col("is_self").isNull() | F.col("over_18").isNull(),
    }
    for name, failed in checks.items():
        df = df.withColumn("chk_" + name, failed)
    is_valid = ~F.greatest(*[F.col("chk_" + n) for n in checks])
    return df.withColumn("is_valid", is_valid), list(checks)


def enrich(df):
    """Atribute derivate folosite în analiză (O3) - calculate o singură dată, aici."""
    by_subreddit = Window.partitionBy("subreddit").orderBy("score")
    return (df
            .withColumn("year", F.year("created_ts"))
            .withColumn("month", F.month("created_ts"))
            .withColumn("day_of_week", ((F.dayofweek("created_ts") + 5) % 7) + 1)   # 1 = luni ... 7 = duminică
            .withColumn("hour_utc", F.hour("created_ts"))
            .withColumn("title_len", F.length("title"))
            .withColumn("title_words", F.size(F.split("title", r"\s+")))
            .withColumn("is_question", F.col("title").contains("?"))
            .withColumn("has_number", F.col("title").rlike(r"\d"))
            .withColumn("selftext_len", F.coalesce(F.length("selftext"), F.lit(0)))
            .withColumn("upvote_ratio", F.round(F.col("ups") / (F.col("ups") + F.col("downs")), 4))
            # 0 = cel mai mic scor din subreddit, 1 = cel mai mare -> comparabil între subreddit-uri
            .withColumn("score_rank_pct", F.round(F.percent_rank().over(by_subreddit), 4))
            .select(*FINAL_COLUMNS))


def build_subreddits(spark, posts):
    subs = (spark.read.option("header", True).csv(RAW_SUBREDDITS)
            .select("subreddit",
                    F.lower("subreddit").alias("subreddit_key"),
                    "title",
                    F.col("subscribers").cast("long").alias("subscribers"),
                    F.col("subscriber_rank").cast("int").alias("subscriber_rank"),
                    "uri"))
    counts = (posts.groupBy(F.lower("subreddit").alias("subreddit_key"))
              .agg(F.count("*").cast("int").alias("posts_in_dataset")))
    return subs.join(counts, "subreddit_key", "left").fillna({"posts_in_dataset": 0})


def main():
    spark = get_spark("O1-curate-posts")
    t0 = time.time()

    print(">>> Citesc zona raw din HDFS:", RAW_POSTS)
    typed, check_names = clean(read_raw(spark))
    typed = typed.persist(StorageLevel.MEMORY_AND_DISK)      # refolosit pentru raport + scriere

    quality = typed.agg(
        F.count("*").alias("rows_read"),
        F.countDistinct("subreddit").alias("source_files"),
        *[F.sum(F.col("chk_" + n).cast("int")).alias(n) for n in check_names],
        F.sum(F.col("is_valid").cast("int")).alias("rows_valid"),
    ).first().asDict()

    valid = typed.filter("is_valid")
    deduped = valid.dropDuplicates(["id"])
    posts = enrich(deduped)

    print(">>> Scriu zona curated (Parquet, partiționat pe an):", CURATED_POSTS)
    (posts.repartition("year")                              # un singur task per an -> fișiere mari, puține
     .write.mode("overwrite")
     .option("compression", "snappy")
     .option("maxRecordsPerFile", 500000)
     .partitionBy("year")
     .parquet(CURATED_POSTS))

    curated = spark.read.parquet(CURATED_POSTS)
    rows_final = curated.count()
    per_year = {str(r["year"]): r["count"] for r in curated.groupBy("year").count().orderBy("year").collect()}
    per_sub = curated.groupBy("subreddit").count().agg(F.min("count"), F.avg("count"), F.max("count")).first()

    print(">>> Scriu dimensiunea subreddit:", CURATED_SUBREDDITS)
    subs = build_subreddits(spark, curated)
    subs.coalesce(1).write.mode("overwrite").parquet(CURATED_SUBREDDITS)
    subs_saved = spark.read.parquet(CURATED_SUBREDDITS)

    quality.update({
        "duplicates_removed": quality["rows_valid"] - rows_final,
        "rows_final": rows_final,
        "rows_per_year": per_year,
        "posts_per_subreddit": {"min": per_sub[0], "avg": round(per_sub[1], 1), "max": per_sub[2]},
        "subreddits_in_manifest": subs_saved.count(),
        "subreddits_without_posts": subs_saved.filter("posts_in_dataset = 0").count(),
        "seconds": round(time.time() - t0, 1),
    })
    typed.unpersist()

    print(">>> Schema tabelului curated:")
    curated.printSchema()
    print(">>> Raport de calitate:")
    for k, v in quality.items():
        print(f"    {k:36s} {v}")
    save_json(quality, "o1_data_quality.json")
    spark.stop()


if __name__ == "__main__":
    main()
