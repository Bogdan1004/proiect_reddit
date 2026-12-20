"""Configurație comună pentru toate job-urile Spark ale proiectului."""
import json
import os

from pyspark.sql import SparkSession

# ---------------------------------------------------------------- căi HDFS (O2: organizarea pe zone)
HDFS = "hdfs://namenode:8020"
BASE = HDFS + "/data/reddit"

RAW_POSTS = BASE + "/raw/posts"                  # CSV-uri originale, câte unul pe subreddit
RAW_SUBREDDITS = BASE + "/raw/subreddits"        # manifestul (abonați) transformat în CSV
CURATED_POSTS = BASE + "/curated/posts"          # Parquet curățat, partiționat pe an
CURATED_SUBREDDITS = BASE + "/curated/subreddits"
PREDICTIONS = BASE + "/curated/predictions"      # predicțiile modelului (citite și din Hive)
MODELS = BASE + "/models"                        # modele Spark ML salvate

# ---------------------------------------------------------------- rezultate locale
# /opt/project este montat din folderul proiectului -> fișierele apar și pe mașina gazdă.
RESULTS = "/opt/project/results"


def get_spark(app_name):
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def results_path(*parts):
    path = os.path.join(RESULTS, *parts)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    return path


def save_json(obj, *parts):
    path = results_path(*parts)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, ensure_ascii=False)
    print(f"    -> {os.path.relpath(path, '/opt/project')}")
    return path
