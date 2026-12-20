"""
Scenariul B - Învățare automată cu Spark MLlib:
"Poate fi prezis, la momentul publicării, dacă o postare va ajunge în primele 25% din subreddit-ul ei?"

Eticheta:   label = 1 dacă score_rank_pct >= 0.75 (scor relativ la subreddit, deci comparabil
            între r/funny cu 4 milioane de abonați și un subreddit mic).
Atribute:   doar informații cunoscute în momentul publicării - titlul (TF-IDF), ora, ziua, anul,
            tipul postării, sursa (domeniul), lungimea titlului / textului.
            NU se folosesc score, ups, downs, num_comments (ar fi "scurgere" de informație din viitor).

Modele comparate (aceleași date de antrenare / test, împărțire 80/20):
  0. baseline        - prezice mereu clasa majoritară (nicio postare de top)
  1. LR metadate     - regresie logistică doar pe metadate
  2. LR titlu        - regresie logistică doar pe cuvintele din titlu (TF-IDF)
  3. LR complet      - metadate + titlu, cu regParam ales pe un set de validare
  4. Random Forest   - pe metadate (neliniar; oferă importanța atributelor)

Ieșire: results/scenario_b/metrics.json, model_comparison.csv, roc_curves.png,
        top_words.png, rf_feature_importance.png
        hdfs:///data/reddit/models/popularity_lr      (pipeline-ul complet salvat)
        hdfs:///data/reddit/curated/predictions       (predicțiile pe setul de test -> tabel Hive)

Rulare: make scenario-b           (opțional: --sample 0.2 pentru o rulare rapidă)
"""
import argparse
import csv
import time

import matplotlib.pyplot as plt
import numpy as np
from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (CountVectorizer, IDF, OneHotEncoder, RegexTokenizer, StopWordsRemover,
                                StringIndexer, VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

import plot_style as ps
from common import CURATED_POSTS, MODELS, PREDICTIONS, get_spark, results_path, save_json

SEED = 42
TOP_DOMAINS = 30

# Atribute numerice pentru regresia logistică (standardizate intern de Spark)
LR_NUMERIC = ["year", "month", "title_len", "title_words", "selftext_log",
              "is_self_d", "over_18_d", "is_question_d", "has_number_d"]
# Atribute pentru Random Forest (arborii nu au nevoie de one-hot: ora și ziua rămân numerice)
RF_INPUTS = ["year", "month", "hour_utc", "day_of_week", "title_len", "title_words", "selftext_len",
             "is_self_d", "over_18_d", "is_question_d", "has_number_d", "domain_idx"]
RF_NAMES = ["an", "lună", "ora (UTC)", "ziua săptămânii", "lungime titlu (caractere)", "cuvinte în titlu",
            "lungime text", "postare text (self)", "NSFW", "titlu-întrebare", "titlu cu cifre", "sursa (domeniu)"]


def load_data(spark, sample):
    posts = spark.read.parquet(CURATED_POSTS)
    if sample < 1.0:
        posts = posts.sample(False, sample, seed=SEED)
    return (posts
            .select("id", "subreddit", "title", "domain_group", "year", "month", "day_of_week", "hour_utc",
                    "title_len", "title_words", "selftext_len", "is_self", "over_18", "is_question",
                    "has_number", "score_rank_pct")
            .withColumn("label", (F.col("score_rank_pct") >= 0.75).cast("double"))
            .withColumn("selftext_log", F.log1p("selftext_len"))
            .withColumn("is_self_d", F.col("is_self").cast("double"))
            .withColumn("over_18_d", F.col("over_18").cast("double"))
            .withColumn("is_question_d", F.col("is_question").cast("double"))
            .withColumn("has_number_d", F.col("has_number").cast("double")))


def feature_pipeline():
    """Transformările sunt învățate (fit) DOAR pe setul de antrenare -> fără scurgere spre test."""
    return Pipeline(stages=[
        RegexTokenizer(inputCol="title", outputCol="tokens", pattern="[^a-z0-9']+", gaps=True,
                       toLowercase=True, minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="words"),
        CountVectorizer(inputCol="words", outputCol="tf", vocabSize=10000, minDF=100),
        IDF(inputCol="tf", outputCol="tfidf"),
        StringIndexer(inputCol="domain_cat", outputCol="domain_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["domain_idx", "hour_utc", "day_of_week"],
                      outputCols=["domain_ohe", "hour_ohe", "dow_ohe"], handleInvalid="keep"),
        VectorAssembler(inputCols=LR_NUMERIC + ["domain_ohe", "hour_ohe", "dow_ohe"], outputCol="f_meta"),
        VectorAssembler(inputCols=["f_meta", "tfidf"], outputCol="f_all"),
        VectorAssembler(inputCols=RF_INPUTS, outputCol="f_rf"),
    ])


def evaluate(name, pred):
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    counts = {(int(r["label"]), int(r["prediction"])): r["count"]
              for r in pred.groupBy("label", "prediction").count().collect()}
    tp, fp = counts.get((1, 1), 0), counts.get((0, 1), 0)
    tn, fn = counts.get((0, 0), 0), counts.get((1, 0), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return {
        "model": name,
        "auc_roc": round(ev.evaluate(pred, {ev.metricName: "areaUnderROC"}), 4),
        "auc_pr": round(ev.evaluate(pred, {ev.metricName: "areaUnderPR"}), 4),
        "accuracy": round((tp + tn) / (tp + tn + fp + fn), 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(2 * precision * recall / (precision + recall) if precision + recall else 0.0, 4),
    }


def roc_points(pred, max_rows=150000):
    """Curba ROC calculată local (numpy) pe un eșantion de predicții."""
    n = pred.count()
    pdf = (pred.select(vector_to_array("probability")[1].alias("p"), "label")
           .sample(False, min(1.0, max_rows / n), seed=SEED).toPandas())
    order = np.argsort(-pdf.p.values)
    y = pdf.label.values[order]
    tpr = np.concatenate([[0], np.cumsum(y) / y.sum()])
    fpr = np.concatenate([[0], np.cumsum(1 - y) / (1 - y).sum()])
    step = max(1, len(fpr) // 2000)
    return fpr[::step], tpr[::step]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", type=float, default=1.0, help="fracțiunea din date folosită (implicit: toate)")
    args = ap.parse_args()

    spark = get_spark("O3-B-popularity-model")
    t0 = time.time()
    timings = {}

    data = load_data(spark, args.sample)
    train_raw, test_raw = data.randomSplit([0.8, 0.2], seed=SEED)

    # Primele 30 de surse (calculate pe antrenare); restul devin "other"
    top = [r["domain_group"] for r in
           train_raw.groupBy("domain_group").count().orderBy(F.desc("count")).limit(TOP_DOMAINS).collect()]
    add_cat = lambda df: df.withColumn(
        "domain_cat", F.when(F.col("domain_group").isin(top), F.col("domain_group")).otherwise("other"))
    train_raw, test_raw = add_cat(train_raw), add_cat(test_raw)

    print(">>> Învăț transformările de atribute (tokenizare, TF-IDF, one-hot) pe setul de antrenare")
    t = time.time()
    features = feature_pipeline().fit(train_raw)
    pos_rate = train_raw.agg(F.avg("label")).first()[0]
    # Clasele sunt dezechilibrate (~25% / 75%) -> ponderi ca fiecare clasă să conteze egal
    weight = F.when(F.col("label") == 1, 0.5 / pos_rate).otherwise(0.5 / (1 - pos_rate))
    vectors = ["label", "f_meta", "tfidf", "f_all", "f_rf"]
    # Parquet-ul are doar 12 fișiere -> fără repartiționare am avea ~6 partiții uriașe (~300.000 de rânduri).
    # Repartiționăm coloanele brute (mici) înainte de transformare, iar vectorii rezultați îi păstrăm pe
    # disc (DISK_ONLY): clusterul are doar 8 GB de RAM în total, iar discul e suficient de rapid aici.
    train = (features.transform(train_raw.repartition(32)).select(*vectors).withColumn("w", weight)
             .persist(StorageLevel.DISK_ONLY))
    test = (features.transform(test_raw.repartition(16))
            .select("id", "subreddit", "title", "domain_group", "year", *vectors)
            .persist(StorageLevel.DISK_ONLY))
    n_train, n_test = train.count(), test.count()
    timings["features"] = round(time.time() - t, 1)
    print(f"    antrenare: {n_train:,} rânduri, test: {n_test:,} rânduri, clasa pozitivă: {pos_rate:.1%}")

    results, preds, fitted = [], {}, {}

    # 0. Baseline: prezice mereu 0 -> acuratețe = ponderea clasei negative, AUC = 0.5
    neg_test = test.filter("label = 0").count()
    results.append({"model": "baseline (clasa majoritară)", "auc_roc": 0.5, "auc_pr": round(1 - neg_test / n_test, 4),
                    "accuracy": round(neg_test / n_test, 4), "precision": 0.0, "recall": 0.0, "f1": 0.0})

    def lr(features_col, reg):
        return LogisticRegression(featuresCol=features_col, labelCol="label", weightCol="w",
                                  maxIter=60, regParam=reg, elasticNetParam=0.0)

    # 3. Alegerea lui regParam pentru modelul complet, pe o validare 90/10 din antrenare
    print(">>> Aleg regParam pentru modelul complet (validare 90/10 din antrenare)")
    t = time.time()
    fit_part, val_part = train.randomSplit([0.9, 0.1], seed=SEED)
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    tuning = {}
    for reg in [0.001, 0.01, 0.1]:
        tuning[reg] = round(ev.evaluate(lr("f_all", reg).fit(fit_part).transform(val_part)), 4)
        print(f"    regParam={reg:<7} AUC validare = {tuning[reg]}")
    best_reg = max(tuning, key=tuning.get)
    timings["tuning"] = round(time.time() - t, 1)

    specs = [
        ("LR metadate", "lr_meta", lr("f_meta", best_reg)),
        ("LR titlu (TF-IDF)", "lr_text", lr("tfidf", best_reg)),
        ("LR complet", "lr_all", lr("f_all", best_reg)),
        ("Random Forest (metadate)", "rf_meta",
         RandomForestClassifier(featuresCol="f_rf", labelCol="label", weightCol="w", numTrees=40, maxDepth=10,
                                maxBins=64, subsamplingRate=0.5, seed=SEED)),
    ]
    for title, key, estimator in specs:
        print(f">>> Antrenez {title}")
        t = time.time()
        model = estimator.fit(train)
        pred = model.transform(test).persist(StorageLevel.DISK_ONLY)
        res = evaluate(title, pred)
        timings[key] = round(time.time() - t, 1)
        res["train_seconds"] = timings[key]
        print(f"    AUC={res['auc_roc']}  F1={res['f1']}  ({timings[key]} s)")
        results.append(res)
        preds[key], fitted[key] = pred, model

    # ----------------------------------------------------------------- interpretare
    cv_model, idf_model = features.stages[2], features.stages[3]
    vocab = cv_model.vocabulary
    # efectul prezenței unui cuvânt asupra log-odds = coeficient * idf (tf = 1).
    # Vocabularul e ordonat după frecvență; interpretăm doar primele 3000 de cuvinte, ca graficul să arate
    # tendințe generale, nu termeni rari specifici unui singur subreddit.
    effect = np.array(fitted["lr_text"].coefficients.toArray()) * np.array(idf_model.idf.toArray())
    effect = effect[:3000]
    order = np.argsort(effect)
    top_neg = [(vocab[i], float(effect[i])) for i in order[:15]]
    top_pos = [(vocab[i], float(effect[i])) for i in order[::-1][:15]]
    importances = dict(zip(RF_NAMES, [round(float(v), 4) for v in fitted["rf_meta"].featureImportances.toArray()]))

    # ----------------------------------------------------------------- salvare model + predicții
    print(">>> Salvez pipeline-ul complet (atribute + LR) în HDFS:", MODELS + "/popularity_lr")
    PipelineModel(stages=features.stages + [fitted["lr_all"]]).write().overwrite().save(MODELS + "/popularity_lr")
    print(">>> Salvez predicțiile pe setul de test:", PREDICTIONS)
    (preds["lr_all"]
     .select("id", "subreddit", "title", "year", "domain_group",
             F.col("label").cast("int").alias("label"),
             F.round(vector_to_array("probability")[1], 4).alias("prob_top25"),
             F.col("prediction").cast("int").alias("predicted"))
     .coalesce(4).write.mode("overwrite").parquet(PREDICTIONS))

    metrics = {
        "rows_train": n_train, "rows_test": n_test, "positive_rate_train": round(pos_rate, 4),
        "sample_fraction": args.sample, "regparam_validation_auc": {str(k): v for k, v in tuning.items()},
        "best_regparam": best_reg, "vocabulary_size": len(vocab), "top_domains_used": top,
        "models": results, "words_most_positive": top_pos, "words_most_negative": top_neg,
        "rf_feature_importance": importances, "seconds": timings, "total_seconds": round(time.time() - t0, 1),
    }
    save_json(metrics, "scenario_b", "metrics.json")
    with open(results_path("scenario_b", "model_comparison.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["model", "auc_roc", "auc_pr", "accuracy", "precision", "recall", "f1",
                                           "train_seconds"])
        w.writeheader()
        w.writerows(results)

    # ----------------------------------------------------------------- grafice
    ps.apply()
    fig, ax = plt.subplots(figsize=(6.5, 6))
    for i, (title, key, _) in enumerate(specs):
        fpr, tpr = roc_points(preds[key])
        auc = next(r["auc_roc"] for r in results if r["model"] == title)
        ax.plot(fpr, tpr, color=ps.SERIES[i], label=f"{title}  (AUC {auc:.3f})")
    ax.plot([0, 1], [0, 1], color=ps.INK2, linestyle="--", linewidth=1, label="la întâmplare (AUC 0.500)")
    ax.set_xlabel("Rata fals-pozitivelor")
    ax.set_ylabel("Rata adevărat-pozitivelor (recall)")
    ax.set_title("Curbe ROC pe setul de test")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.legend(loc="lower right", fontsize=9)
    ps.save(fig, results_path("scenario_b", "roc_curves.png"))

    words = top_neg[::-1] + top_pos[::-1]
    fig, ax = plt.subplots(figsize=(8, 8))
    vals = [v for _, v in words]
    ax.barh([w for w, _ in words], vals, color=[ps.POSITIVE if v > 0 else ps.NEGATIVE for v in vals], height=0.7)
    ax.axvline(0, color=ps.AXIS, linewidth=1)
    ax.set_xlabel("Efectul cuvântului asupra șansei de top 25% (log-odds)")
    ax.set_title("Cuvinte frecvente din titlu care cresc (albastru) sau scad (roșu) șansele")
    ax.grid(axis="y", visible=False)
    ps.save(fig, results_path("scenario_b", "top_words.png"))

    imp = sorted(importances.items(), key=lambda kv: kv[1])
    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.barh([k for k, _ in imp], [v for _, v in imp], color=ps.SERIES[0], height=0.65)
    ax.bar_label(bars, fmt="%.3f", padding=3, fontsize=9)
    ax.set_title("Random Forest: importanța atributelor")
    ax.grid(axis="y", visible=False)
    ax.margins(x=0.15)
    ps.save(fig, results_path("scenario_b", "rf_feature_importance.png"))

    print(f">>> Gata în {metrics['total_seconds']} s")
    spark.stop()


if __name__ == "__main__":
    main()
