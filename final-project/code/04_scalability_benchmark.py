#!/usr/bin/env python3
"""Stage 4: how pipeline fit time reacts to partitions and data volume (run it on an idle machine).

Each setting is timed REPEATS times in shuffled order after a warm-up fit, and the median is reported.
--plot-only redraws fig5 from the saved JSON. The larger volumes are copies of the same reviews: they measure compute cost, not model quality.
"""
import json
import random
import statistics
import sys
import time

from sentiment_common import (
    LABEL, OUT_DIR, SEED, add_class_weight, build_feature_stages, build_spark, preprocess, read_reviews,
)

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import functions as F

REPEATS = 3
PARTITIONS = [1, 2, 4, 8]
COPIES = [1, 2, 4, 8]


def main():
    spark = build_spark("FSB-Sentiment-Scalability")
    cores = spark.sparkContext.defaultParallelism
    params = json.loads((OUT_DIR / "model_metrics.json").read_text(encoding="utf-8"))["best_params"]
    base, _ = add_class_weight(preprocess(read_reviews(spark).filter(F.col(LABEL) >= 0)))
    base = base.cache()

    def timed_fit(copies, partitions):
        data = base.withColumn("_copy", F.explode(F.sequence(F.lit(1), F.lit(copies)))).repartition(partitions).cache()
        rows = data.count()
        pipe = Pipeline(stages=build_feature_stages() + [LogisticRegression(
            featuresCol="features", labelCol=LABEL, weightCol="class_weight", maxIter=30,
            regParam=params["regParam"], elasticNetParam=params["elasticNetParam"])])
        t0 = time.perf_counter(); pipe.fit(data); sec = time.perf_counter() - t0
        data.unpersist(blocking=True)
        return rows, sec

    timed_fit(1, cores)  # warm-up: JVM and code generation
    jobs = {("partition", p): (1, p) for p in PARTITIONS}
    jobs.update({("volume", c): (c, cores) for c in COPIES})
    runs = [key for key in jobs for _ in range(REPEATS)]
    random.Random(SEED).shuffle(runs)
    times, rows = {k: [] for k in jobs}, {}
    for key in runs:
        rows[key], sec = timed_fit(*jobs[key]); times[key].append(sec)
        print(key, f"{sec:.2f}s", flush=True)

    def record(kind, field, value):
        key = (kind, value); med = statistics.median(times[key])
        return {field: value, "rows": rows[key], "median_sec": round(med, 2),
                "runs_sec": [round(t, 2) for t in times[key]], "rows_per_sec": round(rows[key] / med, 1)}
    part = [record("partition", "partitions", p) for p in PARTITIONS]
    vol = [record("volume", "copies", c) for c in COPIES]
    for r in part:
        r["speedup"] = round(part[0]["median_sec"] / r["median_sec"], 2)
    (OUT_DIR / "scalability_benchmark.json").write_text(json.dumps({
        "spark_version": spark.version, "master": spark.sparkContext.master, "cores": cores, "repeats": REPEATS,
        "partition_benchmark": part, "volume_benchmark": vol}, indent=2), encoding="utf-8")
    spark.stop()
    plot(part, vol, cores)


def plot(part, vol, cores):
    grid = json.loads((OUT_DIR / "model_metrics.json").read_text(encoding="utf-8"))["cv_grid"]
    regs = sorted({g["regParam"] for g in grid}); ens = sorted({g["elasticNetParam"] for g in grid})
    mat = [[next(g["cv_negative_f1"] for g in grid if g["regParam"] == r and g["elasticNetParam"] == e) for e in ens]
           for r in regs]
    flat = [v for row in mat for v in row]; mid = (min(flat) + max(flat)) / 2
    fig, (a, b, c) = plt.subplots(1, 3, figsize=(15.5, 5.2))
    a.imshow(mat, cmap="YlGnBu", aspect="auto")
    a.set_xticks(range(len(ens)), [f"{e} (Ridge)" if e == 0 else f"{e} (ElasticNet)" for e in ens])
    a.set_yticks(range(len(regs)), regs); a.set_ylabel("regParam (λ)")
    a.set_title("A. 3-fold CV: F1 of Negative class", fontweight="bold")
    for i, row in enumerate(mat):
        for j, v in enumerate(row):
            a.text(j, i, f"{v:.4f}", ha="center", va="center", fontweight="bold", color="white" if v > mid else "#0F172A")

    def spread(rs):
        return [[r["median_sec"] - min(r["runs_sec"]) for r in rs], [max(r["runs_sec"]) - r["median_sec"] for r in rs]]
    b.bar([str(r["partitions"]) for r in part], [r["median_sec"] for r in part], yerr=spread(part), capsize=5, color="#0D9488")
    for i, r in enumerate(part):
        b.text(i, max(r["runs_sec"]) + 0.2, f"{r['median_sec']:.1f}s", ha="center", fontweight="bold")
    b.set_ylim(0, max(max(r["runs_sec"]) for r in part) * 1.12)
    b.set_xlabel("Partitions"); b.set_ylabel("Pipeline fit time (s)")
    b.set_title(f"B. {part[0]['rows']:,} reviews, {cores} threads", fontweight="bold")
    c.errorbar([r["rows"] / 1000 for r in vol], [r["median_sec"] for r in vol], yerr=spread(vol), marker="o", capsize=5, color="#2563EB")
    for r in vol:
        c.annotate(f"{r['median_sec']:.1f}s", (r["rows"] / 1000, r["median_sec"]), xytext=(6, -14), textcoords="offset points", fontweight="bold")
    c.set_ylim(0); c.set_xlim(0, vol[-1]["rows"] / 1000 * 1.15); c.set_xlabel("Rows (thousands, replicated data)"); c.set_ylabel("Pipeline fit time (s)")
    c.set_title("C. Data volume", fontweight="bold"); c.grid(alpha=0.3)
    fig.suptitle("Bars and points: median of 3 runs; whiskers: min and max", fontsize=10)
    fig.tight_layout(); fig.savefig(OUT_DIR / "fig5_cv_hyperparameter_and_scalability.png", dpi=200); plt.close(fig)


if __name__ == "__main__":
    if "--plot-only" in sys.argv:
        saved = json.loads((OUT_DIR / "scalability_benchmark.json").read_text(encoding="utf-8"))
        plot(saved["partition_benchmark"], saved["volume_benchmark"], saved["cores"])
    else:
        main()
