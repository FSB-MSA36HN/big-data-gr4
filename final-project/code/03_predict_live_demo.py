#!/usr/bin/env python3
"""
03_predict_live_demo.py
Stage 3: Live Defense Inference Demo (Single Custom Reviews + Simulated Micro-Batch Streaming)

Loads the saved watertight PySpark PipelineModel from:
  /workspace/big-data-final-project/models/best_sentiment_pipeline_model

Usage:
  python 03_predict_live_demo.py
"""

import json
import os
import sys
import time

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BASE_DIR = "/workspace/big-data-final-project"
MODEL_DIR = os.path.join(BASE_DIR, "models", "best_sentiment_pipeline_model")
DATA_PATH = os.path.join(BASE_DIR, "data", "ecommerce_reviews_25k.csv")
OUT_DIR = os.path.join(BASE_DIR, "outputs")


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("FSB-BigData-Sentiment-Live-Demo")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def add_derived_columns(df):
    return (
        df.withColumn(
            "clean_text",
            F.lower(F.regexp_replace(F.col("review_text"), r"[^a-zA-Z0-9\s']", " "))
        )
        .withColumn(
            "review_word_count",
            F.size(F.split(F.trim(F.col("clean_text")), r"\s+")).cast("double")
        )
        .withColumn(
            "exclamation_count",
            (F.length(F.col("review_text")) - F.length(F.regexp_replace(F.col("review_text"), "!", ""))).cast("double")
        )
        .withColumn("helpful_votes", F.col("helpful_votes").cast("double"))
    )


def main():
    t0 = time.perf_counter()
    spark = build_spark()
    print("=" * 78)
    print("  FSB BIG DATA FINAL PROJECT — LIVE SENTIMENT ANALYSIS DEMO (APACHE SPARK)")
    print("=" * 78)

    t_load = time.perf_counter()
    model = PipelineModel.load(MODEL_DIR)
    print(f"[OK] Loaded saved watertight PipelineModel in {time.perf_counter() - t_load:.2f}s")
    print(f"     Pipeline stages ({len(model.stages)}): {[type(s).__name__ for s in model.stages]}")

    # ------------------------------------------------------------------
    # DEMO 1: Custom Product Reviews (Clear, Negation, Contrast, Sarcasm)
    # ------------------------------------------------------------------
    custom_reviews = [
        ("DEMO-01", "Electronics", "Yes", 4.0, "Positive (Clear)",
         "Amazing wireless earbuds! The battery life is outstanding and bluetooth pairing was effortless. Totally worth every penny."),
        ("DEMO-02", "Home & Kitchen", "Yes", 7.0, "Negative (Clear)",
         "Terrible blender. It leaked on the first use and the motor stopped working after three days. Total waste of money, requesting a refund."),
        ("DEMO-03", "Books & Media", "Yes", 2.0, "Positive (Negation)",
         "Not bad at all! Nothing to complain about with this programming guide — couldn't be happier with the clear examples."),
        ("DEMO-04", "Fashion & Apparel", "No", 5.0, "Negative (Negation)",
         "Not worth the price at all. The stitching is not durable and I would not recommend this jacket to anyone."),
        ("DEMO-05", "Electronics", "Yes", 3.0, "Positive (Contrast)",
         "The outer box arrived slightly dented and setup took a bit longer, but once running the sound clarity is fantastic and reliable."),
        ("DEMO-06", "Sports & Outdoors", "Yes", 6.0, "Negative (Contrast)",
         "I really liked the sleek design and fast shipping, however the strap broke within a week and feels completely unreliable."),
        ("DEMO-07", "Beauty & Personal Care", "No", 1.0, "Negative (Sarcasm — Hard Case)",
         "Looks amazing sitting on my shelf because the pump refuses to work. What a brilliant way to waste money."),
        ("DEMO-08", "Home & Kitchen", "Yes", 0.0, "Positive (Subtle)",
         "Simple, practical stainless steel kettle that does exactly what it claims without fuss. Solid durability for daily routine."),
    ]

    demo_schema = StructType([
        StructField("review_id", StringType(), False),
        StructField("product_category", StringType(), False),
        StructField("verified_purchase", StringType(), False),
        StructField("helpful_votes", DoubleType(), False),
        StructField("case_type", StringType(), False),
        StructField("review_text", StringType(), False),
    ])

    demo_df = add_derived_columns(spark.createDataFrame(custom_reviews, schema=demo_schema))
    t_inf = time.perf_counter()
    preds = model.transform(demo_df).select(
        "review_id", "case_type", "product_category", "prediction", "probability", "review_text"
    ).collect()
    inf_ms = (time.perf_counter() - t_inf) * 1000.0

    print(f"\n--- DEMO 1: Custom Reviews Batch Inference ({len(preds)} reviews in {inf_ms:.1f} ms) ---")
    demo_records = []
    for r in preds:
        pred_label = "POSITIVE" if int(r["prediction"]) == 1 else "NEGATIVE"
        prob_pos = float(r["probability"][1])
        conf = prob_pos if pred_label == "POSITIVE" else (1.0 - prob_pos)
        print(f"[{r['review_id']}] {r['case_type']:30s} -> Pred: {pred_label:8s} (Conf: {conf*100:5.1f}%)")
        print(f"          Text: {r['review_text'][:95]}...")
        demo_records.append({
            "review_id": r["review_id"],
            "case_type": r["case_type"],
            "predicted": pred_label,
            "prob_positive": round(prob_pos, 4),
            "confidence_pct": round(conf * 100, 1),
        })

    # ------------------------------------------------------------------
    # DEMO 2: Simulated Real-Time Micro-Batch Monitoring (5 Batches)
    # ------------------------------------------------------------------
    print("\n--- DEMO 2: Simulated Micro-Batch Sentiment Monitoring (Alert Threshold: Neg > 45%) ---")
    raw_all = spark.read.csv(DATA_PATH, header=True, inferSchema=True, quote='"', escape='"').drop("rating")
    raw_all = add_derived_columns(raw_all)

    batch_summaries = []
    categories_stream = ["Electronics", "Home & Kitchen", "Fashion & Apparel", "Books & Media", "Beauty & Personal Care"]
    for idx, cat in enumerate(categories_stream, start=1):
        t_b = time.perf_counter()
        batch_df = raw_all.filter(F.col("product_category") == cat).limit(200)
        b_preds = model.transform(batch_df)
        stats = b_preds.agg(
            F.count("*").alias("n"),
            F.avg("prediction").alias("pos_rate"),
        ).collect()[0]
        b_ms = (time.perf_counter() - t_b) * 1000.0
        pos_pct = float(stats["pos_rate"]) * 100.0
        neg_pct = 100.0 - pos_pct
        alert = "ALERT: HIGH NEGATIVE SPIKE!" if neg_pct > 45.0 else "NORMAL"
        print(
            f"Batch #{idx} | Category: {cat:22s} | n={stats['n']:3d} | "
            f"Pos={pos_pct:5.1f}% | Neg={neg_pct:5.1f}% | {b_ms:6.1f} ms | Status: {alert}"
        )
        batch_summaries.append({
            "batch": idx,
            "category": cat,
            "n": int(stats["n"]),
            "pos_pct": round(pos_pct, 1),
            "neg_pct": round(neg_pct, 1),
            "latency_ms": round(b_ms, 1),
            "status": alert,
        })

    with open(os.path.join(OUT_DIR, "live_demo_results.json"), "w", encoding="utf-8") as f:
        json.dump({"custom_reviews": demo_records, "micro_batches": batch_summaries}, f, indent=2)

    spark.stop()
    print(f"\n[DONE] Live demo completed cleanly in {time.perf_counter() - t0:.2f}s.")


if __name__ == "__main__":
    main()
