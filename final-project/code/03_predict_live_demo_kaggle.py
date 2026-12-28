#!/usr/bin/env python3
"""Live demo: load the saved PipelineModel, score custom reviews and simulated batches of unseen reviews."""
import json
import time

from sentiment_common import (
    LABEL, MODEL_PATH, OUT_DIR, ROOT, build_spark, preprocess, read_reviews, split_train_test,
)
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

ALERT_THRESHOLD = 25.0  # % predicted negative; about 1.5-2x the usual level of this shop
CUSTOM = [
    ("DEMO-01", "Dresses", "General", "Positive (clear)", 1, "Amazing dress! The fabric is beautiful and comfortable. Totally worth every penny."),
    ("DEMO-02", "Intimate", "Initmates", "Negative (negation)", 0, "Not worth the price at all. The stitching is not durable and I would not recommend it."),
    ("DEMO-03", "Jackets", "General", "Negative (contrast)", 0, "I liked the color, however the jacket shrank after one wash and feels poorly made."),
    ("DEMO-04", "Tops", "General", "Positive (subtle)", 1, "Simple, practical top that fits well and feels comfortable for daily wear."),
]


def main():
    if not (ROOT / "models" / "best_sentiment_pipeline_model").exists():
        raise FileNotFoundError("Chưa có model. Hãy chạy trước: python code/02_train_evaluate_pipeline.py")
    spark = build_spark("FSB-Sentiment-Live-Demo", shuffle_partitions=4)
    t = time.perf_counter()
    model = PipelineModel.load(MODEL_PATH)
    load_sec = time.perf_counter() - t
    print(f"[OK] Loaded PipelineModel ({len(model.stages)} stages) in {load_sec:.2f}s")

    print("--- DEMO 1: custom reviews ---")
    rows = [(a, b, c, d, y, text, 0, 0, 0) for a, b, c, d, y, text in CUSTOM]
    custom = spark.createDataFrame(rows, "review_id string, product_category string, division_name string, case_type string, "
                                         "expected int, review_text string, helpful_votes int, rating int, recommended_ind int")
    records = []
    for r in model.transform(preprocess(custom)).orderBy("review_id").collect():
        pred = int(r.prediction); conf = float(r.probability[pred]) * 100
        label = "POSITIVE" if pred else "NEGATIVE"; ok = pred == r.expected
        print(f"[{r.review_id}] {r.case_type:20s} -> {label} ({conf:.1f}%) {'OK' if ok else 'WRONG'}")
        records.append({"review_id": r.review_id, "case_type": r.case_type, "predicted": label,
                        "confidence_pct": round(conf, 1), "correct": ok})

    print("--- DEMO 2: simulated batches (held-out reviews only, never used for training) ---")
    _, unseen = split_train_test(preprocess(read_reviews(spark).filter(F.col(LABEL) >= 0)))
    unseen = unseen.cache(); unseen.count()
    batches = []
    for dept in ["Bottoms", "Dresses", "Intimate", "Jackets", "Tops"]:
        t = time.perf_counter()
        batch = unseen.filter(F.col("product_category") == dept).orderBy("review_id").limit(200)
        s = model.transform(batch).agg(F.count("*").alias("n"), F.avg(1 - F.col("prediction")).alias("pred"),
                                       F.avg(1 - F.col(LABEL)).alias("actual")).first()
        ms = (time.perf_counter() - t) * 1000
        status = "ALERT" if s.pred * 100 > ALERT_THRESHOLD else "NORMAL"
        print(f"{dept:10s} n={s.n:3d} predicted negative={s.pred:.1%} actual={s.actual:.1%} {ms:.0f} ms {status}")
        batches.append({"department": dept, "n": s.n, "predicted_neg_pct": round(s.pred * 100, 1),
                        "actual_neg_pct": round(s.actual * 100, 1), "latency_ms": round(ms), "status": status})
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "live_demo_results.json").write_text(json.dumps({
        "model_load_sec": round(load_sec, 2), "alert_threshold_pct": ALERT_THRESHOLD,
        "custom_reviews": records, "simulated_batches": batches}, indent=2), encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
