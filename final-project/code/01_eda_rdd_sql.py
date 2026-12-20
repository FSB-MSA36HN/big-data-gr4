#!/usr/bin/env python3
"""
01_eda_rdd_sql.py
Stage 1: Distributed Exploratory Data Analysis with PySpark RDDs, DataFrames, and Spark SQL.

Course Concepts Demonstrated:
- SparkSession & explicit StructType/StructField schema (Ch. 3 DataFrames & ML Ch. 1)
- PySpark RDD transformations: flatMap, filter, map, reduceByKey, sortBy (Ch. 2 RDD)
- PySpark DataFrames & Spark SQL temp views: createOrReplaceTempView, spark.sql (Ch. 3 DataFrames)
- Visualization via matplotlib/seaborn after distributed aggregation (Ch. 3 Visualization)
"""

import json
import os
import re
import sys
import time

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

BASE_DIR = "/workspace/big-data-final-project"
DATA_PATH = os.path.join(BASE_DIR, "data", "ecommerce_reviews_25k.csv")
OUT_DIR = os.path.join(BASE_DIR, "outputs")
os.makedirs(OUT_DIR, exist_ok=True)

STOPWORDS = {
    "the", "and", "for", "this", "that", "with", "was", "have", "from", "are",
    "but", "not", "you", "your", "all", "its", "had", "has", "out", "very",
    "just", "about", "after", "more", "than", "into", "when", "they", "them",
    "will", "can", "been", "were", "only", "also", "one", "two", "three",
    "bought", "ordered", "used", "using", "item", "product", "purchase",
    "make", "made", "really", "actually", "overall", "almost", "even", "much",
    "some", "there", "their", "what", "which", "while", "because", "though",
    "would", "could", "should", "still", "first", "days", "week", "weeks",
    "month", "day", "time", "home", "sale", "business", "previous", "online",
    "reviews", "several", "reading", "replacement", "weekend", "mostly",
    "occasionally", "traveling", "shipping", "took", "feels", "feel", "looked",
}


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("FSB-BigData-Sentiment-EDA-RDD-SQL")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main():
    t0 = time.perf_counter()
    spark = build_spark()
    sc = spark.sparkContext
    print(f"Spark Version: {spark.version} | Master: {sc.master} | Default Parallelism: {sc.defaultParallelism}")

    # Explicit StructType schema (Course: Machine Learning & Spark Ch. 1)
    schema = StructType([
        StructField("review_id", StringType(), False),
        StructField("product_category", StringType(), False),
        StructField("verified_purchase", StringType(), False),
        StructField("review_date", StringType(), False),
        StructField("helpful_votes", IntegerType(), False),
        StructField("rating", IntegerType(), False),
        StructField("review_text", StringType(), False),
        StructField("sentiment_label", IntegerType(), False),
    ])

    df = spark.read.csv(DATA_PATH, header=True, schema=schema, quote='"', escape='"')
    df = df.withColumn("word_count", F.size(F.split(F.trim(F.col("review_text")), r"\s+")))
    df = df.withColumn("char_count", F.length(F.col("review_text")))
    df = df.withColumn("review_month", F.substring(F.col("review_date"), 1, 7))
    df.cache()

    total_rows = df.count()
    print(f"Loaded {total_rows:,} rows across {df.rdd.getNumPartitions()} partitions.")
    df.printSchema()

    # ------------------------------------------------------------------
    # PART A: PySpark RDD Distributed Word Frequency (Ch. 2 RDD)
    # ------------------------------------------------------------------
    print("\n--- PART A: PySpark RDD Word Frequency Analysis ---")
    t_rdd = time.perf_counter()
    reviews_rdd = df.select("sentiment_label", "review_text").rdd

    def tokenize_clean(text: str):
        tokens = re.findall(r"[a-z]{3,}", text.lower())
        return [w for w in tokens if w not in STOPWORDS]

    pos_top = (
        reviews_rdd
        .filter(lambda row: row[0] == 1)
        .flatMap(lambda row: tokenize_clean(row[1]))
        .map(lambda w: (w, 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda kv: kv[1], ascending=False)
        .take(15)
    )

    neg_top = (
        reviews_rdd
        .filter(lambda row: row[0] == 0)
        .flatMap(lambda row: tokenize_clean(row[1]))
        .map(lambda w: (w, 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda kv: kv[1], ascending=False)
        .take(15)
    )
    rdd_elapsed = time.perf_counter() - t_rdd
    print(f"RDD word count completed in {rdd_elapsed:.2f}s")
    print("Top 10 Positive words (RDD):", pos_top[:10])
    print("Top 10 Negative words (RDD):", neg_top[:10])

    # ------------------------------------------------------------------
    # PART B: Spark SQL Analytics (Ch. 3 DataFrames & Spark SQL)
    # ------------------------------------------------------------------
    print("\n--- PART B: Spark SQL Analytical Queries ---")
    df.createOrReplaceTempView("reviews")

    q_overall = spark.sql("""
        SELECT
            sentiment_label,
            COUNT(*) AS review_count,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_share,
            ROUND(AVG(word_count), 2) AS avg_words,
            ROUND(AVG(char_count), 2) AS avg_chars,
            ROUND(AVG(helpful_votes), 2) AS avg_helpful,
            ROUND(AVG(rating), 2) AS avg_rating
        FROM reviews
        GROUP BY sentiment_label
        ORDER BY sentiment_label DESC
    """).toPandas()
    print("\n1) Overall Sentiment Distribution:")
    print(q_overall.to_string(index=False))

    q_category = spark.sql("""
        SELECT
            product_category,
            COUNT(*) AS total_reviews,
            SUM(sentiment_label) AS pos_reviews,
            COUNT(*) - SUM(sentiment_label) AS neg_reviews,
            ROUND(AVG(sentiment_label) * 100.0, 2) AS pos_rate_pct,
            ROUND(AVG(rating), 2) AS avg_rating,
            ROUND(AVG(word_count), 1) AS avg_words
        FROM reviews
        GROUP BY product_category
        ORDER BY total_reviews DESC
    """).toPandas()
    print("\n2) Breakdown by Product Category:")
    print(q_category.to_string(index=False))

    q_verified = spark.sql("""
        SELECT
            verified_purchase,
            COUNT(*) AS total_reviews,
            ROUND(AVG(sentiment_label) * 100.0, 2) AS pos_rate_pct,
            ROUND(AVG(rating), 2) AS avg_rating,
            ROUND(AVG(helpful_votes), 2) AS avg_helpful
        FROM reviews
        GROUP BY verified_purchase
        ORDER BY verified_purchase DESC
    """).toPandas()
    print("\n3) Verified vs Unverified Purchase:")
    print(q_verified.to_string(index=False))

    q_monthly = spark.sql("""
        SELECT
            review_month,
            COUNT(*) AS total_reviews,
            ROUND(AVG(sentiment_label) * 100.0, 2) AS pos_rate_pct
        FROM reviews
        GROUP BY review_month
        ORDER BY review_month ASC
    """).toPandas()

    # ------------------------------------------------------------------
    # PART C: Save EDA Summary JSON
    # ------------------------------------------------------------------
    summary = {
        "spark_version": spark.version,
        "total_rows": int(total_rows),
        "rdd_elapsed_sec": round(rdd_elapsed, 3),
        "overall": q_overall.to_dict(orient="records"),
        "by_category": q_category.to_dict(orient="records"),
        "by_verified": q_verified.to_dict(orient="records"),
        "monthly": q_monthly.to_dict(orient="records"),
        "rdd_top_positive_words": [{"word": w, "count": int(c)} for w, c in pos_top],
        "rdd_top_negative_words": [{"word": w, "count": int(c)} for w, c in neg_top],
    }
    with open(os.path.join(OUT_DIR, "eda_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, default=float)

    # ------------------------------------------------------------------
    # PART D: Publication-Quality Charts (300 DPI, zero overlap)
    # ------------------------------------------------------------------
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.8,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "xtick.labelsize": 9,
        "ytick.labelsize": 9,
    })

    NAVY = "#0F172A"
    TEAL = "#0D9488"
    CORAL = "#E11D48"
    BLUE = "#2563EB"
    SLATE = "#64748B"
    AMBER = "#D97706"

    # --- Figure 1: 2x2 EDA Dashboard ---
    fig, axes = plt.subplots(2, 2, figsize=(13.5, 9.2), dpi=300)
    fig.patch.set_facecolor("white")
    fig.suptitle(
        "Exploratory Data Analysis — E-Commerce Reviews Corpus (N = 25,000 | Spark SQL)",
        fontsize=14.5, fontweight="bold", color=NAVY, y=0.98
    )

    # (1,1) Overall Sentiment Distribution
    ax = axes[0, 0]
    labels = ["Positive (1)", "Negative (0)"]
    counts = [
        int(q_overall.loc[q_overall["sentiment_label"] == 1, "review_count"].values[0]),
        int(q_overall.loc[q_overall["sentiment_label"] == 0, "review_count"].values[0]),
    ]
    pcts = [c / total_rows * 100 for c in counts]
    bars = ax.bar(labels, counts, color=[TEAL, CORAL], width=0.52, edgecolor="white", linewidth=1.2)
    ax.set_title("A. Overall Sentiment Class Balance", color=NAVY, pad=10)
    ax.set_ylabel("Number of Reviews")
    ax.set_ylim(0, max(counts) * 1.18)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.set_axisbelow(True)
    for bar, c, p in zip(bars, counts, pcts):
        ax.text(
            bar.get_x() + bar.get_width() / 2, c + 350,
            f"{c:,}\n({p:.2f}%)", ha="center", va="bottom",
            fontsize=9.5, fontweight="bold", color=NAVY
        )

    # (1,2) Category Volume & Positive Rate
    ax = axes[0, 1]
    cat_df = q_category.sort_values("pos_rate_pct", ascending=True)
    y_pos = np.arange(len(cat_df))
    bars = ax.barh(y_pos, cat_df["pos_rate_pct"].astype(float), color=BLUE, height=0.58, alpha=0.9)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(cat_df["product_category"])
    ax.set_xlabel("Positive Sentiment Rate (%)")
    ax.set_title("B. Positive Sentiment Rate by Category", color=NAVY, pad=10)
    ax.set_xlim(0, 94)
    ax.axvline(58.72, color=AMBER, linestyle="--", linewidth=1.3, label="Corpus Avg (58.7%)")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    ax.set_axisbelow(True)
    for bar, rate, tot in zip(bars, cat_df["pos_rate_pct"].astype(float), cat_df["total_reviews"]):
        ax.text(
            rate + 1.0, bar.get_y() + bar.get_height() / 2,
            f"{rate:.1f}% (n={tot:,})", va="center", ha="left",
            fontsize=8.5, fontweight="bold", color=NAVY
        )
    ax.set_ylim(-0.6, 6.45)
    ax.legend(loc="upper right", frameon=True, fontsize=8.3)

    # (2,1) Monthly Volume Trend (2024-2025)
    ax = axes[1, 0]
    x_m = np.arange(len(q_monthly))
    ax.plot(x_m, q_monthly["total_reviews"], color=TEAL, marker="o", linewidth=2.2, markersize=4.5)
    ax.fill_between(x_m, q_monthly["total_reviews"], color=TEAL, alpha=0.14)
    ax.set_title("C. Monthly Review Volume Trend (2024–2025)", color=NAVY, pad=10)
    ax.set_ylabel("Monthly Reviews")
    ax.set_xticks(x_m[::3])
    ax.set_xticklabels(q_monthly["review_month"].iloc[::3], rotation=30, ha="right")
    ax.set_ylim(0, q_monthly["total_reviews"].max() * 1.18)
    ax.grid(True, linestyle="--", alpha=0.4)
    # Annotate Q4 holiday peaks
    peak_idx = int(q_monthly["total_reviews"].idxmax())
    peak_val = int(q_monthly.loc[peak_idx, "total_reviews"])
    peak_mo = q_monthly.loc[peak_idx, "review_month"]
    ax.annotate(
        f"Holiday Peak\n{peak_mo}: {peak_val:,}",
        xy=(peak_idx, peak_val), xytext=(peak_idx - 5.5, peak_val + 140),
        arrowprops=dict(arrowstyle="->", color=CORAL, lw=1.2),
        fontsize=8.5, fontweight="bold", color=CORAL
    )

    # (2,2) Verified vs Unverified Purchase Sentiment
    ax = axes[1, 1]
    v_labels = [f"Verified: {v}\n(n={n:,})" for v, n in zip(q_verified["verified_purchase"], q_verified["total_reviews"])]
    pos_rates = q_verified["pos_rate_pct"].astype(float).values
    neg_rates = 100.0 - pos_rates
    x_v = np.arange(len(v_labels))
    w = 0.34
    b1 = ax.bar(x_v - w/2, pos_rates, width=w, label="Positive (%)", color=TEAL)
    b2 = ax.bar(x_v + w/2, neg_rates, width=w, label="Negative (%)", color=CORAL)
    ax.set_xticks(x_v)
    ax.set_xticklabels(v_labels)
    ax.set_ylabel("Share of Reviews (%)")
    ax.set_ylim(0, 78)
    ax.set_title("D. Sentiment by Verified Purchase Status", color=NAVY, pad=10)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.set_axisbelow(True)
    for bar in list(b1) + list(b2):
        h = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2, h + 1.2, f"{h:.1f}%", ha="center", va="bottom", fontsize=9, fontweight="bold", color=NAVY)
    ax.legend(loc="upper right", frameon=True, fontsize=8.5)

    for a in axes.flat:
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig1_path = os.path.join(OUT_DIR, "fig1_eda_sentiment_and_categories.png")
    fig.savefig(fig1_path, dpi=300)
    plt.close(fig)
    print(f"Saved {fig1_path}")

    # --- Figure 2: RDD Top Words Comparison ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 6.2), dpi=300)
    fig.patch.set_facecolor("white")
    fig.suptitle(
        "Distributed Word Frequency via PySpark RDD (flatMap → filter → reduceByKey)",
        fontsize=14, fontweight="bold", color=NAVY, y=0.97
    )

    pos_words = [w for w, _ in pos_top][::-1]
    pos_vals = [c for _, c in pos_top][::-1]
    ax1.barh(pos_words, pos_vals, color=TEAL, height=0.68, alpha=0.92)
    ax1.set_title("Top 15 Words — Positive Reviews", color=TEAL, pad=10)
    ax1.set_xlabel("Token Count (RDD reduceByKey)")
    ax1.set_xlim(0, max(pos_vals) * 1.18)
    ax1.grid(axis="x", linestyle="--", alpha=0.4)
    ax1.set_axisbelow(True)
    for i, v in enumerate(pos_vals):
        ax1.text(v + max(pos_vals)*0.015, i, f"{v:,}", va="center", fontsize=8.5, fontweight="bold", color=NAVY)

    neg_words = [w for w, _ in neg_top][::-1]
    neg_vals = [c for _, c in neg_top][::-1]
    ax2.barh(neg_words, neg_vals, color=CORAL, height=0.68, alpha=0.92)
    ax2.set_title("Top 15 Words — Negative Reviews", color=CORAL, pad=10)
    ax2.set_xlabel("Token Count (RDD reduceByKey)")
    ax2.set_xlim(0, max(neg_vals) * 1.18)
    ax2.grid(axis="x", linestyle="--", alpha=0.4)
    ax2.set_axisbelow(True)
    for i, v in enumerate(neg_vals):
        ax2.text(v + max(neg_vals)*0.015, i, f"{v:,}", va="center", fontsize=8.5, fontweight="bold", color=NAVY)

    for a in (ax1, ax2):
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0, 0, 1, 0.92])
    fig2_path = os.path.join(OUT_DIR, "fig2_top_words_rdd_comparison.png")
    fig.savefig(fig2_path, dpi=300)
    plt.close(fig)
    print(f"Saved {fig2_path}")

    spark.stop()
    print(f"\n01_eda_rdd_sql.py finished cleanly in {time.perf_counter() - t0:.2f}s.")


if __name__ == "__main__":
    main()
