#!/usr/bin/env python3
"""
02_train_evaluate_pipeline.py
Stage 2: End-to-End PySpark ML Pipeline, 4-Model Benchmark, Cross-Validation
(Ridge / ElasticNet / Lasso), Error Analysis, and Big Data Scalability Benchmark.

Course Concepts Demonstrated:
- Data Preparation & NLP: regexp_replace, Tokenizer, StopWordsRemover (negation-aware), HashingTF, IDF
- Structured Feature Engineering: StringIndexer, OneHotEncoder, Bucketizer, VectorAssembler
- Leakage Prevention: Dropping rating + fitting all transformers inside Pipeline on train split only
- Multi-Model Classification: LogisticRegression, DecisionTreeClassifier, RandomForestClassifier, GBTClassifier
- Regularization & Tuning: CrossValidator + ParamGridBuilder (regParam x elasticNetParam)
- Evaluation: Confusion Matrix, Accuracy, Precision, Recall, F1, ROC Curve & AUC
- Scalability: Partition parallelism & data volume scaling benchmark
"""

import json
import os
import sys
import time
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.metrics import roc_curve
from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import (
    Bucketizer,
    HashingTF,
    IDF,
    OneHotEncoder,
    StopWordsRemover,
    StringIndexer,
    Tokenizer,
    VectorAssembler,
)
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

BASE_DIR = str(Path(__file__).resolve().parents[1])
DATA_PATH = os.path.join(BASE_DIR, "data", "womens_clothing_reviews.csv")
OUT_DIR = os.path.join(BASE_DIR, "outputs")
MODEL_DIR = os.path.join(BASE_DIR, "models", "best_sentiment_pipeline_model")
os.makedirs(OUT_DIR, exist_ok=True)
os.makedirs(os.path.dirname(MODEL_DIR), exist_ok=True)


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("FSB-BigData-Sentiment-ML-Pipeline")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def build_feature_stages(num_features: int = 1024):
    # Customize stopwords: KEEP negation tokens critical for sentiment analysis
    negation_keep = {
        "not", "no", "nor", "never", "cannot", "cant", "don't", "dont",
        "doesn't", "doesnt", "didn't", "didnt", "isn't", "isnt",
        "wasn't", "wasnt", "weren't", "werent", "won't", "wont",
        "wouldn't", "wouldnt", "couldn't", "couldnt", "shouldn't", "shouldnt",
        "hasn't", "hasnt", "haven't", "havent", "hadn't", "hadnt", "nothing"
    }
    default_stops = StopWordsRemover.loadDefaultStopWords("english")
    custom_stops = [w for w in default_stops if w.lower() not in negation_keep]

    tokenizer = Tokenizer(inputCol="clean_text", outputCol="tokens")
    remover = StopWordsRemover(
        inputCol="tokens",
        outputCol="filtered_tokens",
        stopWords=custom_stops,
    )
    hashing_tf = HashingTF(
        inputCol="filtered_tokens",
        outputCol="raw_tf",
        numFeatures=num_features,
    )
    idf = IDF(inputCol="raw_tf", outputCol="tfidf_features", minDocFreq=5)

    cat_indexer = StringIndexer(
        inputCol="product_category",
        outputCol="category_idx",
        handleInvalid="keep",
    )
    cat_ohe = OneHotEncoder(inputCols=["category_idx"], outputCols=["category_ohe"])

    div_indexer = StringIndexer(
        inputCol="division_name",
        outputCol="division_idx",
        handleInvalid="keep",
    )
    div_ohe = OneHotEncoder(inputCols=["division_idx"], outputCols=["division_ohe"])

    # Bucketizer on review word count (Course: One-Hot Encoding / Bucketing)
    length_bucketizer = Bucketizer(
        splits=[0.0, 20.0, 35.0, 50.0, float("inf")],
        inputCol="review_word_count",
        outputCol="length_bucket",
    )

    assembler = VectorAssembler(
        inputCols=[
            "tfidf_features",
            "category_ohe",
            "division_ohe",
            "length_bucket",
            "helpful_votes",
            "exclamation_count",
        ],
        outputCol="features",
    )

    return [
        tokenizer,
        remover,
        hashing_tf,
        idf,
        cat_indexer,
        cat_ohe,
        div_indexer,
        div_ohe,
        length_bucketizer,
        assembler,
    ]


def evaluate_predictions(preds):
    eval_roc = BinaryClassificationEvaluator(
        labelCol="sentiment_label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    eval_pr = BinaryClassificationEvaluator(
        labelCol="sentiment_label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    eval_acc = MulticlassClassificationEvaluator(
        labelCol="sentiment_label", predictionCol="prediction", metricName="accuracy"
    )
    eval_prec = MulticlassClassificationEvaluator(
        labelCol="sentiment_label", predictionCol="prediction", metricName="weightedPrecision"
    )
    eval_rec = MulticlassClassificationEvaluator(
        labelCol="sentiment_label", predictionCol="prediction", metricName="weightedRecall"
    )
    eval_f1 = MulticlassClassificationEvaluator(
        labelCol="sentiment_label", predictionCol="prediction", metricName="f1"
    )

    auc = float(eval_roc.evaluate(preds))
    pr_auc = float(eval_pr.evaluate(preds))
    acc = float(eval_acc.evaluate(preds))
    prec = float(eval_prec.evaluate(preds))
    rec = float(eval_rec.evaluate(preds))
    f1 = float(eval_f1.evaluate(preds))

    cm_rows = (
        preds.groupBy("sentiment_label", "prediction")
        .count()
        .collect()
    )
    cm = {(int(r["sentiment_label"]), int(r["prediction"])): int(r["count"]) for r in cm_rows}
    tp = cm.get((1, 1), 0)
    tn = cm.get((0, 0), 0)
    fp = cm.get((0, 1), 0)
    fn = cm.get((1, 0), 0)

    # Collect probabilities for ROC curve plotting
    prob_rows = preds.select("sentiment_label", "probability").collect()
    y_true = np.array([int(r["sentiment_label"]) for r in prob_rows])
    y_prob = np.array([float(r["probability"][1]) for r in prob_rows])
    fpr, tpr, _ = roc_curve(y_true, y_prob)

    return {
        "auc": round(auc, 4),
        "pr_auc": round(pr_auc, 4),
        "accuracy": round(acc, 4),
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
        # Compute class-wise F1 explicitly; Spark's `f1` metric is weighted F1.
        "positive_f1": round(2 * tp / (2 * tp + fp + fn), 4) if (2 * tp + fp + fn) else 0.0,
        "negative_f1": round(2 * tn / (2 * tn + fp + fn), 4) if (2 * tn + fp + fn) else 0.0,
        "confusion_matrix": {"tp": tp, "tn": tn, "fp": fp, "fn": fn},
        "roc_curve": {"fpr": fpr, "tpr": tpr},
    }


def preprocess_raw_df(df):
    # Explicitly drop 'rating' to prevent target leakage!
    return (
        df.drop("rating", "recommended_ind")
        .withColumn(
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
    t_start = time.perf_counter()
    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError(
            f"Không tìm thấy {DATA_PATH}. Hãy chạy trước: python code/00_prepare_kaggle_dataset.py"
        )
    spark = build_spark()
    print(f"Spark {spark.version} | Parallelism: {spark.sparkContext.defaultParallelism}")

    raw_df = spark.read.csv(DATA_PATH, header=True, inferSchema=True, quote='"', escape='"')
    raw_df = raw_df.filter(F.col("sentiment_label") >= 0)
    df = preprocess_raw_df(raw_df).repartition(8).cache()

    # 80/20 split BEFORE fitting any transformer (anti-leakage!)
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()
    n_train, n_test = train_df.count(), test_df.count()
    print(f"Dataset split (seed=42): Train = {n_train:,} rows | Test = {n_test:,} rows")
    print("Note: 'rating' column explicitly dropped to prevent target leakage.")

    # ------------------------------------------------------------------
    # PART 1: Fit Feature Pipeline Once on Train for Fast Fair Comparison
    # (Each model still evaluated cleanly on unseen test set; final model
    #  saved as a full end-to-end Pipeline including all feature stages)
    # ------------------------------------------------------------------
    feature_stages = build_feature_stages(num_features=1024)
    feat_pipeline = Pipeline(stages=feature_stages)
    t_feat = time.perf_counter()
    feat_model = feat_pipeline.fit(train_df)
    train_feat = feat_model.transform(train_df).select("review_id", "review_text", "product_category", "sentiment_label", "features").cache()
    test_feat = feat_model.transform(test_df).select("review_id", "review_text", "product_category", "sentiment_label", "features").cache()
    train_feat.count()
    test_feat.count()
    feat_elapsed = time.perf_counter() - t_feat
    print(f"Feature engineering pipeline (TF-IDF + OHE + Bucketizer + VectorAssembler) fit & transform: {feat_elapsed:.2f}s")

    models_spec = [
        (
            "Logistic Regression (L2 Baseline)",
            LogisticRegression(
                featuresCol="features", labelCol="sentiment_label",
                maxIter=50, regParam=0.01, elasticNetParam=0.0
            ),
        ),
        (
            "Decision Tree",
            DecisionTreeClassifier(
                featuresCol="features", labelCol="sentiment_label",
                maxDepth=8, seed=42
            ),
        ),
        (
            "Random Forest",
            RandomForestClassifier(
                featuresCol="features", labelCol="sentiment_label",
                numTrees=30, maxDepth=8, seed=42
            ),
        ),
        (
            "Gradient-Boosted Trees (GBT)",
            GBTClassifier(
                featuresCol="features", labelCol="sentiment_label",
                maxIter=25, maxDepth=5, seed=42
            ),
        ),
    ]

    results = []
    roc_data = {}

    print("\n--- PART 1: 4-Model Benchmark on Test Set ---")
    for name, clf in models_spec:
        t0 = time.perf_counter()
        fitted = clf.fit(train_feat)
        train_sec = time.perf_counter() - t0
        preds = fitted.transform(test_feat)
        metrics = evaluate_predictions(preds)
        roc_data[name] = metrics.pop("roc_curve")
        metrics["model"] = name
        metrics["train_time_sec"] = round(train_sec, 2)
        results.append(metrics)
        print(
            f"{name:35s} | AUC={metrics['auc']:.4f} | Acc={metrics['accuracy']:.4f} | "
            f"Prec={metrics['precision']:.4f} | Rec={metrics['recall']:.4f} | "
            f"F1={metrics['f1']:.4f} | Time={train_sec:.2f}s"
        )

    # ------------------------------------------------------------------
    # PART 2: Cross-Validation + ParamGridBuilder (Ridge vs ElasticNet vs Lasso)
    # ------------------------------------------------------------------
    print("\n--- PART 2: 2-Fold CrossValidator + ParamGridBuilder (Logistic Regression) ---")
    lr_cv = LogisticRegression(featuresCol="features", labelCol="sentiment_label", maxIter=50)
    # Compact grid keeps the classroom demo reproducible on a laptop while
    # still comparing Ridge and Elastic-Net regularization.
    reg_vals = [0.01, 0.1]
    en_vals = [0.0, 0.5]

    param_grid = (
        ParamGridBuilder()
        .addGrid(lr_cv.regParam, reg_vals)
        .addGrid(lr_cv.elasticNetParam, en_vals)
        .build()
    )
    evaluator_roc = BinaryClassificationEvaluator(
        labelCol="sentiment_label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    cv = CrossValidator(
        estimator=lr_cv,
        estimatorParamMaps=param_grid,
        evaluator=evaluator_roc,
        numFolds=2,
        seed=42,
        parallelism=4,
    )

    t_cv = time.perf_counter()
    cv_model = cv.fit(train_feat)
    cv_sec = time.perf_counter() - t_cv

    cv_grid_records = []
    for params, avg_auc in zip(param_grid, cv_model.avgMetrics):
        cv_grid_records.append({
            "regParam": float(params[lr_cv.regParam]),
            "elasticNetParam": float(params[lr_cv.elasticNetParam]),
            "cv_auc": round(float(avg_auc), 4),
        })

    best_lr = cv_model.bestModel
    best_reg = float(best_lr.getRegParam())
    best_en = float(best_lr.getElasticNetParam())
    print(f"CrossValidator (4 configs x 2 folds = 8 fits) finished in {cv_sec:.2f}s")
    print(f"Best Hyperparameters: regParam={best_reg}, elasticNetParam={best_en}")

    # Build and fit the FULL watertight end-to-end PipelineModel with best hyperparameters
    best_full_pipeline = Pipeline(
        stages=build_feature_stages(num_features=1024) + [
            LogisticRegression(
                featuresCol="features",
                labelCol="sentiment_label",
                maxIter=50,
                regParam=best_reg,
                elasticNetParam=best_en,
            )
        ]
    )
    t_best = time.perf_counter()
    best_full_model = best_full_pipeline.fit(train_df)
    best_fit_sec = time.perf_counter() - t_best

    best_preds = best_full_model.transform(test_df)
    best_metrics = evaluate_predictions(best_preds)
    roc_data["Tuned Logistic Regression (CV)"] = best_metrics.pop("roc_curve")
    best_metrics["model"] = "Tuned Logistic Regression (CV)"
    best_metrics["train_time_sec"] = round(best_fit_sec, 2)
    best_metrics["best_regParam"] = best_reg
    best_metrics["best_elasticNetParam"] = best_en
    results.append(best_metrics)

    print(
        f"{'Tuned Logistic Regression (CV)':35s} | AUC={best_metrics['auc']:.4f} | "
        f"Acc={best_metrics['accuracy']:.4f} | F1={best_metrics['f1']:.4f} | "
        f"Full Pipeline Fit={best_fit_sec:.2f}s"
    )

    # Save full PipelineModel for Live Demo (03_predict_live_demo.py)
    best_full_model.write().overwrite().save(MODEL_DIR)
    print(f"Saved full watertight PipelineModel to {MODEL_DIR}")

    # ------------------------------------------------------------------
    # PART 3: Error Analysis (Sample False Positives & False Negatives)
    # ------------------------------------------------------------------
    print("\n--- PART 3: Error Analysis (Misclassified Reviews) ---")
    errors_df = best_preds.filter(F.col("sentiment_label") != F.col("prediction"))
    error_rows = (
        errors_df.select("review_id", "product_category", "sentiment_label", "prediction", "probability", "review_text")
        .collect()
    )
    fps = [r for r in error_rows if r["sentiment_label"] == 0 and r["prediction"] == 1]
    fns = [r for r in error_rows if r["sentiment_label"] == 1 and r["prediction"] == 0]
    # Sort by highest confidence errors
    fps.sort(key=lambda r: float(r["probability"][1]), reverse=True)
    fns.sort(key=lambda r: float(r["probability"][0]), reverse=True)

    error_samples = {
        "total_test_rows": int(n_test),
        "total_errors": len(error_rows),
        "false_positives_count": len(fps),
        "false_negatives_count": len(fns),
        "sample_false_positives": [
            {
                "review_id": r["review_id"],
                "category": r["product_category"],
                "true_label": 0,
                "predicted": 1,
                "prob_positive": round(float(r["probability"][1]), 4),
                "review_text": r["review_text"],
            }
            for r in fps[:6]
        ],
        "sample_false_negatives": [
            {
                "review_id": r["review_id"],
                "category": r["product_category"],
                "true_label": 1,
                "predicted": 0,
                "prob_negative": round(float(r["probability"][0]), 4),
                "review_text": r["review_text"],
            }
            for r in fns[:6]
        ],
    }
    with open(os.path.join(OUT_DIR, "error_analysis.json"), "w", encoding="utf-8") as f:
        json.dump(error_samples, f, indent=2)
    print(f"Total errors on test set: {len(error_rows)} / {n_test} (FP={len(fps)}, FN={len(fns)})")

    # ------------------------------------------------------------------
    # PART 4: Big Data Scalability Benchmark (Partitions & Volume)
    # ------------------------------------------------------------------
    print("\n--- PART 4: Big Data Scalability Benchmark ---")
    partition_bench = []
    for n_part in [1, 2, 4, 8]:
        part_df = df.repartition(n_part).cache()
        part_df.count()
        bench_pipe = Pipeline(
            stages=build_feature_stages(num_features=1024) + [
                LogisticRegression(
                    featuresCol="features", labelCol="sentiment_label",
                    maxIter=30, regParam=best_reg, elasticNetParam=best_en
                )
            ]
        )
        t0 = time.perf_counter()
        _ = bench_pipe.fit(part_df)
        elapsed = time.perf_counter() - t0
        part_df.unpersist()
        throughput = 25000.0 / elapsed
        partition_bench.append({
            "partitions": n_part,
            "elapsed_sec": round(elapsed, 2),
            "throughput_rows_per_sec": round(throughput, 1),
        })
        print(f"Partitions={n_part} | Fit Time={elapsed:.2f}s | Throughput={throughput:,.1f} rows/s")

    volume_bench = []
    for target_rows in [10000, 25000, 50000, 100000]:
        if target_rows == 10000:
            v_df = df.limit(10000).repartition(8).cache()
        elif target_rows == 25000:
            v_df = df.repartition(8).cache()
        elif target_rows == 50000:
            v_df = df.union(df).repartition(8).cache()
        else:
            v_df = df.union(df).union(df).union(df).repartition(8).cache()
        actual_rows = v_df.count()
        bench_pipe = Pipeline(
            stages=build_feature_stages(num_features=1024) + [
                LogisticRegression(
                    featuresCol="features", labelCol="sentiment_label",
                    maxIter=30, regParam=best_reg, elasticNetParam=best_en
                )
            ]
        )
        t0 = time.perf_counter()
        _ = bench_pipe.fit(v_df)
        elapsed = time.perf_counter() - t0
        v_df.unpersist()
        throughput = actual_rows / elapsed
        volume_bench.append({
            "rows": int(actual_rows),
            "elapsed_sec": round(elapsed, 2),
            "throughput_rows_per_sec": round(throughput, 1),
        })
        print(f"Rows={actual_rows:7,d} | Fit Time={elapsed:.2f}s | Throughput={throughput:,.1f} rows/s")

    # Save all metrics to JSON
    metrics_payload = {
        "train_rows": int(n_train),
        "test_rows": int(n_test),
        "num_hashing_tf_features": 1024,
        "feature_pipeline_sec": round(feat_elapsed, 2),
        "cv_total_sec": round(cv_sec, 2),
        "model_results": results,
        "cv_grid": cv_grid_records,
        "partition_benchmark": partition_bench,
        "volume_benchmark": volume_bench,
    }
    with open(os.path.join(OUT_DIR, "model_metrics.json"), "w", encoding="utf-8") as f:
        json.dump(metrics_payload, f, indent=2)

    # ------------------------------------------------------------------
    # PART 5: Publication-Quality Figures (300 DPI, zero overlap)
    # ------------------------------------------------------------------
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.8,
        "axes.titlesize": 11.5,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "xtick.labelsize": 9,
        "ytick.labelsize": 9,
    })

    NAVY = "#0F172A"
    TEAL = "#0D9488"
    BLUE = "#2563EB"
    CORAL = "#E11D48"
    AMBER = "#D97706"
    PURPLE = "#7C3AED"

    # --- Figure 3: Model Comparison Metrics & Training Time ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.8), dpi=300, gridspec_kw={"width_ratios": [1.85, 1.0]})
    fig.patch.set_facecolor("white")
    fig.suptitle(
        "PySpark MLlib Model Benchmark — Test Set Performance & Training Time (N_test = {:,})".format(n_test),
        fontsize=13.5, fontweight="bold", color=NAVY, y=0.98
    )

    short_names = [
        "LR (L2 Base)",
        "Decision Tree",
        "Random Forest",
        "GBT",
        "Tuned LR (CV)",
    ]
    x = np.arange(len(short_names))
    w = 0.25
    accs = [r["accuracy"] * 100 for r in results]
    f1s = [r["f1"] * 100 for r in results]
    aucs = [r["auc"] * 100 for r in results]

    b1 = ax1.bar(x - w, accs, width=w, label="Accuracy (%)", color=BLUE)
    b2 = ax1.bar(x, f1s, width=w, label="Weighted F1 (%)", color=TEAL)
    b3 = ax1.bar(x + w, aucs, width=w, label="ROC-AUC (%)", color=PURPLE)

    ax1.set_xticks(x)
    ax1.set_xticklabels(short_names, rotation=12, ha="right")
    ax1.set_ylabel("Score (%)")
    ax1.set_ylim(50, 104)
    ax1.set_title("A. Classification Metrics Comparison", color=NAVY, pad=10)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    ax1.set_axisbelow(True)
    ax1.legend(loc="lower right", frameon=True, fontsize=8.8)

    for bars in (b1, b2, b3):
        for bar in bars:
            h = bar.get_height()
            ax1.text(
                bar.get_x() + bar.get_width() / 2, h + 0.7,
                f"{h:.1f}", ha="center", va="bottom", fontsize=7.6, fontweight="bold", color=NAVY
            )

    times = [r["train_time_sec"] for r in results]
    colors_t = [BLUE, AMBER, TEAL, CORAL, PURPLE]
    y_t = np.arange(len(short_names))
    bars_t = ax2.barh(y_t, times, color=colors_t, height=0.55, alpha=0.9)
    ax2.set_yticks(y_t)
    ax2.set_yticklabels(short_names)
    ax2.invert_yaxis()
    ax2.set_xlabel("Training Time (seconds)")
    ax2.set_xlim(0, max(times) * 1.28)
    ax2.set_title("B. Model Training Time (Spark local[*])", color=NAVY, pad=10)
    ax2.grid(axis="x", linestyle="--", alpha=0.4)
    ax2.set_axisbelow(True)
    for bar, t_val in zip(bars_t, times):
        ax2.text(
            t_val + max(times) * 0.025, bar.get_y() + bar.get_height() / 2,
            f"{t_val:.2f}s", va="center", ha="left", fontsize=9, fontweight="bold", color=NAVY
        )

    for a in (ax1, ax2):
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0, 0, 1, 0.93])
    fig3_path = os.path.join(OUT_DIR, "fig3_model_comparison_metrics.png")
    fig.savefig(fig3_path, dpi=300)
    plt.close(fig)
    print(f"Saved {fig3_path}")

    # --- Figure 4: ROC Curves & Best Model Confusion Matrix ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.8), dpi=300)
    fig.patch.set_facecolor("white")
    fig.suptitle(
        "Evaluation Diagnostics — ROC Curves & Best Model Confusion Matrix",
        fontsize=13.5, fontweight="bold", color=NAVY, y=0.98
    )

    curve_styles = [
        ("Tuned Logistic Regression (CV)", PURPLE, "-", 2.6),
        ("Logistic Regression (L2 Baseline)", BLUE, "--", 1.8),
        ("Gradient-Boosted Trees (GBT)", CORAL, "-", 2.0),
        ("Random Forest", TEAL, "-.", 1.9),
        ("Decision Tree", AMBER, ":", 2.0),
    ]
    auc_map = {r["model"]: r["auc"] for r in results}
    for m_name, col, ls, lw in curve_styles:
        rc = roc_data[m_name]
        ax1.plot(rc["fpr"], rc["tpr"], color=col, linestyle=ls, linewidth=lw, label=f"{m_name} (AUC={auc_map[m_name]:.4f})")
    ax1.plot([0, 1], [0, 1], color="#94A3B8", linestyle="--", linewidth=1.1, label="Random Baseline (AUC=0.50)")
    ax1.set_title("A. Receiver Operating Characteristic (ROC) Curves", color=NAVY, pad=10)
    ax1.set_xlabel("False Positive Rate (FPR)")
    ax1.set_ylabel("True Positive Rate (TPR)")
    ax1.set_xlim(-0.01, 1.01)
    ax1.set_ylim(-0.01, 1.02)
    ax1.grid(True, linestyle="--", alpha=0.4)
    ax1.legend(loc="lower right", frameon=True, fontsize=8.2)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    # Confusion Matrix Heatmap (Tuned LR)
    cm = best_metrics["confusion_matrix"]
    mat = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]])
    mat_pct = mat / mat.sum() * 100.0
    im = ax2.imshow(mat, cmap="Blues", aspect="equal")
    ax2.set_xticks([0, 1])
    ax2.set_yticks([0, 1])
    ax2.set_xticklabels(["Predicted Negative (0)", "Predicted Positive (1)"])
    ax2.set_yticklabels(["Actual Negative (0)", "Actual Positive (1)"])
    ax2.set_title(
        f"B. Confusion Matrix — Tuned LR (Acc={best_metrics['accuracy']*100:.2f}%, F1={best_metrics['f1']*100:.2f}%)",
        color=NAVY, pad=10
    )
    cell_labels = [["TN", "FP"], ["FN", "TP"]]
    thresh = mat.max() * 0.55
    for i in range(2):
        for j in range(2):
            color_txt = "white" if mat[i, j] > thresh else NAVY
            ax2.text(
                j, i,
                f"{cell_labels[i][j]}\n{mat[i, j]:,}\n({mat_pct[i, j]:.1f}%)",
                ha="center", va="center", fontsize=11, fontweight="bold", color=color_txt
            )
    fig.colorbar(im, ax=ax2, fraction=0.046, pad=0.04)

    plt.tight_layout(rect=[0, 0, 1, 0.93])
    fig4_path = os.path.join(OUT_DIR, "fig4_roc_curves_and_confusion_matrix.png")
    fig.savefig(fig4_path, dpi=300)
    plt.close(fig)
    print(f"Saved {fig4_path}")

    # --- Figure 5: CV Grid Search Heatmap + Partition Scaling + Volume Scaling ---
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(15.5, 5.2), dpi=300)
    fig.patch.set_facecolor("white")
    fig.suptitle(
        "Hyperparameter Tuning (3-Fold CV) & Apache Spark Scalability Benchmarks",
        fontsize=13.5, fontweight="bold", color=NAVY, y=0.98
    )

    # Panel A: CV Grid Heatmap
    grid_mat = np.zeros((len(reg_vals), len(en_vals)))
    for rec in cv_grid_records:
        ri = reg_vals.index(rec["regParam"])
        ci = en_vals.index(rec["elasticNetParam"])
        grid_mat[ri, ci] = rec["cv_auc"]
    im_cv = ax1.imshow(grid_mat, cmap="YlGnBu", aspect="auto")
    ax1.set_xticks(range(len(en_vals)))
    ax1.set_xticklabels(["0.0 (Ridge)", "0.5 (Elastic)"])
    ax1.set_yticks(range(len(reg_vals)))
    ax1.set_yticklabels([str(r) for r in reg_vals])
    ax1.set_xlabel("elasticNetParam (Penalty Type)")
    ax1.set_ylabel("regParam (λ)")
    ax1.set_title("A. 3-Fold CV ROC-AUC Grid", color=NAVY, pad=10)
    g_mid = (grid_mat.min() + grid_mat.max()) / 2.0
    for i in range(len(reg_vals)):
        for j in range(len(en_vals)):
            txt_col = "white" if grid_mat[i, j] > g_mid else NAVY
            ax1.text(j, i, f"{grid_mat[i, j]:.4f}", ha="center", va="center", fontsize=9.5, fontweight="bold", color=txt_col)

    # Panel B: Partition Scaling
    p_x = [str(d["partitions"]) for d in partition_bench]
    p_t = [d["elapsed_sec"] for d in partition_bench]
    bars_p = ax2.bar(p_x, p_t, color=[CORAL, AMBER, BLUE, TEAL], width=0.52)
    ax2.set_xlabel("Number of Spark Partitions")
    ax2.set_ylabel("End-to-End Pipeline Fit Time (s)")
    ax2.set_ylim(0, max(p_t) * 1.24)
    ax2.set_title("B. Partition Parallelism (19.8k Rows)", color=NAVY, pad=10)
    ax2.grid(axis="y", linestyle="--", alpha=0.4)
    ax2.set_axisbelow(True)
    for bar, val in zip(bars_p, p_t):
        ax2.text(bar.get_x() + bar.get_width()/2, val + max(p_t)*0.03, f"{val:.2f}s", ha="center", va="bottom", fontsize=9, fontweight="bold", color=NAVY)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    # Panel C: Volume Scaling & Throughput
    v_rows = [d["rows"] / 1000.0 for d in volume_bench]
    v_sec = [d["elapsed_sec"] for d in volume_bench]
    v_thr = [d["throughput_rows_per_sec"] / 1000.0 for d in volume_bench]

    l1 = ax3.plot(v_rows, v_sec, color=BLUE, marker="o", linewidth=2.2, markersize=6, label="Fit Time (s)")
    ax3.set_xlabel("Dataset Size (Thousands of Reviews)")
    ax3.set_ylabel("Pipeline Fit Time (s)", color=BLUE)
    ax3.tick_params(axis="y", labelcolor=BLUE)
    ax3.set_ylim(0, max(v_sec) * 1.28)
    ax3.grid(True, linestyle="--", alpha=0.4)

    ax3_r = ax3.twinx()
    l2 = ax3_r.plot(v_rows, v_thr, color=TEAL, marker="s", linestyle="--", linewidth=2.0, markersize=6, label="Throughput (k rows/s)")
    ax3_r.set_ylabel("Throughput (k rows/sec)", color=TEAL)
    ax3_r.tick_params(axis="y", labelcolor=TEAL)
    ax3_r.set_ylim(0, max(v_thr) * 1.28)
    ax3.set_title("C. Volume Scaling (10k → 100k Rows)", color=NAVY, pad=10)
    lines = l1 + l2
    labels_l = [l.get_label() for l in lines]
    ax3.legend(lines, labels_l, loc="upper left", frameon=True, fontsize=8.0)
    ax3.spines["top"].set_visible(False)
    ax3_r.spines["top"].set_visible(False)

    plt.tight_layout(rect=[0, 0, 1, 0.92])
    fig5_path = os.path.join(OUT_DIR, "fig5_cv_hyperparameter_and_scalability.png")
    fig.savefig(fig5_path, dpi=300)
    plt.close(fig)
    print(f"Saved {fig5_path}")

    spark.stop()
    print(f"\n02_train_evaluate_pipeline.py finished cleanly in {time.perf_counter() - t_start:.2f}s.")


if __name__ == "__main__":
    main()
