#!/usr/bin/env python3
"""Stage 2: feature ablation, cross-validation, 4-model comparison and error analysis.

Every choice (features, class weights, regularisation) is made by cross-validation on the
training rows. The test rows are only used once, to report the final numbers.
The target of the project is to catch negative reviews (12% of the data), so models are
selected by the F1 score of the Negative class, not by accuracy or ROC-AUC.

--reuse-cv skips steps 1 and 2 and reads their results from model_metrics.json in OUTPUT_DIR, or
from outputs/ if that folder has none. It stops if the data, grid, folds, seed or the code that
builds the features has changed since those results were computed.
"""
import hashlib
import inspect
import json
import sys
import time

from sentiment_common import (
    LABEL, MODEL_PATH, NEGATIONS, NUM_FEATURES, OUT_DIR, ROOT, SEED, add_class_weight, build_feature_stages,
    build_spark, custom_stop_words, preprocess, read_reviews, split_train_test,
)

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    DecisionTreeClassifier, GBTClassifier, LogisticRegression, RandomForestClassifier,
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import StopWordsRemover
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

FOLDS = 3
REG_VALUES = [0.01, 0.05, 0.1, 0.3]
ELASTIC_VALUES = [0.0, 0.1]


def logistic(weighted=True, **params):
    lr = LogisticRegression(featuresCol="features", labelCol=LABEL, maxIter=50, **params)
    return lr.setWeightCol("class_weight") if weighted else lr


def cross_validate(pipeline, grid, train_df):
    """The whole pipeline is the estimator, so IDF and indexers are re-fitted inside every fold."""
    negative_f1 = MulticlassClassificationEvaluator(
        labelCol=LABEL, predictionCol="prediction", metricName="fMeasureByLabel", metricLabel=0.0)
    return CrossValidator(estimator=pipeline, estimatorParamMaps=grid, evaluator=negative_f1,
                          numFolds=FOLDS, seed=SEED, parallelism=2).fit(train_df)


def evaluate(preds):
    scored = preds.select(LABEL, "prediction",
                          vector_to_array("probability")[0].alias("p_negative"),
                          (1 - F.col(LABEL)).cast("double").alias("is_negative")).cache()
    cm = {(int(r[0]), int(r[1])): r[2] for r in scored.groupBy(LABEL, "prediction").count().collect()}
    tp, tn, fp, fn = cm.get((1, 1), 0), cm.get((0, 0), 0), cm.get((0, 1), 0), cm.get((1, 0), 0)
    n = tp + tn + fp + fn
    neg_p, neg_r = tn / max(tn + fn, 1), tn / max(tn + fp, 1)
    neg_f1 = 2 * tn / max(2 * tn + fp + fn, 1)
    pos_f1 = 2 * tp / max(2 * tp + fp + fn, 1)
    n_neg, n_pos = tn + fp, tp + fn
    # ROC curve from log-odds bins aggregated on the executors, instead of collecting all rows.
    p = F.least(F.greatest(F.col("p_negative"), F.lit(1e-13)), F.lit(1 - 1e-13))
    bins = (scored.groupBy(F.round(F.log(p / (1 - p)), 2).alias("b"))
            .agg(F.sum("is_negative").alias("neg"), F.count("*").alias("n")).orderBy(F.desc("b")).collect())
    neg_cum = np.cumsum([0] + [b["neg"] for b in bins])
    pos_cum = np.cumsum([0] + [b["n"] - b["neg"] for b in bins])
    # Rank by probability: the rawPrediction of a single decision tree holds unnormalised leaf
    # counts, which gives a meaningless AUC (about 0.55 here).
    def area(metric):
        return BinaryClassificationEvaluator(
            labelCol="is_negative", rawPredictionCol="p_negative", metricName=metric).evaluate(scored)
    metrics = {
        "auc": area("areaUnderROC"), "negative_pr_auc": area("areaUnderPR"),
        "accuracy": (tp + tn) / n,
        "weighted_f1": (neg_f1 * n_neg + pos_f1 * n_pos) / n,
        "macro_f1": (neg_f1 + pos_f1) / 2,
        "negative_precision": neg_p, "negative_recall": neg_r, "negative_f1": neg_f1, "positive_f1": pos_f1,
    }
    scored.unpersist()
    metrics = {k: round(float(v), 4) for k, v in metrics.items()}
    metrics["confusion_matrix"] = {"tp": tp, "tn": tn, "fp": fp, "fn": fn}
    return metrics, (pos_cum / n_pos, neg_cum / n_neg)


def error_samples(preds, n_test, metrics):
    p_pos = vector_to_array("probability")[1]
    def top(label, score):
        rows = (preds.filter((F.col(LABEL) == label) & (F.col("prediction") != label))
                .select("review_id", "product_category", "review_text", score.alias("p"))
                .orderBy(F.desc("p"), "review_id").limit(6).collect())
        return [{"review_id": r["review_id"], "category": r["product_category"], "true_label": label,
                 "predicted": 1 - label, "confidence": round(r["p"], 4), "review_text": r["review_text"]}
                for r in rows]
    cm = metrics["confusion_matrix"]
    return {
        "total_test_rows": n_test, "total_errors": cm["fp"] + cm["fn"],
        "missed_negative_count": cm["fp"], "false_alarm_count": cm["fn"],
        "sample_missed_negatives": top(0, p_pos), "sample_false_alarms": top(1, 1 - p_pos),
    }


def plot(results, rocs, best):
    navy, teal, blue, coral, amber, purple = "#0F172A", "#0D9488", "#2563EB", "#E11D48", "#D97706", "#7C3AED"
    plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.titleweight": "bold"})
    names = [r["short"] for r in results]
    colors = [purple, blue, coral, teal, amber]
    n_test = sum(best["confusion_matrix"].values())

    fig, (a, b) = plt.subplots(1, 2, figsize=(14.5, 5.8), gridspec_kw={"width_ratios": [2, 1]})
    x = np.arange(len(names))
    for i, (key, label, color) in enumerate([("auc", "ROC-AUC", blue), ("negative_recall", "Recall Negative", coral),
                                              ("negative_f1", "F1 Negative", teal)]):
        for bar in a.bar(x + (i - 1) * 0.27, [r[key] * 100 for r in results], 0.27, label=label, color=color):
            a.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1, f"{bar.get_height():.1f}",
                   ha="center", fontsize=8, fontweight="bold", color=navy)
    a.set_xticks(x, names); a.set_ylim(0, 112); a.set_ylabel("Score (%)")
    a.set_title("A. Test metrics (class-weighted models)"); a.legend(loc="upper right", ncol=3, fontsize=9)
    times = [r["train_time_sec"] for r in results]
    b.barh(names, times, color=colors); b.invert_yaxis(); b.set_xlim(0, max(times) * 1.2)
    for i, t in enumerate(times):
        b.text(t + max(times) * 0.02, i, f"{t:.1f}s", va="center", fontweight="bold", color=navy)
    b.set_title("B. Classifier fit time (s)")
    fig.suptitle(f"PySpark MLlib models on the held-out test set (N = {n_test:,})", fontweight="bold")
    fig.tight_layout(); fig.savefig(OUT_DIR / "fig3_model_comparison_metrics.png", dpi=200); plt.close(fig)

    fig, (a, b) = plt.subplots(1, 2, figsize=(13.5, 5.8))
    for r, color in zip(results, colors):
        fpr, tpr = rocs[r["model"]]
        a.plot(fpr, tpr, color=color, lw=2, label=f"{r['short']} (AUC={r['auc']:.3f})")
    a.plot([0, 1], [0, 1], "--", color="#94A3B8")
    a.set_xlabel("False alarm rate (Positive flagged as Negative)"); a.set_ylabel("Negative reviews caught (recall)")
    a.set_title("A. ROC curves, Negative as target class"); a.legend(loc="lower right", fontsize=9); a.grid(alpha=0.3)
    cm = best["confusion_matrix"]
    mat = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]])
    share = mat / mat.sum(axis=1, keepdims=True)
    b.imshow(share, cmap="Blues", vmin=0, vmax=1)
    for i in range(2):
        for j in range(2):
            b.text(j, i, f"{mat[i, j]:,}\n({share[i, j]:.1%} of row)", ha="center", va="center",
                   fontweight="bold", fontsize=12, color="white" if share[i, j] > 0.55 else navy)
    b.set_xticks([0, 1], ["Predicted Negative", "Predicted Positive"])
    b.set_yticks([0, 1], ["Actual Negative", "Actual Positive"])
    b.set_title(f"B. Confusion matrix, {results[0]['short']}")
    fig.tight_layout(); fig.savefig(OUT_DIR / "fig4_roc_curves_and_confusion_matrix.png", dpi=200); plt.close(fig)


def select_by_cv(train_df):
    """Steps 1 and 2: choose features and class weights, then regularisation, on training rows only."""
    print("--- 1. Ablation by cross-validation on train ---", flush=True)
    ablation = []
    for name, feats, bigrams, weighted in [
        ("Unigram 1.024", 1024, False, False), ("Unigram 1.024 + class weight", 1024, False, True),
        ("Unigram+Bigram 16.384", NUM_FEATURES, True, False),
        ("Unigram+Bigram 16.384 + class weight", NUM_FEATURES, True, True),
    ]:
        pipe = Pipeline(stages=build_feature_stages(feats, bigrams) + [logistic(weighted, regParam=0.1)])
        score = cross_validate(pipe, ParamGridBuilder().build(), train_df).avgMetrics[0]
        ablation.append({"config": name, "num_features": feats, "bigrams": bigrams, "class_weight": weighted,
                         "cv_negative_f1": round(score, 4)})
        print(f"{name:40s} CV F1-negative={score:.4f}", flush=True)
    best_cfg = max(ablation, key=lambda r: r["cv_negative_f1"])

    print("--- 2. Grid search (whole pipeline inside each fold) ---", flush=True)
    def stages():
        return build_feature_stages(best_cfg["num_features"], best_cfg["bigrams"])
    lr = logistic(best_cfg["class_weight"])
    grid = (ParamGridBuilder().addGrid(lr.regParam, REG_VALUES).addGrid(lr.elasticNetParam, ELASTIC_VALUES).build())
    t0 = time.perf_counter()
    cv_model = cross_validate(Pipeline(stages=stages() + [lr]), grid, train_df)
    cv_sec = time.perf_counter() - t0
    cv_grid = [{"regParam": p[lr.regParam], "elasticNetParam": p[lr.elasticNetParam], "cv_negative_f1": round(m, 4)}
               for p, m in zip(grid, cv_model.avgMetrics)]
    print(cv_grid, f"{cv_sec:.1f}s", flush=True)
    return ablation, cv_grid, cv_sec, cv_model.bestModel


def cv_settings(train_df):
    """Everything the CV scores depend on. Saved with them, and compared before reusing them."""
    parts = [preprocess, split_train_test, add_class_weight, custom_stop_words, build_feature_stages,
             logistic, cross_validate, select_by_cv]
    code = "\n".join([inspect.getsource(f) for f in parts] + sorted(NEGATIONS) + [str(NUM_FEATURES)])
    columns = [F.col(c) for c in sorted(train_df.columns)]
    data = train_df.agg(F.sum(F.xxhash64(*columns).cast("decimal(38,0)"))).first()[0]
    return {"folds": FOLDS, "seed": SEED, "reg_values": REG_VALUES, "elastic_values": ELASTIC_VALUES,
            "train_data_hash": str(data), "feature_code_hash": hashlib.sha256(code.encode("utf-8")).hexdigest()[:16]}


def load_previous_cv(settings):
    name = "model_metrics.json"
    path = next((d / name for d in (OUT_DIR, ROOT / "outputs") if (d / name).exists()), None)
    if path is None:
        sys.exit("No saved CV results found, run without --reuse-cv")
    previous = json.loads(path.read_text(encoding="utf-8"))
    saved = previous.get("cv_settings", {})
    changed = [k for k in settings if saved.get(k) != settings[k]]
    if changed:
        sys.exit(f"CV results in {path} do not match this run ({', '.join(changed)}), run without --reuse-cv")
    print(f"Reusing CV results from {path}", flush=True)
    return previous


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    spark = build_spark("FSB-Sentiment-Train")
    df = preprocess(read_reviews(spark).filter(F.col(LABEL) >= 0))
    train_df, test_df = split_train_test(df)
    train_df, weights = add_class_weight(train_df)
    train_df, test_df = train_df.repartition(8, "review_id").cache(), test_df.repartition(8, "review_id").cache()
    n_train, n_test = train_df.count(), test_df.count()
    n_test_pos = test_df.filter(F.col(LABEL) == 1).count()
    print(f"Train={n_train:,} Test={n_test:,} class weights={weights}", flush=True)

    settings = cv_settings(train_df)
    if "--reuse-cv" in sys.argv:
        previous = load_previous_cv(settings)
        ablation, cv_grid, cv_sec = previous["ablation"], previous["cv_grid"], previous["cv_total_sec"]
        best_model = None
    else:
        ablation, cv_grid, cv_sec, best_model = select_by_cv(train_df)
    best_cfg = max(ablation, key=lambda r: r["cv_negative_f1"])
    best_grid = max(cv_grid, key=lambda r: r["cv_negative_f1"])
    print("best:", best_cfg["config"], best_grid, flush=True)

    def stages():
        return build_feature_stages(best_cfg["num_features"], best_cfg["bigrams"])

    print("--- 3. Models on the held-out test set ---", flush=True)
    feat_model = Pipeline(stages=stages()).fit(train_df)
    cols = [LABEL, "class_weight", "features"]
    train_feat = feat_model.transform(train_df).select(cols).cache(); train_feat.count()
    test_feat = feat_model.transform(test_df).select(LABEL, "features").cache(); test_feat.count()
    tree = dict(featuresCol="features", labelCol=LABEL, seed=SEED)
    w = "class_weight" if best_cfg["class_weight"] else None
    specs = [
        ("Tuned Logistic Regression", "Tuned LR", logistic(best_cfg["class_weight"], regParam=best_grid["regParam"],
                                                           elasticNetParam=best_grid["elasticNetParam"])),
        ("Logistic Regression (no regularisation)", "LR (λ=0)", logistic(best_cfg["class_weight"], regParam=0.0)),
        ("Gradient-Boosted Trees", "GBT", GBTClassifier(maxIter=25, maxDepth=5, **tree)),
        ("Random Forest", "Random Forest", RandomForestClassifier(numTrees=30, maxDepth=8, **tree)),
        ("Decision Tree", "Decision Tree", DecisionTreeClassifier(maxDepth=8, **tree)),
    ]
    results, rocs = [], {}
    for name, short, clf in specs:
        if w:
            clf.setWeightCol(w)
        t0 = time.perf_counter(); fitted = clf.fit(train_feat); sec = time.perf_counter() - t0
        metrics, rocs[name] = evaluate(fitted.transform(test_feat))
        results.append({"model": name, "short": short, "train_time_sec": round(sec, 2), **metrics})
        print(results[-1], flush=True)

    # The complete PipelineModel with the best settings, fitted on all training rows.
    if best_model is None:
        best_model = Pipeline(stages=stages() + [logistic(
            best_cfg["class_weight"], regParam=best_grid["regParam"],
            elasticNetParam=best_grid["elasticNetParam"])]).fit(train_df)
    best_preds = best_model.transform(test_df).cache()
    # Report the saved model itself: a separate fit can differ by a few borderline reviews.
    final, rocs[results[0]["model"]] = evaluate(best_preds)
    if final["confusion_matrix"] != results[0]["confusion_matrix"]:
        print("WARNING: the two fits differ slightly; reporting the saved model:", final, flush=True)
    results[0].update(final)
    best_model.write().overwrite().save(MODEL_PATH)
    default_stops = len(StopWordsRemover.loadDefaultStopWords("english"))
    (OUT_DIR / "error_analysis.json").write_text(
        json.dumps(error_samples(best_preds, n_test, final), indent=2, ensure_ascii=False), encoding="utf-8")
    (OUT_DIR / "model_metrics.json").write_text(json.dumps({
        "spark_version": spark.version, "master": spark.sparkContext.master,
        "train_rows": n_train, "test_rows": n_test,
        "majority_baseline_accuracy": round(n_test_pos / n_test, 4),
        "class_weights": {str(k): round(v, 4) for k, v in weights.items()},
        "pipeline_stages": len(best_model.stages), "negations_kept": default_stops - len(custom_stop_words()),
        "negation_list_size": len(NEGATIONS), "selection_metric": "F1 of the Negative class", "cv_folds": FOLDS,
        "cv_settings": settings,
        "ablation": ablation, "cv_grid": cv_grid, "best_params": best_grid, "cv_total_sec": round(cv_sec, 1),
        "model_results": results}, indent=2, ensure_ascii=False), encoding="utf-8")
    plot(results, rocs, final)
    spark.stop()


if __name__ == "__main__":
    main()
