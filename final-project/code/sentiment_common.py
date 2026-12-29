#!/usr/bin/env python3
"""Shared building blocks: Spark session, explicit schema, train/test split, feature stages.

Environment variables (all optional) let the same scripts run locally or on a cluster:
  SPARK_MASTER   e.g. local[*] (default), local[4], yarn
  REVIEWS_PATH   e.g. hdfs:///user/<name>/sentiment/womens_clothing_reviews.csv
  OUTPUT_DIR     where JSON files and figures are written (default: outputs/)
  MODEL_DIR      where the trained model is saved and loaded
                 (default: models/..., or a folder inside OUTPUT_DIR when OUTPUT_DIR is set)
  SPARK_DRIVER_MEMORY  driver heap (default: 2g; Spark's own default is 1g)
"""
import os
import sys
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.ml.feature import (
    Bucketizer, HashingTF, IDF, NGram, OneHotEncoder, SQLTransformer,
    StopWordsRemover, StringIndexer, Tokenizer, VectorAssembler,
)
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = Path(os.environ.get("OUTPUT_DIR", ROOT / "outputs"))


def local_uri(path) -> str:
    """Explicit file:// URI, so Spark does not look on HDFS when HADOOP_CONF_DIR is set."""
    return "file:///" + Path(path).resolve().as_posix().lstrip("/")


DATA_PATH = os.environ.get("REVIEWS_PATH", local_uri(ROOT / "data" / "womens_clothing_reviews.csv"))
# A run with its own OUTPUT_DIR keeps its own model, so it cannot overwrite the committed one.
MODEL_DIR = Path(os.environ.get("MODEL_DIR") or (
    OUT_DIR if "OUTPUT_DIR" in os.environ else ROOT / "models") / "best_sentiment_pipeline_model")
MODEL_PATH = local_uri(MODEL_DIR)

NUM_FEATURES = 1 << 14
SEED = 42
LABEL = "sentiment_label"

SCHEMA = StructType([
    StructField("review_id", StringType(), False),
    StructField("clothing_id", IntegerType(), True),
    StructField("age", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("review_text", StringType(), False),
    StructField("rating", IntegerType(), False),
    StructField("recommended_ind", IntegerType(), True),
    StructField("helpful_votes", IntegerType(), True),
    StructField("division_name", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("class_name", StringType(), True),
    StructField("sentiment_label", IntegerType(), False),
])

# Words that flip sentiment. They are removed from Spark's default stop-word list.
NEGATIONS = {
    "not", "no", "nor", "never", "cannot", "nothing",
    "don't", "doesn't", "didn't", "isn't", "aren't", "wasn't", "weren't", "won't",
    "wouldn't", "can't", "couldn't", "shouldn't", "mustn't", "hasn't", "haven't", "hadn't",
}


def build_spark(app_name: str, shuffle_partitions: int = 8) -> SparkSession:
    spark = (
        SparkSession.builder
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # 2g is enough for training and the demo, and safe on 8 GB machines (see README_CODE.md).
        # Takes effect because the scripts start the JVM themselves (python script.py).
        # With spark-submit, pass --driver-memory instead.
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_reviews(spark):
    return spark.read.csv(DATA_PATH, header=True, schema=SCHEMA, quote='"', escape='"')


def preprocess(df):
    """Row-level cleaning only (nothing is learned here). Drops the columns that leak the label."""
    return (
        df.drop("rating", "recommended_ind")
        .withColumn("clean_text", F.lower(F.regexp_replace("review_text", r"[^a-zA-Z0-9\s']", " ")))
        .withColumn("review_word_count", F.size(F.split(F.trim("clean_text"), r"\s+")).cast("double"))
        .withColumn("exclamation_count",
                    (F.length("review_text") - F.length(F.regexp_replace("review_text", "!", ""))).cast("double"))
        .withColumn("helpful_votes", F.col("helpful_votes").cast("double"))
    )


def split_train_test(df):
    """80/20 split decided by a hash of review_id.

    randomSplit depends on how rows are partitioned, so its result changes between machines.
    Hashing the id gives the same split everywhere, and the demo can rebuild the held-out set.
    """
    bucket = F.pmod(F.xxhash64("review_id", F.lit(SEED)), F.lit(100))
    return df.filter(bucket < 80), df.filter(bucket >= 80)


def add_class_weight(train_df):
    """Balanced weights n / (2 * n_class), computed from the training rows only."""
    counts = {r[LABEL]: r["count"] for r in train_df.groupBy(LABEL).count().collect()}
    total = sum(counts.values())
    weights = {label: total / (2.0 * n) for label, n in counts.items()}
    weighted = train_df.withColumn(
        "class_weight", F.when(F.col(LABEL) == 0, F.lit(weights[0])).otherwise(F.lit(weights[1])))
    return weighted, weights


def custom_stop_words():
    return [w for w in StopWordsRemover.loadDefaultStopWords("english") if w.lower() not in NEGATIONS]


def build_feature_stages(num_features: int = NUM_FEATURES, use_bigrams: bool = True):
    stages = [
        Tokenizer(inputCol="clean_text", outputCol="tokens"),
        StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens", stopWords=custom_stop_words()),
    ]
    terms = "filtered_tokens"
    if use_bigrams:
        stages += [
            NGram(n=2, inputCol="filtered_tokens", outputCol="bigrams"),
            SQLTransformer(statement="SELECT *, concat(filtered_tokens, bigrams) AS terms FROM __THIS__"),
        ]
        terms = "terms"
    return stages + [
        HashingTF(inputCol=terms, outputCol="raw_tf", numFeatures=num_features),
        IDF(inputCol="raw_tf", outputCol="tfidf_features", minDocFreq=5),
        StringIndexer(inputCol="product_category", outputCol="category_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["category_idx"], outputCols=["category_ohe"]),
        StringIndexer(inputCol="division_name", outputCol="division_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["division_idx"], outputCols=["division_ohe"]),
        Bucketizer(splits=[0.0, 20.0, 35.0, 50.0, float("inf")],
                   inputCol="review_word_count", outputCol="length_bucket"),
        VectorAssembler(
            inputCols=["tfidf_features", "category_ohe", "division_ohe",
                       "length_bucket", "helpful_votes", "exclamation_count"],
            outputCol="features"),
    ]
