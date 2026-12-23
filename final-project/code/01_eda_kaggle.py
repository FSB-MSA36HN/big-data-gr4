#!/usr/bin/env python3
"""Spark RDD + Spark SQL EDA for the normalized Kaggle clothing reviews."""
import json, os, re, sys, time
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data/womens_clothing_reviews.csv"
OUT = ROOT / "outputs"
STOP = {"the", "and", "for", "this", "that", "with", "was", "have", "from", "are", "but", "not", "you", "your", "all", "its", "had", "has", "out", "very", "just", "about", "after", "more", "than", "into", "when", "they", "them", "will", "can", "been", "were", "only", "also", "one", "two", "three", "not"}

def main():
    OUT.mkdir(exist_ok=True)
    spark = (SparkSession.builder.master("local[*]").appName("FSB-Kaggle-EDA").config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.csv(str(DATA), header=True, inferSchema=True, quote='"', escape='"')
    df = (df.withColumn("word_count", F.size(F.split(F.trim("review_text"), r"\s+")))
            .withColumn("char_count", F.length("review_text")))
    train_df = df.filter(F.col("sentiment_label") >= 0).cache()
    total = train_df.count()

    t0 = time.perf_counter()
    rdd = train_df.select("sentiment_label", "review_text").rdd
    def toks(s): return [w for w in re.findall(r"[a-z]{3,}", s.lower()) if w not in STOP]
    def top(label):
        return (rdd.filter(lambda r: r[0] == label).flatMap(lambda r: toks(r[1])).map(lambda w: (w, 1)).reduceByKey(lambda a,b:a+b).sortBy(lambda x:x[1], ascending=False).take(15))
    pos_top, neg_top = top(1), top(0)
    rdd_sec = time.perf_counter() - t0

    overall = (train_df.groupBy("sentiment_label").agg(F.count("*").alias("review_count"), F.round(F.avg("sentiment_label") * 100, 2).alias("_x"), F.round(F.avg("word_count"),2).alias("avg_words"), F.round(F.avg("char_count"),2).alias("avg_chars"), F.round(F.avg("helpful_votes"),2).alias("avg_helpful"), F.round(F.avg("rating"),2).alias("avg_rating")).orderBy(F.desc("sentiment_label")).drop("_x").toPandas())
    overall["pct_share"] = (overall.review_count / total * 100).round(2)
    by_dept = (train_df.groupBy("product_category").agg(F.count("*").alias("total_reviews"), F.sum("sentiment_label").alias("pos_reviews"), F.round(F.avg("sentiment_label")*100,2).alias("pos_rate_pct"), F.round(F.avg("rating"),2).alias("avg_rating"), F.round(F.avg("word_count"),1).alias("avg_words")).withColumn("neg_reviews", F.col("total_reviews")-F.col("pos_reviews")).orderBy(F.desc("total_reviews")).toPandas())
    by_div = train_df.groupBy("division_name").agg(F.count("*").alias("total_reviews"), F.round(F.avg("sentiment_label")*100,2).alias("pos_rate_pct"), F.round(F.avg("age"),1).alias("avg_age")).orderBy(F.desc("total_reviews")).toPandas()
    by_age = train_df.groupBy((F.floor(F.col("age")/10)*10).cast("int").alias("age_band")).agg(F.count("*").alias("total_reviews"), F.round(F.avg("sentiment_label")*100,2).alias("pos_rate_pct")).orderBy("age_band").toPandas()

    summary = {"source":"Kaggle: Women's E-Commerce Clothing Reviews", "license":"CC0", "total_rows_raw": int(df.count()), "total_rows_binary": int(total), "neutral_rows_excluded": int(df.filter(F.col('sentiment_label') == -1).count()), "rdd_elapsed_sec": round(rdd_sec,3), "overall": overall.to_dict('records'), "by_department": by_dept.to_dict('records'), "by_division": by_div.to_dict('records'), "by_age_band": by_age.to_dict('records'), "rdd_top_positive_words":[{"word":w,"count":int(c)} for w,c in pos_top], "rdd_top_negative_words":[{"word":w,"count":int(c)} for w,c in neg_top]}
    (OUT/'eda_summary.json').write_text(json.dumps(summary, indent=2, default=float), encoding='utf-8')

    navy, teal, coral, blue = '#0F172A','#0D9488','#E11D48','#2563EB'
    fig, ax = plt.subplots(2,2, figsize=(13.5,9.2), dpi=200)
    fig.suptitle(f"Kaggle Women's Clothing Reviews — Spark SQL EDA (N={total:,})", fontsize=15, fontweight='bold')
    counts = [int(overall.loc[overall.sentiment_label==1,'review_count'].iloc[0]), int(overall.loc[overall.sentiment_label==0,'review_count'].iloc[0])]
    ax[0,0].bar(['Positive','Negative'], counts, color=[teal,coral]); ax[0,0].set_title('A. Binary sentiment balance')
    dept=by_dept.sort_values('pos_rate_pct'); ax[0,1].barh(dept.product_category, dept.pos_rate_pct, color=blue); ax[0,1].set_title('B. Positive rate by department'); ax[0,1].set_xlabel('% positive')
    ax[1,0].bar(by_age.age_band.astype(str), by_age.pos_rate_pct, color=teal); ax[1,0].set_title('C. Positive rate by age band'); ax[1,0].set_xlabel('Age band')
    ax[1,1].bar(by_div.division_name, by_div.total_reviews, color=blue); ax[1,1].set_title('D. Review volume by division'); ax[1,1].tick_params(axis='x', rotation=25)
    for a in ax.flat: a.grid(axis='y', alpha=.25); a.set_axisbelow(True)
    fig.tight_layout(); fig.savefig(OUT/'fig1_eda_sentiment_and_categories.png', dpi=300); plt.close(fig)

    fig, (a,b)=plt.subplots(1,2,figsize=(13.5,6.2),dpi=200)
    for axis, vals, title, color in [(a,pos_top,'Top words — Positive',teal),(b,neg_top,'Top words — Negative',coral)]:
        words=[w for w,_ in vals][::-1]; nums=[n for _,n in vals][::-1]; axis.barh(words,nums,color=color); axis.set_title(title); axis.set_xlabel('RDD token count')
    fig.tight_layout(); fig.savefig(OUT/'fig2_top_words_rdd_comparison.png',dpi=300); plt.close(fig)
    spark.stop(); print(f"Saved Kaggle EDA outputs for {total:,} binary reviews")

if __name__ == '__main__': main()
