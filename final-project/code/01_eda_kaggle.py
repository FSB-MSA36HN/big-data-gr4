#!/usr/bin/env python3
"""Spark RDD + Spark SQL EDA for the normalized Kaggle clothing reviews."""
import json, re, time
from sentiment_common import DATA_PATH, OUT_DIR as OUT, build_spark, read_reviews
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

# "not" is deliberately absent: how often negation appears in each class is one of the findings.
STOP = {"the", "and", "for", "this", "that", "with", "was", "have", "from", "are", "but", "you", "your", "all", "its", "had", "has", "out", "very", "just", "about", "after", "more", "than", "into", "when", "they", "them", "will", "can", "been", "were", "only", "also", "one", "two", "three"}

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    spark = build_spark("FSB-Kaggle-EDA")
    df = read_reviews(spark)
    df = (df.withColumn("word_count", F.size(F.split(F.trim("review_text"), r"\s+")))
            .withColumn("char_count", F.length("review_text")))
    train_df = df.filter(F.col("sentiment_label") >= 0).cache()
    total = train_df.count()
    # Register a temporary SQL view so the EDA explicitly demonstrates Spark SQL.
    train_df.createOrReplaceTempView("reviews")

    t0 = time.perf_counter()
    rdd = train_df.select("sentiment_label", "review_text").rdd
    def toks(s): return [w for w in re.findall(r"[a-z]{3,}", s.lower()) if w not in STOP]
    def top(label):
        return (rdd.filter(lambda r: r[0] == label).flatMap(lambda r: toks(r[1])).map(lambda w: (w, 1)).reduceByKey(lambda a,b:a+b).sortBy(lambda x:x[1], ascending=False).take(15))
    pos_top, neg_top = top(1), top(0)
    rdd_sec = time.perf_counter() - t0

    # How often each class uses negation, and how often "good" appears in it.
    language = spark.sql(r"""
        SELECT sentiment_label,
               ROUND(AVG(CASE WHEN lower(review_text) RLIKE "\\b(not|no|never|nothing|cannot)\\b|n't\\b" THEN 1 ELSE 0 END) * 100, 2) AS pct_with_negation,
               SUM(size(split(lower(review_text), "\\bgood\\b")) - 1) AS good_count
        FROM reviews GROUP BY sentiment_label ORDER BY sentiment_label DESC
    """).toPandas()
    overall = spark.sql("""
        SELECT sentiment_label, COUNT(*) AS review_count,
               ROUND(AVG(word_count), 2) AS avg_words,
               ROUND(AVG(char_count), 2) AS avg_chars,
               ROUND(AVG(helpful_votes), 2) AS avg_helpful,
               ROUND(AVG(rating), 2) AS avg_rating
        FROM reviews GROUP BY sentiment_label ORDER BY sentiment_label DESC
    """).toPandas()
    overall["pct_share"] = (overall.review_count / total * 100).round(2)
    by_dept = spark.sql("""
        SELECT product_category, COUNT(*) AS total_reviews,
               SUM(sentiment_label) AS pos_reviews,
               ROUND(AVG(sentiment_label) * 100, 2) AS pos_rate_pct,
               ROUND(AVG(rating), 2) AS avg_rating,
               ROUND(AVG(word_count), 1) AS avg_words
        FROM reviews GROUP BY product_category ORDER BY total_reviews DESC
    """).toPandas()
    by_dept["neg_reviews"] = by_dept["total_reviews"] - by_dept["pos_reviews"]
    by_div = spark.sql("""
        SELECT division_name, COUNT(*) AS total_reviews,
               ROUND(AVG(sentiment_label) * 100, 2) AS pos_rate_pct,
               ROUND(AVG(age), 1) AS avg_age
        FROM reviews GROUP BY division_name ORDER BY total_reviews DESC
    """).toPandas()
    by_age = spark.sql("""
        SELECT CAST(FLOOR(age / 10) * 10 AS INT) AS age_band,
               COUNT(*) AS total_reviews,
               ROUND(AVG(sentiment_label) * 100, 2) AS pos_rate_pct
        FROM reviews GROUP BY CAST(FLOOR(age / 10) * 10 AS INT) ORDER BY age_band
    """).toPandas()

    summary = {"source":"Kaggle: Women's E-Commerce Clothing Reviews", "license":"CC0", "total_rows_raw": int(df.count()), "total_rows_binary": int(total), "neutral_rows_excluded": int(df.filter(F.col('sentiment_label') == -1).count()), "master": spark.sparkContext.master, "application_id": spark.sparkContext.applicationId, "data_path": DATA_PATH if DATA_PATH.startswith("hdfs") else "data/womens_clothing_reviews.csv", "rdd_elapsed_sec": round(rdd_sec,3), "negation_by_class": language.to_dict("records"), "overall": overall.to_dict('records'), "by_department": by_dept.to_dict('records'), "by_division": by_div.to_dict('records'), "by_age_band": by_age.to_dict('records'), "rdd_top_positive_words":[{"word":w,"count":int(c)} for w,c in pos_top], "rdd_top_negative_words":[{"word":w,"count":int(c)} for w,c in neg_top]}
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
