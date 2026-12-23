#!/usr/bin/env python3
"""Live inference demo for the Kaggle-trained PipelineModel."""
import json, os, sys, time
from pathlib import Path
os.environ.setdefault('PYSPARK_PYTHON', sys.executable)
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

ROOT=Path(__file__).resolve().parents[1]; MODEL=ROOT/'models/best_sentiment_pipeline_model'; DATA=ROOT/'data/womens_clothing_reviews.csv'; OUT=ROOT/'outputs'
def derived(df):
    return (df.withColumn('clean_text',F.lower(F.regexp_replace('review_text',r"[^a-zA-Z0-9\s']",' ')))
            .withColumn('review_word_count',F.size(F.split(F.trim('clean_text'),r'\s+')).cast('double'))
            .withColumn('exclamation_count',(F.length('review_text')-F.length(F.regexp_replace('review_text','!',''))).cast('double'))
            .withColumn('helpful_votes',F.col('helpful_votes').cast('double')))
def main():
    if not MODEL.exists():
        raise FileNotFoundError(
            f"Không tìm thấy model tại {MODEL}. Hãy chạy trước: python code/02_train_evaluate_pipeline.py"
        )
    if not DATA.exists():
        raise FileNotFoundError(
            f"Không tìm thấy dataset tại {DATA}. Hãy chạy trước: python code/00_prepare_kaggle_dataset.py"
        )
    spark=(SparkSession.builder.master('local[*]').appName('FSB-Kaggle-Live-Demo').config('spark.sql.shuffle.partitions','4').getOrCreate()); spark.sparkContext.setLogLevel('ERROR')
    t=time.perf_counter(); model=PipelineModel.load(str(MODEL)); print(f'[OK] Loaded Kaggle PipelineModel in {time.perf_counter()-t:.2f}s')
    rows=[('DEMO-01','Dresses','General','Positive (clear)','Amazing dress! The fabric is beautiful and comfortable. Totally worth every penny.'),('DEMO-02','Intimate','Initmates','Negative (negation)','Not worth the price at all. The stitching is not durable and I would not recommend it.'),('DEMO-03','Jackets','General','Negative (contrast)','I liked the color, however the jacket shrank after one wash and feels poorly made.'),('DEMO-04','Tops','General','Positive (subtle)','Simple, practical top that fits well and feels comfortable for daily wear.')]
    schema=StructType([StructField('review_id',StringType(),False),StructField('product_category',StringType(),False),StructField('division_name',StringType(),False),StructField('case_type',StringType(),False),StructField('review_text',StringType(),False),StructField('helpful_votes',DoubleType(),False)])
    custom=spark.createDataFrame([(a,b,c,d,e,0.0) for a,b,c,d,e in rows],schema=schema); preds=model.transform(derived(custom)).select('review_id','case_type','prediction','probability').collect(); print(f'--- DEMO 1: {len(preds)} Kaggle-shaped custom reviews ---')
    records=[]
    for r in preds:
        positive=int(r.prediction)==1; prob=float(r.probability[1]); conf=prob if positive else 1-prob; label='POSITIVE' if positive else 'NEGATIVE'; print(f'[{r.review_id}] {r.case_type:22s} -> {label:8s} ({conf*100:.1f}%)'); records.append({'review_id':r.review_id,'case_type':r.case_type,'predicted':label,'confidence_pct':round(conf*100,1)})
    raw=spark.read.csv(str(DATA),header=True,inferSchema=True,quote='"',escape='"').filter(F.col('sentiment_label')>=0); departments=[r[0] for r in raw.select('product_category').distinct().orderBy('product_category').limit(5).collect()]; batches=[]
    for i,dept in enumerate(departments,1):
        t=time.perf_counter(); p=model.transform(derived(raw.filter(F.col('product_category')==dept).limit(200))); stat=p.agg(F.count('*').alias('n'),F.avg('prediction').alias('pos')).collect()[0]; pos=float(stat.pos)*100; neg=100-pos; status='ALERT: HIGH NEGATIVE SPIKE!' if neg>45 else 'NORMAL'; ms=(time.perf_counter()-t)*1000; print(f'Batch #{i} | {dept:18s} | n={stat.n} | Pos={pos:.1f}% | Neg={neg:.1f}% | {ms:.1f} ms | {status}'); batches.append({'batch':i,'department':dept,'n':int(stat.n),'pos_pct':round(pos,1),'neg_pct':round(neg,1),'latency_ms':round(ms,1),'status':status})
    OUT.mkdir(exist_ok=True); (OUT/'live_demo_results.json').write_text(json.dumps({'source':'Kaggle Womens E-Commerce Clothing Reviews','custom_reviews':records,'micro_batches':batches},indent=2),encoding='utf-8'); spark.stop()
if __name__=='__main__': main()
