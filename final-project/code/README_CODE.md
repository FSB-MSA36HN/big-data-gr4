# Hướng dẫn Chạy Code & Live Demo — Sentiment Analysis with Apache Spark

## 1. Yêu cầu môi trường (Prerequisites)
- **Java 8, 11 hoặc 17** (các phiên bản Spark 3.5 hỗ trợ): kiểm tra bằng `java -version`. Kết quả trong repo chạy với Java 8.
- **Python 3.10 – 3.11.** Kết quả trong repo chạy với Python 3.10 trên Ubuntu 22.04 (WSL).
- Cài đặt thư viện:
  ```bash
  pip install -r code/requirements.txt
  ```
  *(Hoặc dùng `uv pip install -r code/requirements.txt`)*

> **Mẹo chống lỗi phiên bản Python Worker/Driver:** Tất cả các script trong thư mục `code/` đều đã tự động thiết lập `PYSPARK_PYTHON` và `PYSPARK_DRIVER_PYTHON` trỏ tới `sys.executable`, giúp tránh hoàn toàn lỗi `Python in worker has different version` khi demo trên máy cá nhân.

---

## 2. Thứ tự chạy toàn bộ Pipeline (Full Reproducibility)

Chạy từ thư mục `final-project/`. Các script dùng chung `code/sentiment_common.py` (schema, cách chia train/test, các stage đặc trưng).

### Bước 0 — Tải và chuẩn hóa dataset Kaggle:
```bash
python code/00_prepare_kaggle_dataset.py
```
Tạo `data/womens_clothing_reviews.csv` từ dataset Women's E-Commerce Clothing Reviews. Nhãn được tạo từ Rating: 4–5 là Positive, 1–2 là Negative, 3 sao là Neutral và loại khỏi huấn luyện.

### Bước 1 — EDA phân tán với PySpark RDD & Spark SQL:
```bash
python code/01_eda_kaggle.py
```
**Đầu ra:**
- Thống kê phân bố nhãn, danh mục, division, nhóm tuổi và tỷ lệ dùng từ phủ định bằng Spark SQL.
- Top 15 từ khóa tích cực & tiêu cực bằng PySpark RDD (`flatMap -> filter -> map -> reduceByKey -> sortBy`).
- Biểu đồ: `outputs/fig1_eda_sentiment_and_categories.png`, `outputs/fig2_top_words_rdd_comparison.png`, và `outputs/eda_summary.json`.

### Bước 2 — Chọn đặc trưng, cross-validation và so sánh mô hình (khoảng 8 phút)
```bash
python code/02_train_evaluate_pipeline.py             # chạy đầy đủ
python code/02_train_evaluate_pipeline.py --reuse-cv  # dùng lại kết quả CV đã lưu, khoảng 3,5 phút
```
**Đầu ra:**
- So sánh có/không có bigram và trọng số lớp bằng 3-fold CV trên tập train.
- Tìm λ và α bằng 3-fold `CrossValidator`, chọn theo F1 của lớp Negative.
- Kết quả của 4 thuật toán trên 3.967 dòng test, `outputs/model_metrics.json`, `outputs/error_analysis.json`, `fig3`, `fig4`.
- Mô hình tốt nhất tại `models/best_sentiment_pipeline_model/`.

### Bước 3 — Benchmark (khoảng 5 phút, nên chạy khi máy rảnh)
```bash
python code/04_scalability_benchmark.py              # đo và vẽ fig5
python code/04_scalability_benchmark.py --plot-only  # chỉ vẽ lại fig5
```

### Bước 4 — Live Demo lúc bảo vệ (khoảng 30 giây)
```bash
python code/03_predict_live_demo_kaggle.py
```
1. Mô hình 13 stage đã lưu được nạp trong khoảng 12 giây, không train lại.
2. **Demo 1:** 4 review tự viết, gồm một ca phủ định và một ca tương phản (đúng 4/4).
3. **Demo 2:** 5 batch mô phỏng lấy từ tập test, in tỷ lệ Negative dự đoán bên cạnh tỷ lệ thực tế.

### Chạy trên HDFS + YARN
```bash
hdfs dfs -mkdir -p /user/$USER/sentiment
hdfs dfs -put -f data/womens_clothing_reviews.csv /user/$USER/sentiment/

export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export SPARK_MASTER=yarn
export REVIEWS_PATH=hdfs:///user/$USER/sentiment/womens_clothing_reviews.csv
export OUTPUT_DIR=outputs/yarn
export PYSPARK_SUBMIT_ARGS="--num-executors 1 --executor-cores 2 --executor-memory 1g pyspark-shell"
python code/01_eda_kaggle.py
yarn application -list -appStates FINISHED

# Slide 7 đọc file này
cp outputs/yarn/eda_summary.json outputs/eda_summary_yarn.json
# Xóa biến môi trường, để các script sau chạy lại ở chế độ local
unset HADOOP_CONF_DIR SPARK_MASTER REVIEWS_PATH OUTPUT_DIR PYSPARK_SUBMIT_ARGS
```
Script dùng Python của môi trường hiện tại cho cả executor, nên cách này phù hợp với cụm một node. Trên cụm nhiều node, mỗi máy cần có cùng môi trường Python.

---

## 3. Sử dụng Jupyter Notebook (`sentiment_analysis_spark.ipynb`)
Nếu nhóm muốn trình chiếu tương tác từng cell hoặc chạy trên Google Colab:
```bash
jupyter notebook code/sentiment_analysis_spark.ipynb
```
