# Hướng dẫn Chạy Code & Live Demo — Sentiment Analysis with Apache Spark

## 1. Yêu cầu môi trường (Prerequisites)
- **Java (JDK/JRE 17 hoặc 21):** kiểm tra bằng `java -version`
- **Python 3.10 – 3.12** (khuyến nghị 3.12)
- Cài đặt thư viện:
  ```bash
  pip install -r code/requirements.txt
  ```
  *(Hoặc dùng `uv pip install -r code/requirements.txt`)*

> **Mẹo chống lỗi phiên bản Python Worker/Driver:** Tất cả các script trong thư mục `code/` đều đã tự động thiết lập `PYSPARK_PYTHON` và `PYSPARK_DRIVER_PYTHON` trỏ tới `sys.executable`, giúp tránh hoàn toàn lỗi `Python in worker has different version` khi demo trên máy cá nhân.

---

## 2. Thứ tự chạy toàn bộ Pipeline (Full Reproducibility)

Chạy từ thư mục gốc `big-data-final-project/`:

### Bước 0 — Tải và chuẩn hóa dataset Kaggle:
```bash
python code/00_prepare_kaggle_dataset.py
```
Tạo `data/womens_clothing_reviews.csv` từ dataset Women's E-Commerce Clothing Reviews. Nhãn được tạo từ Rating: 4–5 là Positive, 1–2 là Negative, 3 sao là Neutral và loại khỏi huấn luyện.

### Bước 1 — EDA phân tán với PySpark RDD & Spark SQL (~9 giây):
```bash
python code/01_eda_kaggle.py
```
**Đầu ra:**
- Thống kê phân bố nhãn, danh mục, division và nhóm tuổi bằng Spark SQL.
- Top 15 từ khóa tích cực & tiêu cực bằng PySpark RDD (`flatMap -> filter -> map -> reduceByKey -> sortBy`).
- Biểu đồ: `outputs/fig1_eda_sentiment_and_categories.png`, `outputs/fig2_top_words_rdd_comparison.png`, và `outputs/eda_summary.json`.

### Bước 2 — Huấn luyện Pipeline, So sánh 4 Mô hình, Cross-Validation & Scalability (~85 giây):
```bash
python code/02_train_evaluate_pipeline.py
```
**Đầu ra:**
- So sánh 4 mô hình MLlib trên 3.846 dòng test (`rating` và `recommended_ind` đã bị loại bỏ để chống Data Leakage).
- Tinh chỉnh 2-fold `CrossValidator` với 4 cấu hình Ridge/ElasticNet.
- Lưu mô hình tốt nhất tại `models/best_sentiment_pipeline_model/`.
- Xuất phân tích lỗi (`outputs/error_analysis.json`), benchmark mở rộng theo Partition & Data Volume (`outputs/model_metrics.json`) và 3 biểu đồ: `fig3`, `fig4`, `fig5`.

### Bước 3 — Live Demo lúc Bảo vệ Cuối khóa (~12 giây):
```bash
python code/03_predict_live_demo_kaggle.py
```
**Kịch bản 3 phút cho Nguyễn Công Trọng trình bày trực tiếp trước giảng viên:**
1. Mở terminal, chạy `python code/03_predict_live_demo_kaggle.py`.
2. Chỉ cho giảng viên thấy mô hình `PipelineModel` 11 stage đã lưu sẵn được nạp trong khoảng 24 giây (không cần train lại).
3. **Demo 1:** Dự đoán 4 review tùy chỉnh; các ca phủ định/tương phản được giữ lại để minh họa giới hạn thực tế của Unigram TF-IDF.
4. **Demo 2:** Mô phỏng 5 micro-batch (200 review/batch) theo các danh mục thời trang, thời gian xử lý khoảng 1.276–3.089 ms/batch.

---

## 3. Sử dụng Jupyter Notebook (`sentiment_analysis_spark.ipynb`)
Nếu nhóm muốn trình chiếu tương tác từng cell hoặc chạy trên Google Colab:
```bash
jupyter notebook code/sentiment_analysis_spark.ipynb
```
