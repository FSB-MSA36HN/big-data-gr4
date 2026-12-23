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

### Bước 0 (Tùy chọn — dữ liệu đã có sẵn tại `data/ecommerce_reviews_25k.csv`):
```bash
python code/00_generate_dataset.py
```
Tạo lại bộ dữ liệu chuẩn 25.000 đánh giá (`seed=42`, 6.14 MB, 100% offline).

### Bước 1 — EDA phân tán với PySpark RDD & Spark SQL (~9 giây):
```bash
python code/01_eda_rdd_sql.py
```
**Đầu ra:**
- Thống kê phân bố nhãn, 6 danh mục, trạng thái Verified Purchase và xu hướng theo tháng bằng Spark SQL.
- Top 15 từ khóa tích cực & tiêu cực bằng PySpark RDD (`flatMap -> filter -> map -> reduceByKey -> sortBy`).
- Biểu đồ: `outputs/fig1_eda_sentiment_and_categories.png`, `outputs/fig2_top_words_rdd_comparison.png`, và `outputs/eda_summary.json`.

### Bước 2 — Huấn luyện Pipeline, So sánh 4 Mô hình, Cross-Validation & Scalability (~85 giây):
```bash
python code/02_train_evaluate_pipeline.py
```
**Đầu ra:**
- So sánh công bằng 4 mô hình MLlib (`LogisticRegression`, `DecisionTreeClassifier`, `RandomForestClassifier`, `GBTClassifier`) trên tập test 4.875 dòng (`rating` đã bị loại bỏ để chống Data Leakage).
- Tinh chỉnh 3-fold `CrossValidator` + `ParamGridBuilder` (Ridge vs ElasticNet vs Lasso).
- Lưu mô hình tốt nhất tại `models/best_sentiment_pipeline_model/`.
- Xuất phân tích lỗi (`outputs/error_analysis.json`), benchmark mở rộng theo Partition & Data Volume (`outputs/model_metrics.json`) và 3 biểu đồ: `fig3`, `fig4`, `fig5`.

### Bước 3 — Live Demo lúc Bảo vệ Cuối khóa (~12 giây):
```bash
python code/03_predict_live_demo.py
```
**Kịch bản 3 phút cho Nguyễn Công Trọng trình bày trực tiếp trước giảng viên:**
1. Mở terminal, chạy `python code/03_predict_live_demo.py`.
2. Chỉ cho giảng viên thấy mô hình `PipelineModel` 11 stage đã lưu sẵn được nạp trong ~5 giây (không cần train lại!).
3. **Demo 1 (Custom Reviews):** Dự đoán 8 đánh giá thực tế gồm câu rõ ràng, câu phủ định (*Not bad at all!*, *Not worth the price*), câu tương phản (*liked the design... however broke*), và câu mỉa mai (*Looks amazing sitting on my shelf because the pump refuses to work*). Kết quả 7/8 chính xác; giải thích trung thực ca `DEMO-02` (va chạm băm `HashingTF` + từ OOV `leaked`) để ghi điểm phản biện khoa học.
4. **Demo 2 (Micro-Batch Monitoring):** Mô phỏng 5 micro-batch (200 review/batch) đi qua Spark Pipeline trong 280–640 ms/batch, tự động bật cờ cảnh báo `ALERT: HIGH NEGATIVE SPIKE!` cho danh mục **Electronics (52.0% tiêu cực)** và **Fashion & Apparel (47.0% tiêu cực)**.

---

## 3. Sử dụng Jupyter Notebook (`sentiment_analysis_spark.ipynb`)
Nếu nhóm muốn trình chiếu tương tác từng cell hoặc chạy trên Google Colab:
```bash
jupyter notebook code/sentiment_analysis_spark.ipynb
```
