# Đồ án Cuối khóa Môn Big Data (FSB) — Sentiment Analysis with Apache Spark

**Chủ đề:** Xây dựng Hệ thống Phân tích Cảm xúc Khách hàng Thương mại Điện tử Phân tán với Apache Spark (PySpark)  
**Chương trình:** Thạc sĩ / Sau đại học — Viện Quản trị & Công nghệ FSB  
**Môi trường thực nghiệm đã kiểm chứng:** Apache Spark 3.5.5 (PySpark) • OpenJDK 21 • Python 3.12 • Chạy 100% offline

---

## 1. Danh sách Thành viên Nhóm & Phân công

| STT | Họ và Tên | Email FSB | Vai trò chính trong Đồ án & Bảo vệ |
|---|---|---|---|
| 1 | **Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Kiến trúc Hệ thống, Triển khai Watertight `pyspark.ml.Pipeline`, Chống Data Leakage & **Live Demo** |
| 2 | **Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Thiết kế Dữ liệu, EDA phân tán với PySpark RDD & Spark SQL, Phân tích xu hướng danh mục |
| 3 | **Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Đặt vấn đề, Động lực kinh doanh, Nền tảng Big Data (3Vs, Hadoop vs Spark) & Liên kết Giáo trình |
| 4 | **Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | So sánh 4 Mô hình MLlib, Cross-Validation (Ridge/ElasticNet/Lasso), Phân tích lỗi, Scalability & Kết luận |

---

## 2. Mức độ Bám sát Giáo trình Môn Big Data

Đồ án tích hợp trực tiếp **toàn bộ 4 khối kiến thức cốt lõi** từ 14 tài liệu môn học:

1. **Nền tảng Big Data, Hadoop/HDFS/YARN & MapReduce vs Spark:** Giải thích đặc trưng 3Vs/4Vs trong đánh giá thương mại điện tử, vì sao Disk I/O theo từng vòng lặp của MapReduce kém hiệu quả cho ML/NLP lặp lại, và cách Spark In-Memory DAG + Partitions giải quyết triệt để.
2. **PySpark RDD (Ch. 2):** Áp dụng `flatMap`, `filter`, `map`, `reduceByKey`, `sortBy` với hàm `lambda` để thống kê phân tán từ vựng tích cực/tiêu cực trên 25.000 văn bản trong khoảng 1,62 giây.
3. **PySpark DataFrames & Spark SQL (Ch. 3):** Định nghĩa tường minh `StructType`/`StructField` schema, `createOrReplaceTempView("reviews")` và 4 truy vấn `spark.sql(...)` phân tích tỷ lệ cảm xúc theo danh mục, trạng thái Verified Purchase và mùa vụ Q4.
4. **Machine Learning với PySpark (`pyspark.ml` — 4 chương):**
   - **Data Preparation & NLP:** `regexp_replace`, `Tokenizer`, `StopWordsRemover` (tùy biến giữ lại từ phủ định *not, no, never, didn't*...), `HashingTF`, `IDF`.
   - **One-Hot Encoding & Bucketing:** `StringIndexer`, `OneHotEncoder`, `Bucketizer` (phân nhóm độ dài bình luận), `VectorAssembler` kết hợp TF-IDF + metadata.
   - **Chống Data Leakage & Pipeline:** Loại bỏ tường minh cột `rating`, tách tập Train/Test (80/20, `seed=42`) trước khi `fit`, đóng gói toàn bộ 11 stage vào 1 `pyspark.ml.Pipeline` kín nước (*watertight*).
   - **So sánh 4 Mô hình & Regularization:** `LogisticRegression` (L2 Ridge / ElasticNet / L1 Lasso), `DecisionTreeClassifier`, `RandomForestClassifier`, `GBTClassifier`; tối ưu bằng 3-fold `CrossValidator` + `ParamGridBuilder`.
   - **Đánh giá & Mở rộng:** Confusion Matrix, Accuracy, Precision, Recall, F1, ROC-AUC, Error Analysis, và Scalability Benchmark (1→8 partitions; 10k→100k dòng).

---

## 3. Kết quả Thực nghiệm Nổi bật (PySpark 3.5.5)

- **Bộ dữ liệu:** `data/ecommerce_reviews_25k.csv` — 25.000 đánh giá (6,14 MB), 6 danh mục, 58,72% Tích cực / 41,28% Tiêu cực; tập Train = 20.125 dòng, Test = 4.875 dòng.
- **Mô hình tốt nhất:** **Tuned Logistic Regression (3-fold CV, Lasso `regParam=0.001, elasticNetParam=1.0`)** đạt **ROC-AUC = 0,9609**, **Accuracy = 96,02%**, **Weighted F1 = 96,03%** (vượt GBT 0,9580, Random Forest 0,9556, Decision Tree 0,9006) với thời gian huấn luyện trọn Pipeline chỉ **3,41 giây**.
- **Khả năng mở rộng (Scalability):**
  - *Partition scaling (25k dòng):* Tối ưu tại **4 partitions (1,61s — tăng tốc 2,11× so với 1 partition 3,39s)**; 8 partitions (2,13s) minh họa thực tế chi phí lập lịch task khi over-partition trên dữ liệu nhỏ.
  - *Volume scaling (10k → 100k dòng):* Dữ liệu tăng **10×** nhưng thời gian fit chỉ tăng **1,75×** (1,86s → 3,25s), thông lượng tăng **5,7×** lên **30.799 dòng/giây**.

---

## 4. Cấu trúc Thư mục Dự án

```text
big-data-final-project/
├── README.md                                          # Tổng quan đồ án (file này)
├── slide-blueprint.md                                 # Thiết kế chi tiết 15 slide bảo vệ (.pptx)
├── data/
│   └── ecommerce_reviews_25k.csv                      # 25.000 đánh giá thương mại điện tử (6,14 MB)
├── code/
│   ├── 00_generate_dataset.py                         # Sinh bộ dữ liệu benchmark chuẩn (seed=42)
│   ├── 01_eda_rdd_sql.py                              # EDA phân tán: PySpark RDD + Spark SQL + fig1, fig2
│   ├── 02_train_evaluate_pipeline.py                  # Pipeline MLlib, 4 mô hình, 3-fold CV, Error Analysis, Scalability + fig3..5
│   ├── 03_predict_live_demo.py                        # Live Demo bảo vệ: Custom Reviews + Micro-Batch Monitoring
│   ├── sentiment_analysis_spark.ipynb                 # Jupyter Notebook tổng hợp có giải thích tiếng Việt
│   ├── requirements.txt                               # Danh sách thư viện Python
│   └── README_CODE.md                                 # Hướng dẫn chạy code & kịch bản Live Demo 3 phút
├── models/
│   └── best_sentiment_pipeline_model/                 # PipelineModel 11 stage đã huấn luyện sẵn
├── outputs/
│   ├── eda_summary.json                               # Số liệu EDA chuẩn từ Spark SQL & RDD
│   ├── model_metrics.json                             # Số liệu benchmark 4 mô hình, CV grid & Scalability
│   ├── error_analysis.json                            # Mẫu phân tích lỗi (FP/FN thực tế)
│   ├── live_demo_results.json                         # Kết quả chạy Live Demo
│   ├── fig1_eda_sentiment_and_categories.png          # Biểu đồ 1: Dashboard EDA 2x2 (300 DPI)
│   ├── fig2_top_words_rdd_comparison.png              # Biểu đồ 2: Top 15 từ Positive vs Negative (RDD)
│   ├── fig3_model_comparison_metrics.png              # Biểu đồ 3: So sánh Metrics & Thời gian 4 mô hình
│   ├── fig4_roc_curves_and_confusion_matrix.png       # Biểu đồ 4: Đường cong ROC & Confusion Matrix
│   └── fig5_cv_hyperparameter_and_scalability.png     # Biểu đồ 5: Heatmap CV Grid & Scalability Benchmark
└── docs/
    ├── 01_Bao_cao_cuoi_khoa_Sentiment_Analysis_Spark.md    # Báo cáo học thuật đầy đủ (~4.800 từ)
    ├── 02_Huong_dan_ky_thuat_va_QA.md                      # Giải thích kỹ thuật từng API + 15 câu hỏi Q&A bảo vệ
    └── 03_Phan_chia_cong_viec_va_Script_thuyet_trinh.md    # Phân công 4 thành viên + Kịch bản thuyết trình 16–18 phút
```

---

## 5. Lệnh Chạy Nhanh (Quick Start)

```bash
# 1. Cài đặt phụ thuộc (yêu cầu Java 17/21 + Python 3.10-3.12)
pip install -r code/requirements.txt

# 2. Chạy EDA phân tán (RDD + Spark SQL) -> tạo fig1, fig2
python code/01_eda_rdd_sql.py

# 3. Huấn luyện, so sánh 4 mô hình, Cross-Validation & Scalability -> tạo fig3, fig4, fig5 & lưu model
python code/02_train_evaluate_pipeline.py

# 4. Chạy Live Demo bảo vệ (~12 giây, nạp sẵn PipelineModel)
python code/03_predict_live_demo.py
```
