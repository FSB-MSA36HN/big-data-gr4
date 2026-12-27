# Đồ án Cuối khóa Môn Big Data (FSB) — Sentiment Analysis with Apache Spark

**Chủ đề:** Xây dựng Hệ thống Phân tích Cảm xúc Khách hàng Thương mại Điện tử Phân tán với Apache Spark (PySpark)  
**Chương trình:** Thạc sĩ / Sau đại học — Viện Quản trị & Công nghệ FSB  
**Môi trường thực nghiệm đã kiểm chứng:** Apache Spark 3.5.5 (PySpark) • Java 8 • Python 3.10 • Ubuntu 22.04 (WSL) • `local[*]` và HDFS + YARN một node

---

## 1. Danh sách Thành viên Nhóm & Phân công

| STT | Họ và Tên | Email FSB | Vai trò chính trong Đồ án & Bảo vệ |
|---|---|---|---|
| 1 | **Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Kiến trúc Hệ thống, Triển khai Watertight `pyspark.ml.Pipeline`, Chống Data Leakage & **Live Demo** |
| 2 | **Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Thiết kế Dữ liệu, EDA phân tán với PySpark RDD & Spark SQL, Phân tích xu hướng danh mục |
| 3 | **Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Đặt vấn đề, Động lực kinh doanh, Nền tảng Big Data (3Vs, Hadoop vs Spark) & Liên kết Giáo trình |
| 4 | **Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | So sánh 4 Mô hình MLlib, Cross-Validation (Ridge/ElasticNet), Phân tích lỗi, Scalability & Kết luận |

---

## 2. Mức độ Bám sát Giáo trình Môn Big Data

Đồ án tích hợp trực tiếp **toàn bộ 4 khối kiến thức cốt lõi** từ 14 tài liệu môn học:

1. **Nền tảng Big Data, Hadoop/HDFS/YARN & MapReduce vs Spark:** Giải thích đặc trưng 3Vs/4Vs trong đánh giá thương mại điện tử, vì sao Disk I/O theo từng vòng lặp của MapReduce kém hiệu quả cho ML/NLP lặp lại, và cách Spark In-Memory DAG + Partitions giải quyết triệt để.
2. **PySpark RDD (Ch. 2):** Áp dụng `flatMap`, `filter`, `map`, `reduceByKey`, `sortBy` với hàm `lambda` để đếm từ trong 19.819 review tích cực/tiêu cực.
3. **PySpark DataFrames & Spark SQL (Ch. 3):** Khai báo `StructType` cho dataset Kaggle, `createOrReplaceTempView("reviews")` và truy vấn phân tích tỷ lệ cảm xúc theo danh mục, division và nhóm tuổi.
4. **Machine Learning với PySpark (`pyspark.ml` — 4 chương):**
   - **Data Preparation & NLP:** `regexp_replace`, `Tokenizer`, `StopWordsRemover` (tùy biến giữ lại từ phủ định *not, no, never, didn't*...), `NGram`, `HashingTF`, `IDF`.
   - **One-Hot Encoding & Bucketing:** `StringIndexer`, `OneHotEncoder`, `Bucketizer` (phân nhóm độ dài review), `VectorAssembler` kết hợp TF-IDF + metadata.
   - **Chống Data Leakage & Pipeline:** Loại `rating` và `recommended_ind`, tách Train/Test 80/20 theo hash của `review_id` trước khi `fit`, đóng gói 13 stage vào một `pyspark.ml.Pipeline`.
   - **So sánh 4 Mô hình & Regularization:** `LogisticRegression` (Ridge/ElasticNet), `DecisionTreeClassifier`, `RandomForestClassifier`, `GBTClassifier`; trọng số lớp cho dữ liệu mất cân bằng; tối ưu bằng 3-fold `CrossValidator` bao toàn bộ Pipeline.
   - **Đánh giá & Mở rộng:** Precision, Recall, F1 của lớp Negative, ROC-AUC, Confusion Matrix, phân tích lỗi, benchmark partition và khối lượng dữ liệu.
5. **HDFS & YARN:** Đưa dữ liệu lên HDFS và chạy EDA với `master=yarn` trên cụm một node.

---

## 3. Kết quả Thực nghiệm Nổi bật (PySpark 3.5.5)

- **Bộ dữ liệu:** `data/womens_clothing_reviews.csv` — chuẩn hóa từ Kaggle Women's E-Commerce Clothing Reviews (CC0). Có 22.642 review chứa text; 19.819 review nhị phân được dùng cho mô hình, 2.823 review rating=3 được loại khỏi huấn luyện.
- **Mô hình được chọn:** Logistic Regression (λ = 0,05, α = 0,1) có trọng số lớp. Trên 3.967 review test, mô hình bắt được **89,0%** review tiêu cực với precision **62,4%**, F1 Negative **0,7339**, ROC-AUC **0,9672**, Accuracy 92,6% (luôn đoán Positive: 88,6%).
- **Khả năng mở rộng (Scalability):**
  - *Partition:* thời gian fit giảm từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64×; 8 partition chậm hơn 4 partition.
  - *Khối lượng:* dữ liệu tăng 8 lần (19.819 → 158.552 dòng, nhân bản) thì thời gian fit tăng 3,0 lần (8,0s → 24,4s). Đo trên một máy.

---

## 4. Cấu trúc Thư mục Dự án

```text
final-project/
├── README.md                                          # Tổng quan đồ án (file này)
├── slide-blueprint.md                                 # Thiết kế chi tiết 14 slide bảo vệ (.pptx)
├── data/
│   ├── womens_clothing_reviews.csv                    # Dataset Kaggle đã chuẩn hóa (22.642 review có text)
│   └── kaggle_womens_clothing_reviews.zip              # Bản tải công khai từ Kaggle
├── code/
│   ├── 00_prepare_kaggle_dataset.py                   # Tải/chuẩn hóa dataset Kaggle, tạo nhãn 0/1/-1
│   ├── sentiment_common.py                            # Schema, chia train/test, các stage đặc trưng dùng chung
│   ├── 01_eda_kaggle.py                               # EDA phân tán: PySpark RDD + Spark SQL + fig1, fig2
│   ├── 02_train_evaluate_pipeline.py                  # Ablation, 3-fold CV, 4 thuật toán, phân tích lỗi + fig3, fig4
│   ├── 03_predict_live_demo_kaggle.py                 # Demo: review tự viết + 5 batch mô phỏng từ tập test
│   ├── 04_scalability_benchmark.py                    # Benchmark partition và khối lượng dữ liệu + fig5
│   ├── sentiment_analysis_spark.ipynb                 # Jupyter Notebook tổng hợp có giải thích tiếng Việt
│   ├── requirements.txt                               # Danh sách thư viện Python
│   └── README_CODE.md                                 # Hướng dẫn chạy code & kịch bản Live Demo 3 phút
├── models/
│   └── best_sentiment_pipeline_model/                 # PipelineModel 13 stage đã huấn luyện sẵn
├── outputs/
│   ├── eda_summary.json                               # Số liệu EDA chuẩn từ Spark SQL & RDD
│   ├── model_metrics.json                             # Ablation, lưới CV và kết quả các mô hình
│   ├── eda_summary_yarn.json                          # Kết quả EDA khi chạy trên HDFS + YARN
│   ├── scalability_benchmark.json                     # Số liệu benchmark
│   ├── error_analysis.json                            # Mẫu phân tích lỗi (FP/FN thực tế)
│   ├── live_demo_results.json                         # Kết quả chạy Live Demo
│   ├── fig1_eda_sentiment_and_categories.png          # Biểu đồ 1: Dashboard EDA 2x2 
│   ├── fig2_top_words_rdd_comparison.png              # Biểu đồ 2: Top 15 từ Positive vs Negative (RDD)
│   ├── fig3_model_comparison_metrics.png              # Biểu đồ 3: So sánh Metrics & Thời gian 4 mô hình
│   ├── fig4_roc_curves_and_confusion_matrix.png       # Biểu đồ 4: Đường cong ROC & Confusion Matrix
│   └── fig5_cv_hyperparameter_and_scalability.png     # Biểu đồ 5: Heatmap CV Grid & Scalability Benchmark
└── docs/
    ├── 01_Bao_cao_cuoi_khoa_Sentiment_Analysis_Spark.md    # Báo cáo học thuật đầy đủ 
    ├── 02_Huong_dan_ky_thuat_va_QA.md                      # Giải thích kỹ thuật từng API + 15 câu hỏi Q&A bảo vệ
    └── 03_Phan_chia_cong_viec_va_Script_thuyet_trinh.md    # Phân công 4 thành viên + Kịch bản thuyết trình
```

---

## 5. Lệnh Chạy Nhanh (Quick Start)

```bash
# 1. Cài đặt (Java 8, 11 hoặc 17 + Python 3.10-3.11)
pip install -r code/requirements.txt

# 2. Chuẩn hóa dữ liệu và EDA -> fig1, fig2
python code/00_prepare_kaggle_dataset.py
python code/01_eda_kaggle.py

# 3. Ablation, cross-validation, so sánh mô hình -> fig3, fig4, lưu model (khoảng 8 phút)
python code/02_train_evaluate_pipeline.py

# 4. Benchmark -> fig5 (khoảng 5 phút, nên chạy khi máy rảnh)
python code/04_scalability_benchmark.py

# 5. Demo từ model đã lưu (khoảng 30 giây)
python code/03_predict_live_demo_kaggle.py

# 6. Sinh lại slide từ outputs/*.json (cần python-pptx, Pillow)
python slides/build_slides.py
```

Cách chạy trên HDFS + YARN: xem [code/README_CODE.md](code/README_CODE.md).
