# SLIDE BLUEPRINT (15 SLIDES) — SENTIMENT ANALYSIS WITH APACHE SPARK

**Mục đích:** Bản thiết kế chi tiết nội dung, số liệu đã kiểm chứng và đường dẫn biểu đồ PNG (300 DPI) cho Giai đoạn 2 tạo tệp trình chiếu `.pptx` chuyên nghiệp (tông màu học thuật hiện đại: Deep Navy `#0F172A`, Teal `#0D9488`, Royal Blue `#2563EB`, Coral `#E11D48`, hỗ trợ đầy đủ font tiếng Việt).

**Thông tin chung:**
- **Đề tài:** Sentiment Analysis with Apache Spark (PySpark 3.5.5)
- **Nhóm 4 thành viên (FSB):** Nguyễn Công Trọng (`trong25MS13297@fsb.edu.vn`), Nguyễn Văn Vũ (`vu25MS13298@fsb.edu.vn`), Phạm Ngọc Hoà (`hoa25MS13299@fsb.edu.vn`), Dương Long Sơn (`son25MS13300@fsb.edu.vn`)
- **Tổng thời lượng trình bày:** 16–18 phút (gồm 3 phút Live Demo)

---

## DANH SÁCH 15 SLIDE CHI TIẾT

### Slide 1 — Trang bìa (Title Slide)
- **Người trình bày:** Phạm Ngọc Hoà
- **Tiêu đề:** PHÂN TÍCH CẢM XÚC KHÁCH HÀNG THƯƠNG MẠI ĐIỆN TỬ PHÂN TÁN VỚI APACHE SPARK
- **Phụ đề:** Đồ án Cuối khóa Môn Big Data (FSB) — Sentiment Analysis with PySpark MLlib
- **Thông tin nhóm:** Danh sách 4 thành viên + Email FSB | Apache Spark 3.5.5 • PySpark • 12/2026
- **Bố cục:** Dark Navy hero cover với accent Teal, 4 badge công nghệ (`PySpark RDD`, `Spark SQL`, `MLlib Pipeline`, `Cross-Validation`).

### Slide 2 — Bài toán & Động lực Kinh doanh (Problem & Motivation)
- **Người trình bày:** Phạm Ngọc Hoà
- **Nội dung chính:**
  - 4 thẻ **Big Data 4Vs** trong đánh giá TMĐT: Volume (triệu bình luận), Variety (văn bản phi cấu trúc + metadata), Velocity (đỉnh mùa vụ Q4 gấp 2,3×), Veracity (phủ định, tương phản, mỉa mai, ~4% nhiễu nhãn).
  - Giới hạn của hệ thống đơn máy (`pandas`/`scikit-learn` → tràn RAM) & nhu cầu cảnh báo sớm chất lượng sản phẩm.
  - 4 mục tiêu cụ thể của đồ án.

### Slide 3 — Nền tảng Big Data: Hadoop MapReduce vs Spark & Liên kết Giáo trình
- **Người trình bày:** Phạm Ngọc Hoà
- **Nội dung chính:**
  - Bảng so sánh 4 tiêu chí: **Hadoop MapReduce** (Disk I/O sau mỗi job, chậm cho ML lặp) vs **Apache Spark** (In-Memory DAG, Lazy Evaluation, nhanh hơn 10–100×, thống nhất Batch/SQL/ML/Streaming).
  - Sơ đồ ánh xạ 4 khối giáo trình vào đồ án: (1) Big Data/Spark Core → (2) PySpark RDD → (3) DataFrames & Spark SQL → (4) `pyspark.ml` (TF-IDF, OHE, Bucketizer, Regularization, Pipeline, CV, Ensembles).

### Slide 4 — Thiết kế Bộ dữ liệu Benchmark & Nguyên tắc Chống Rò rỉ Dữ liệu
- **Người trình bày:** Nguyễn Văn Vũ
- **Nội dung chính:**
  - KPI Strip: **25.000 đánh giá** | **6,14 MB** | **6 danh mục** | **24 tháng (2024–2025)** | **100% Offline Reproducible**.
  - Bảng lược đồ `StructType` tường minh (8 cột) với điểm nhấn đỏ: **LOẠI BỎ `rating` (1–5 sao) khỏi ML features để chống Target Leakage**.
  - Cấu trúc độ khó NLP thực tế: 66% rõ ràng, 18% tương phản, 9–10% phủ định, 5–6% mỉa mai/tinh tế, ~4% nhiễu nhãn tự nhiên.

### Slide 5 — Khám phá Dữ liệu Phân tán với Spark SQL (EDA Dashboard)
- **Người trình bày:** Nguyễn Văn Vũ
- **Hình ảnh chèn (Full-width left/center):** `/workspace/big-data-final-project/outputs/fig1_eda_sentiment_and_categories.png`
- **3 Callout Insight bên cạnh/dưới:**
  - Lớp nhãn: **58,72% Positive** (14.679) vs **41,28% Negative** (10.321); bình luận tiêu cực nhận nhiều `helpful_votes` hơn (4,45 vs 3,85).
  - Danh mục rủi ro cao nhất: **Fashion & Apparel (53,6% Pos)** & **Electronics (56,2% Pos)**; cao nhất: **Books & Media (67,3%)**.
  - Verified Purchase tích cực hơn **+7,05%** (60,0% vs 53,0%); đỉnh mùa vụ **1.951 review vào tháng 12/2025**.

### Slide 6 — Phân tích Tần suất Từ Phân tán bằng PySpark RDD
- **Người trình bày:** Nguyễn Văn Vũ
- **Hình ảnh chèn:** `/workspace/big-data-final-project/outputs/fig2_top_words_rdd_comparison.png`
- **Nội dung chính:**
  - Chuỗi RDD: `filter → flatMap → map(w, 1) → reduceByKey → sortBy` hoàn tất trong khoảng **1,62 giây** trên 25.000 văn bản.
  - **Phát hiện NLP then chốt:** Từ `good` xuất hiện tới **1.574 lần trong đánh giá tiêu cực** (do câu phủ định/tương phản như *"not good"*) → Cơ sở kỹ thuật buộc phải giữ lại 26 từ phủ định trong `StopWordsRemover`.

### Slide 7 — Kiến trúc Hệ thống End-to-End trên Apache Spark 3.5.5
- **Người trình bày:** Nguyễn Công Trọng
- **Nội dung chính:**
  - Sơ đồ khối 5 tầng rõ ràng (Ingestion `StructType` + Drop `rating` → Dual EDA RDD/SQL → Anti-Leakage 80/20 Split [`20.125` Train / `4.875` Test] → Watertight 11-Stage `pyspark.ml.Pipeline` + 3-Fold CV → Saved `PipelineModel` & Micro-Batch Alerting).
  - Điểm mạnh kỹ thuật: Một mã nguồn thống nhất, sẵn sàng đổi `local[*]` sang cụm YARN/Kubernetes.

### Slide 8 — Kỹ thuật Đặc trưng & Watertight Pipeline 11 Giai đoạn
- **Người trình bày:** Nguyễn Công Trọng
- **Nội dung chính:**
  - Chia 2 luồng trực quan hợp nhất tại `VectorAssembler`:
    - **Luồng NLP (4 stages):** `regexp_replace` → `Tokenizer` → `StopWordsRemover` *(giữ 26 từ phủ định)* → `HashingTF(1024)` → `IDF(minDocFreq=5)`.
    - **Luồng Metadata (5 stages):** `StringIndexer` + `OneHotEncoder` (`product_category`, `verified_purchase`) + `Bucketizer` (`review_word_count`: 0–20–35–50–∞) + `helpful_votes` + `exclamation_count`.
  - Khung nổi bật **Anti-Leakage Guarantee:** Toàn bộ 11 stages chỉ `.fit()` trên tập Train (`20.125` dòng), không bao giờ nhìn thấy tập Test (`4.875` dòng).

### Slide 9 — Đối chứng 4 Mô hình PySpark MLlib (Benchmark)
- **Người trình bày:** Dương Long Sơn
- **Hình ảnh chèn:** `/workspace/big-data-final-project/outputs/fig3_model_comparison_metrics.png`
- **Bảng tóm tắt số liệu chuẩn (Test = 4.875):**
  - **Tuned LR (CV Lasso):** AUC **0,9609** | Acc **96,02%** | F1 **96,03%** | Full Pipeline **3,41s**
  - **LR (L2 Baseline):** AUC **0,9608** | Acc **96,02%** | F1 **96,03%** | Fit **2,73s**
  - **GBT (25 iter):** AUC **0,9580** | Acc **95,88%** | F1 **95,88%** | Fit **7,30s**
  - **Random Forest (30 trees):** AUC **0,9556** | Acc **91,86%** | F1 **91,78%** | Fit **1,82s**
  - **Decision Tree (depth=8):** AUC **0,9006** | Acc **91,53%** | F1 **91,44%** | Fit **1,27s**
- **Thông điệp chính:** LR thắng tuyệt đối trên TF-IDF thưa cao chiều; Ensemble (RF/GBT) vượt trội rõ rệt so với Decision Tree đơn lẻ.

### Slide 10 — Đánh giá Đường cong ROC & Ma trận Nhầm lẫn (Tuned LR)
- **Người trình bày:** Dương Long Sơn
- **Hình ảnh chèn:** `/workspace/big-data-final-project/outputs/fig4_roc_curves_and_confusion_matrix.png`
- **Số liệu nhấn mạnh:**
  - **Confusion Matrix (N_test = 4.875):** TP = **2.764 (56,7%)**, TN = **1.917 (39,3%)**, FP = **76 (1,6%)**, FN = **118 (2,4%)**.
  - Tổng dự đoán đúng: **4.681 / 4.875 (96,02%)**; Weighted Precision = **96,05%**, Weighted Recall = **96,02%**.
  - CV AUC (0,9633) ≈ Test AUC (0,9609) → **Không bị Overfitting**.

### Slide 11 — Phân tích Lỗi (Error Analysis) & Giá trị Nghiệp vụ
- **Người trình bày:** Dương Long Sơn
- **Nội dung chính:**
  - Phân tích 2 mẫu lỗi thực tế từ `error_analysis.json`: `REV-18238` (FP: văn bản khen ngợi rõ ràng nhưng nhãn gốc = 0) & `REV-12345` (FN: văn bản chê thậm tệ nhưng nhãn gốc = 1) → Xác nhận sai số 3,98% trùng khớp giới hạn nhiễu nhãn ~4%.
  - Phân tích trung thực giới hạn `HashingTF(1024)` + từ OOV (`leaked`) từ ca `DEMO-02`.
  - 3 ứng dụng nghiệp vụ trực tiếp: Cảnh báo sớm lô hàng lỗi (Electronics/Fashion), tự động phân luồng CSKH ưu tiên phản hồi tiêu cực, đo lường sức khỏe thương hiệu theo mùa vụ.

### Slide 12 — Cross-Validation (Ridge vs Lasso) & Big Data Scalability Benchmark
- **Người trình bày:** Dương Long Sơn
- **Hình ảnh chèn:** `/workspace/big-data-final-project/outputs/fig5_cv_hyperparameter_and_scalability.png`
- **3 KPI nổi bật (khớp 3 panel của `fig5`):**
  - **3-Fold CV (27 fits trong 28,27s):** Lasso L1 (`λ=0.001, α=1.0`) đạt đỉnh **0,9633**; phạt quá mạnh (`λ=0.1`) làm Lasso sụt xuống 0,9352 trong khi Ridge L2 giữ 0,9627.
  - **Partition Scaling (25k dòng):** **4 partitions tối ưu (1,61s — nhanh gấp 2,11× so với 1 partition 3,39s)**; 8 partitions (2,13s) minh họa overhead khi over-partition.
  - **Volume Scaling (10k → 100k dòng):** Dữ liệu tăng **10×**, thời gian chỉ tăng **1,75×** (1,86s → 3,25s), thông lượng tăng **5,7×** đạt **30.799 dòng/giây**.

### Slide 13 — Live Demo: Suy luận Thời gian thực & Giám sát Micro-Batch
- **Người trình bày:** Nguyễn Công Trọng (kết hợp chạy trực tiếp `python code/03_predict_live_demo.py`)
- **Nội dung chính:**
  - Nạp sẵn `PipelineModel` 11 stages trong **5,44s**.
  - **Demo 1 (8 Custom Reviews trong 988,9 ms):** Đạt 7/8 ca khó (Negation `90,3%`, Negative Negation `95,3%`, Contrast `90,2%`, Sarcasm `90,5%`).
  - **Demo 2 (5 Micro-Batches × 200 reviews, 280–641 ms/batch):** Tự động bật **`ALERT: HIGH NEGATIVE SPIKE!`** cho **Electronics (52,0% Neg)** & **Fashion (47,0% Neg)**; trạng thái `NORMAL` cho Books (36,5%), Home (43,5%), Beauty (44,0%).

### Slide 14 — Hạn chế Hiện tại & Hướng Phát triển Tương lai
- **Người trình bày:** Dương Long Sơn
- **Nội dung chính (2 cột cân đối):**
  - **Cột trái — Hạn chế hiện tại:** Unigram `HashingTF(1024)` có va chạm băm/OOV; phân loại nhị phân chưa tách khía cạnh (ABSA); thực nghiệm chạy cục bộ `local[*]`.
  - **Cột phải — Lộ trình nâng cấp (Future Work):** `CountVectorizer` + `NGram(2)` (Bigrams); **Kafka → Spark Structured Streaming → Delta Lake → Dashboard**; tích hợp **Spark NLP / DistilBERT / PhoBERT** qua Pandas UDF cho tiếng Việt & ABSA.

### Slide 15 — Tổng kết, Đóng góp Nhóm & Q&A
- **Người trình bày:** Dương Long Sơn (cả 4 thành viên cùng trả lời Q&A)
- **Nội dung chính:**
  - 4 thành tựu cốt lõi (Bám sát 100% giáo trình • ROC-AUC 0,9609 / F1 96,03% • 30.799 dòng/giây • Live Demo hoàn chỉnh).
  - Bảng đóng góp công bằng 4 thành viên & Tài liệu tham khảo chọn lọc (Zaharia et al. 2016; Meng et al. 2016; Devisetty 2024; Collier 2024).
  - Lời cảm ơn & Mời hội đồng đặt câu hỏi (Q&A).
