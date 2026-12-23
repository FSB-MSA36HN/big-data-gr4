# BÁO CÁO ĐỒ ÁN CUỐI KHÓA MÔN BIG DATA

## XÂY DỰNG HỆ THỐNG PHÂN TÍCH CẢM XÚC KHÁCH HÀNG THƯƠNG MẠI ĐIỆN TỬ PHÂN TÁN VỚI APACHE SPARK (PYSPARK)

**Chương trình đào tạo:** Thạc sĩ / Sau đại học — Viện Quản trị & Công nghệ FSB  
**Môn học:** Big Data (Dữ liệu lớn)  
**Chủ đề:** Sentiment Analysis with Apache Spark  
**Nhóm thực hiện (4 thành viên):**
- **Nguyễn Công Trọng** — `trong25MS13297@fsb.edu.vn`
- **Nguyễn Văn Vũ** — `vu25MS13298@fsb.edu.vn`
- **Phạm Ngọc Hoà** — `hoa25MS13299@fsb.edu.vn`
- **Dương Long Sơn** — `son25MS13300@fsb.edu.vn`

---

## TÓM TẮT ĐIỀU HÀNH (EXECUTIVE SUMMARY)

Trong kỷ nguyên thương mại điện tử quy mô lớn, mỗi phút trên Internet sản sinh hàng trăm nghìn lượt đánh giá sản phẩm, bình luận mạng xã hội và phản hồi dịch vụ ở dạng văn bản phi cấu trúc. Việc khai thác thủ công hoặc sử dụng các thư viện xử lý đơn máy (như `pandas` hay `scikit-learn`) nhanh chóng chạm trần bộ nhớ RAM và không thể đáp ứng yêu cầu giám sát chất lượng sản phẩm theo thời gian thực.

Đồ án này thiết kế, triển khai và kiểm chứng một **hệ thống Phân tích Cảm xúc (Sentiment Analysis) phân tán trọn gói trên nền tảng Apache Spark 3.5.5 (PySpark)**, bám sát toàn bộ hệ thống lý thuyết của môn Big Data từ RDD, DataFrame/Spark SQL đến Machine Learning Pipeline (`pyspark.ml`). Trên bộ dữ liệu chuẩn 25.000 đánh giá thương mại điện tử đa danh mục (6 danh mục sản phẩm, giai đoạn 2024–2025, 58,72% tích cực / 41,28% tiêu cực), nhóm đã xây dựng một **Watertight Pipeline gồm 11 giai đoạn** kết hợp đặc trưng văn bản **TF-IDF có giữ lại từ phủ định** (*negation-aware StopWordsRemover*) với đặc trưng có cấu trúc (**One-Hot Encoding** danh mục & trạng thái mua hàng, **Bucketizer** độ dài bình luận, số phiếu hữu ích và số dấu chấm than), đồng thời loại bỏ tường minh cột `rating` để ngăn chặn tuyệt đối hiện tượng rò rỉ dữ liệu (*Data Leakage*).

Kết quả thực nghiệm so sánh 4 thuật toán MLlib trên tập kiểm thử độc lập 4.875 đánh giá cho thấy:
1. **Tuned Logistic Regression (tinh chỉnh 3-fold CrossValidator + ParamGridBuilder, Lasso `regParam=0.001, elasticNetParam=1.0`)** đạt hiệu năng cao nhất với **ROC-AUC = 0,9609**, **Accuracy = 96,02%**, **Weighted Precision = 96,05%**, **Weighted Recall = 96,02%**, **Weighted F1 = 96,03%**, chỉ mất **3,41 giây** huấn luyện trọn Pipeline.
2. **Gradient-Boosted Trees (GBT)** bám sát với **ROC-AUC = 0,9580** và **F1 = 95,88%** nhưng tốn **7,30 giây** (chậm hơn 2,7× so với Logistic Regression baseline).
3. **Random Forest** đạt **ROC-AUC = 0,9556** (F1 = 91,78%, 1,82 giây), vượt trội rõ rệt so với **Decision Tree** đơn lẻ (**ROC-AUC = 0,9006**, F1 = 91,44%, 1,27 giây) — minh chứng thực nghiệm rõ ràng cho giá trị của học kết hợp (*Ensemble Learning*).
4. Kiểm thử khả năng mở rộng (*Scalability Benchmark*) chứng minh kiến trúc Spark đạt điểm tối ưu song song tại **4 partitions (1,61 giây — nhanh gấp 2,11× so với 1 partition)** và khi tăng quy mô dữ liệu gấp **10 lần** (từ 10.000 lên 100.000 dòng), thời gian huấn luyện chỉ tăng **1,75 lần** (1,86 giây → 3,25 giây), đẩy thông lượng xử lý tăng **5,7 lần** lên **30.799 đánh giá/giây**.

---

## 1. ĐẶT VẤN ĐỀ VÀ ĐỘNG LỰC KINH DOANH (PROBLEM & MOTIVATION)

### 1.1 Bối cảnh bài toán trong Thương mại Điện tử
Các sàn thương mại điện tử hiện đại tiếp nhận hàng triệu đánh giá khách hàng mỗi tháng với đầy đủ 4 đặc trưng của Dữ liệu lớn (**Big Data 4Vs**):
- **Volume (Khối lượng):** Hàng chục triệu bình luận tích lũy theo năm, đặc biệt tăng đột biến 1,5–2× vào mùa mua sắm Quý 4 (Black Friday, Giáng sinh, Tết).
- **Variety (Đa dạng):** Kết hợp giữa văn bản tự do phi cấu trúc (*review_text*), dữ liệu phân loại (*product_category*, *verified_purchase*), dữ liệu thời gian (*review_date*) và số đếm tương tác (*helpful_votes*).
- **Velocity (Tốc độ):** Đánh giá chảy về liên tục; nếu một lô hàng điện tử bị lỗi pin hoặc lô hàng thời trang bị sai kích cỡ, doanh nghiệp cần phát hiện đột biến phản hồi tiêu cực trong vài phút thay vì chờ báo cáo cuối tháng.
- **Veracity (Độ xác thực & Nhiễu):** Văn bản thực tế chứa nhiều sắc thái khó như câu phủ định (*"not bad at all"*, *"would not recommend"*), câu tương phản (*"giao hàng nhanh nhưng dùng 3 ngày đã hỏng"*), mỉa mai (*sarcasm*) và ~4% nhiễu nhãn do người dùng chọn nhầm số sao.

### 1.2 Hạn chế của Hệ thống Truyền thống & Mục tiêu Đồ án
Các giải pháp đơn máy (`pandas` + `scikit-learn`) yêu cầu nạp toàn bộ ma trận đặc trưng vào RAM của một máy chủ duy nhất, dẫn tới lỗi tràn bộ nhớ (*Out-of-Memory*) khi tập từ vựng và số bản ghi tăng lên hàng triệu. Trong khi đó, kiến trúc **Hadoop MapReduce** thế hệ đầu tuy phân tán tốt nhưng phải ghi dữ liệu trung gian xuống đĩa HDFS sau mỗi pha *Map* và *Reduce*, gây nghẽn cổ chai I/O nghiêm trọng đối với các thuật toán Machine Learning cần lặp đi lặp lại nhiều vòng (*iterative optimization* như L-BFGS trong Logistic Regression hay các vòng boosting trong GBT).

Do đó, đồ án đặt ra **4 mục tiêu cụ thể**:
1. Xây dựng quy trình xử lý và phân tích dữ liệu đánh giá phân tán hoàn toàn bằng **Apache Spark (PySpark)**, kết hợp nhuần nhuyễn RDD, DataFrame và Spark SQL.
2. Thiết kế một **Watertight ML Pipeline** kết hợp NLP (TF-IDF giữ từ phủ định) và đặc trưng có cấu trúc (One-Hot Encoding + Bucketizer), đảm bảo không xảy ra Data Leakage.
3. Thực nghiệm đối chứng công bằng **4 mô hình phân loại MLlib**, tối ưu hóa điều chuẩn (*Regularization*) bằng **Cross-Validation + Grid Search**, và phân tích lỗi chuyên sâu.
4. Định lượng khả năng mở rộng (*Partition & Volume Scalability*) và xây dựng **Live Demo** suy luận theo thời gian thực (custom reviews + micro-batch monitoring có cảnh báo tự động).

---

## 2. CƠ SỞ LÝ THUYẾT VÀ LIÊN KẾT CHẶT CHẼ VỚI GIÁO TRÌNH MÔN BIG DATA

### 2.1 Tiến hóa từ Hadoop MapReduce sang Apache Spark
Trong giáo trình môn Big Data (*BigData1.key*, *MapReduce*, *Hadoop For Dummies* và *Big Data Fundamentals with PySpark Ch. 1*), sự chuyển dịch từ Hadoop MapReduce sang Apache Spark được lý giải qua 4 khác biệt kiến trúc cốt lõi:

| Tiêu chí so sánh | Hadoop MapReduce (HDFS + YARN) | Apache Spark (In-Memory DAG Engine) | Ý nghĩa đối với Sentiment Analysis |
|---|---|---|---|
| **Cơ chế lưu trữ trung gian** | Ghi/đọc liên tục ra đĩa HDFS sau mỗi job Map → Reduce | Lưu trữ trên bộ nhớ RAM (RDD/DataFrame `.cache()`) | Tối ưu cho các thuật toán lặp (L-BFGS, GBT, Cross-Validation 27 lần fit) |
| **Mô hình thực thi** | Cứng nhắc 2 pha Map → Shuffle/Sort → Reduce | Đồ thị không chu trình có hướng (**DAG**) + **Lazy Evaluation** | Tối ưu hóa toàn chuỗi 11 stage trước khi thực thi (Catalyst Optimizer) |
| **Hệ sinh thái xử lý** | Chủ yếu Batch Processing (Java/Streaming) | Thống nhất Batch, SQL, MLlib, GraphX, Streaming | Một mã nguồn duy nhất cho cả huấn luyện batch và giám sát micro-batch |
| **Tốc độ cho ML lặp lại** | Chậm (nghẽn Disk I/O) | Nhanh hơn 10×–100× trong bộ nhớ | Huấn luyện 100.000 đánh giá chỉ mất **3,25 giây** trên 8 nhân CPU |

### 2.2 Bản đồ Ánh xạ Toàn bộ Kiến thức Môn học vào Đồ án

| Khối kiến thức giáo trình | Bài giảng gốc trong môn học | Ứng dụng cụ thể trong Đồ án Sentiment Analysis | Tệp mã nguồn |
|---|---|---|---|
| **Big Data & Spark Core** | *Fundamentals of Big Data (Ch. 1)*; *Machine Learning & Spark* | Khởi tạo `SparkSession.builder.master("local[*]")`, `StructType`/`StructField`, cơ chế Partition & Caching | `01_eda_rdd_sql.py`, `02_train_evaluate_pipeline.py` |
| **PySpark RDD** | *Introduction to PySpark RDD (Ch. 2)* | Phân tán đếm tần suất từ tích cực/tiêu cực bằng `filter`, `flatMap`, `map`, `reduceByKey`, `sortBy` với `lambda` | `01_eda_rdd_sql.py` (Part A) |
| **DataFrames & Spark SQL** | *Introduction to PySpark DataFrames (Ch. 3)* | `createOrReplaceTempView("reviews")`, 4 truy vấn `spark.sql(...)`, tổng hợp phân tán rồi vẽ biểu đồ bằng `matplotlib` | `01_eda_rdd_sql.py` (Part B, D) |
| **Data Prep & Text-to-Tables** | *Data Preparation (ML Ch. 2)* | `regexp_replace`, `Tokenizer`, `StopWordsRemover` (tùy biến giữ từ phủ định), `HashingTF`, `IDF` | `02_train_evaluate_pipeline.py` |
| **One-Hot Encoding & Bucketing** | *One-Hot Encoding (ML Ch. 3)* | `StringIndexer` + `OneHotEncoder` cho `product_category` & `verified_purchase`; `Bucketizer` cho độ dài bình luận; `VectorAssembler` | `02_train_evaluate_pipeline.py` |
| **Regularization (Lasso/Ridge)** | *One-Hot Encoding / Regularization (ML Ch. 3)* | Tinh chỉnh `regParam` (λ ∈ {0.001, 0.01, 0.1}) và `elasticNetParam` (α ∈ {0.0, 0.5, 1.0}: Ridge / ElasticNet / Lasso) | `02_train_evaluate_pipeline.py` (Part 2) |
| **Pipeline, Leakage & CV** | *Pipeline (ML Ch. 4)* | Loại bỏ `rating` chống rò rỉ nhãn; tách `randomSplit([0.8, 0.2], seed=42)` trước khi `fit`; đóng gói `Pipeline` + 3-fold `CrossValidator` + `ParamGridBuilder` | `02_train_evaluate_pipeline.py` |
| **Ensembles & Evaluation** | *Pipeline (ML Ch. 4)*; *Overview of MLlib* | So sánh `DecisionTree`, `RandomForest`, `GBT`, `LogisticRegression` theo Confusion Matrix, Accuracy, Precision, Recall, F1, ROC-AUC | `02_train_evaluate_pipeline.py` (Part 1, 3) |

---

## 3. THIẾT KẾ DỮ LIỆU VÀ KHÁM PHÁ PHÂN TÁN (EDA VỚI RDD & SPARK SQL)

### 3.1 Mô tả Bộ dữ liệu Benchmark (`ecommerce_reviews_25k.csv`)
Để đảm bảo tính tái lập 100% (*offline reproducibility*) khi bảo vệ cuối khóa và kiểm thử trọn vẹn sự kết hợp giữa **văn bản phi cấu trúc** và **metadata có cấu trúc**, nhóm xây dựng bộ dữ liệu chuẩn gồm **25.000 đánh giá thương mại điện tử** (dung lượng 6,14 MB, `seed=42`, sinh bởi `code/00_generate_dataset.py`) trải dài 24 tháng (01/2024 – 12/2025) trên 6 danh mục sản phẩm.

*Tính trung thực học thuật:* Báo cáo ghi nhận rõ đây là **bộ dữ liệu mô phỏng có kiểm soát (synthetic e-commerce benchmark corpus)** được thiết kế có chủ đích nhằm mô phỏng sát thách thức NLP thực tế — bao gồm 66% câu cảm xúc rõ ràng, 18% câu tương phản (*mixed/contrast*), 9–10% câu phủ định (*negation*), 5–6% câu mỉa mai/tinh tế (*sarcasm/subtle*), cùng ~4% nhiễu nhãn tự nhiên (mô phỏng trường hợp người mua chọn nhầm số sao hoặc đánh giá 3 sao mơ hồ). Nhờ vậy, bài toán không bị phân tách tầm thường 100% mà phản ánh đúng giới hạn Bayes thực tế (~96%).

**Lược đồ dữ liệu tường minh (`StructType`):**

| Tên cột | Kiểu Spark | Vai trò trong Hệ thống | Ghi chú Anti-Leakage |
|---|---|---|---|
| `review_id` | `StringType` | Định danh duy nhất (`REV-00001`..`REV-25000`) | Chỉ dùng truy vết lỗi (Error Analysis) |
| `product_category` | `StringType` | 6 danh mục sản phẩm | Mã hóa qua `StringIndexer` → `OneHotEncoder` |
| `verified_purchase` | `StringType` | Trạng thái xác minh mua hàng (`Yes`/`No`) | Mã hóa qua `StringIndexer` → `OneHotEncoder` |
| `review_date` | `StringType` | Ngày đăng (`YYYY-MM-DD`) | Dùng cho phân tích chuỗi thời gian Spark SQL |
| `helpful_votes` | `IntegerType` | Số lượt bình chọn hữu ích (phân phối đuôi dài) | Đưa vào `VectorAssembler` |
| `rating` | `IntegerType` | Số sao (1–5) | **LOẠI BỎ KHỎI ML FEATURES** để chống Data Leakage |
| `review_text` | `StringType` | Nội dung bình luận đa câu (TB ~33 từ) | Xử lý qua chuỗi NLP → TF-IDF 1.024 chiều |
| `sentiment_label` | `IntegerType` | Nhãn mục tiêu: `1` (Positive) / `0` (Negative) | Biến mục tiêu phân loại nhị phân |

### 3.2 Kết quả Khám phá bằng Spark SQL (`01_eda_rdd_sql.py`)

1. **Phân bố lớp tổng thể:** Tập dữ liệu có độ mất cân bằng nhẹ mang tính thực tế cao — **14.679 đánh giá Tích cực (58,72%)** và **10.321 đánh giá Tiêu cực (41,28%)**. Độ dài trung bình tương đồng giữa hai lớp (33,62 từ ở nhóm tích cực so với 32,86 từ ở nhóm tiêu cực), nhưng **đánh giá tiêu cực nhận được nhiều phiếu hữu ích hơn** (trung bình **4,45** so với **3,85** phiếu) — phù hợp với hành vi người mua thường đánh dấu hữu ích cho các cảnh báo lỗi sản phẩm.

2. **Phân tích theo 6 Danh mục sản phẩm (Spark SQL `GROUP BY`):**

| Danh mục sản phẩm | Tổng đánh giá | Tích cực | Tiêu cực | Tỷ lệ Tích cực (%) | Điểm sao TB | Độ dài TB (từ) |
|---|---:|---:|---:|---:|---:|---:|
| **Books & Media** | 3.487 | 2.348 | 1.139 | **67,34%** | 3,55 | 33,1 |
| **Sports & Outdoors** | 3.007 | 1.870 | 1.137 | **62,19%** | 3,41 | 33,4 |
| **Home & Kitchen** | 5.044 | 3.024 | 2.020 | **59,95%** | 3,35 | 33,7 |
| **Electronics** | 6.051 | 3.402 | 2.649 | **56,22%** | 3,24 | 33,1 |
| **Beauty & Personal Care** | 2.985 | 1.662 | 1.323 | **55,68%** | 3,20 | 33,6 |
| **Fashion & Apparel** | 4.426 | 2.373 | 2.053 | **53,62%** | 3,16 | 33,0 |

*Nhận định nghiệp vụ:* **Fashion & Apparel (53,62%)** và **Electronics (56,22%)** là hai danh mục có tỷ lệ phàn nàn cao nhất (lần lượt 46,38% và 43,78% tiêu cực), bắt nguồn từ sai lệch kích cỡ/chất vải và lỗi kỹ thuật (pin, kết nối Bluetooth). Ngược lại, **Books & Media** đạt độ hài lòng cao nhất (67,34%).

3. **Ảnh hưởng của trạng thái Verified Purchase:** Đánh giá đã xác minh mua hàng (**20.435 dòng**, chiếm 81,74%) có tỷ lệ tích cực **60,00%** (điểm sao TB 3,34), cao hơn đáng kể **+7,05 điểm phần trăm** so với nhóm chưa xác minh (**4.565 dòng**, tỷ lệ tích cực **52,95%**, điểm sao TB 3,13). Điều này khẳng định `verified_purchase` là một biến metadata giàu tín hiệu dự báo cần được đưa vào mô hình qua `OneHotEncoder`.

4. **Xu hướng mùa vụ (Monthly Trend 2024–2025):** Lưu lượng đánh giá duy trì ổn định quanh mức 750–1.050 lượt/tháng trong Quý 1–Quý 3 nhưng tăng vọt vào Quý 4, đạt đỉnh **1.951 đánh giá vào tháng 12/2025** (gấp ~2,3× tháng thấp điểm). Điều này minh họa trực tiếp áp lực **Velocity** đòi hỏi hệ thống phải có khả năng mở rộng đàn hồi (*horizontal scaling*) với Apache Spark.

### 3.3 Phân tích Tần suất Từ Phân tán bằng PySpark RDD
Sử dụng chuỗi phép biến đổi RDD kinh điển `filter -> flatMap -> map(lambda w: (w, 1)) -> reduceByKey(lambda a, b: a + b) -> sortBy` trên 25.000 văn bản (hoàn tất trong khoảng **1,62 giây**):
- **Nhóm từ đặc trưng Tích cực:** *solid* (2.759), *well* (2.393), *quick* (2.336), *reliable* (2.318), *recommend* (2.041), *great* (1.961), *good* (1.851).
- **Nhóm từ đặc trưng Tiêu cực:** *frustrating* (2.291), *money* (1.704 — trong cụm *"waste of money"*), *refund* (1.465), *packaging* (1.414), *better* (1.304 — *"expected much better"*), *price* (1.255).
- **Phát hiện NLP quan trọng:** Từ **"good"** xuất hiện tới **1.574 lần trong các đánh giá tiêu cực** (chỉ kém 1.851 lần ở nhóm tích cực!) do các cấu trúc phủ định và tương phản như *"not sure how this has good ratings"*, *"not good"*, *"looks good in photos, though broken"*. Đây chính là lý do trực tiếp khiến nhóm phải **tùy biến `StopWordsRemover` giữ lại các từ phủ định** thay vì dùng danh sách mặc định của Spark.

---

## 4. KIẾN TRÚC HỆ THỐNG VÀ PIPELINE MACHINE LEARNING PHÂN TÁN

### 4.1 Kiến trúc Tổng thể (System Architecture)

```mermaid
flowchart LR
    A["Raw CSV Data<br/>25,000 Reviews<br/>(6.14 MB)"] --> B["SparkSession<br/>Explicit StructType<br/>& Drop 'rating'"]
    B --> C1["Branch 1: PySpark RDD<br/>flatMap → filter → reduceByKey<br/>Lexicon EDA"]
    B --> C2["Branch 2: Spark SQL<br/>TempView 'reviews'<br/>Category / Seasonal KPIs"]
    B --> D["randomSplit 80/20<br/>seed=42<br/>Anti-Leakage Boundary"]
    D --> E["Watertight pyspark.ml.Pipeline (11 Stages)<br/>NLP: Tokenizer → Negation-Aware StopWords → HashingTF(1024) → IDF<br/>Metadata: StringIndexer → OneHotEncoder + Bucketizer<br/>Fusion: VectorAssembler → Classifier"]
    E --> F["3-Fold CrossValidator<br/>+ ParamGridBuilder<br/>Ridge / ElasticNet / Lasso"]
    F --> G["Saved PipelineModel<br/>models/best_sentiment_pipeline_model"]
    G --> H["Live Demo & Micro-Batch<br/>Monitoring (Alert >45% Neg)"]
```

### 4.2 Thiết kế Watertight Pipeline 11 Giai đoạn & Chống Data Leakage
Bám sát bài giảng *Pipeline* của Andrew Collier (*"leaky vs watertight model"*), hệ thống áp dụng **2 lớp phòng vệ chống Data Leakage nghiêm ngặt**:
1. **Loại bỏ rò rỉ nhãn (Target Leakage Prevention):** Cột `rating` (1–5 sao) có tương quan gần như tuyệt đối với `sentiment_label` (TB 4,54 sao ở nhóm tích cực vs 1,55 sao ở nhóm tiêu cực). Trong thực tế sản xuất (phân tích bình luận mạng xã hội, chat CSKH, ticket phản hồi), doanh nghiệp không có sẵn số sao. Vì vậy `df.drop("rating")` được thực hiện ngay bước tiền xử lý đầu tiên.
2. **Ranh giới Train/Test kín nước:** Tập dữ liệu được tách `randomSplit([0.8, 0.2], seed=42)` thành **Train = 20.125 dòng** và **Test = 4.875 dòng** *trước khi* huấn luyện `IDF`, `StringIndexer`, `OneHotEncoder` và bộ phân loại. Mọi thống kê IDF và ánh xạ chỉ số đều chỉ học từ tập Train, sau đó áp dụng đồng nhất lên tập Test thông qua đối tượng `PipelineModel`.

**Chi tiết 11 Stage trong `PipelineModel`:**
1. `Tokenizer`: Tách văn bản đã làm sạch bằng `regexp_replace` thành mảng từ (`tokens`).
2. `StopWordsRemover` *(Tùy biến giữ từ phủ định)*: Loại bỏ hư từ tiếng Anh mặc định nhưng **bảo toàn 26 từ phủ định cốt lõi** (*not, no, nor, never, cannot, don't, doesn't, didn't, isn't, wasn't, wouldn't, couldn't, nothing*...).
3. `HashingTF(numFeatures=1024)`: Ánh xạ token vào vector tần suất thưa (*SparseVector*) cố định 1.024 chiều bằng kỹ thuật băm *MurmurHash3*, không cần quét từ điển toàn cục (tối ưu cho Big Data).
4. `IDF(minDocFreq=5)`: Giảm trọng số các từ xuất hiện quá phổ biến và loại bỏ nhiễu hiếm xuất hiện dưới 5 văn bản.
5–6. `StringIndexer` + `OneHotEncoder` cho `product_category` (6 danh mục → vector thưa kích thước k−1, tránh thứ tự giả như bài giảng *One-Hot Encoding*).
7–8. `StringIndexer` + `OneHotEncoder` cho `verified_purchase` (`Yes`/`No`).
9. `Bucketizer`: Phân nhóm `review_word_count` thành 4 khoảng `[0–20, 20–35, 35–50, 50+]` (áp dụng trực tiếp kỹ thuật *Bucketing* trong giáo trình).
10. `VectorAssembler`: Hợp nhất vector TF-IDF (1.024 chiều) với các đặc trưng metadata (`category_ohe`, `verified_ohe`, `length_bucket`, `helpful_votes`, `exclamation_count`) thành vector `features` duy nhất.
11. **Estimator (Classifier):** Một trong 4 thuật toán MLlib được đưa vào so sánh chuẩn hóa.

---

## 5. KẾT QUẢ THỰC NGHIỆM VÀ ĐÁNH GIÁ CHUYÊN SÂU

### 5.1 So sánh 4 Mô hình Phân loại PySpark MLlib (Test Set: N = 4.875)

Toàn bộ 4 thuật toán được huấn luyện và đánh giá trên cùng tập Train (20.125 dòng), cùng tập Test (4.875 dòng) và cùng không gian đặc trưng 1.024 chiều TF-IDF + metadata:

| Mô hình (PySpark MLlib) | ROC-AUC | Accuracy | Precision (W) | Recall (W) | F1-Score (W) | Thời gian Train | Nhận xét kỹ thuật |
|---|---:|---:|---:|---:|---:|---:|---|
| **Tuned Logistic Regression (CV — Lasso)** | **0,9609** | **96,02%** | **96,05%** | **96,02%** | **96,03%** | **3,41s*** | **Tốt nhất toàn diện**; L1 chọn lọc đặc trưng thưa hiệu quả |
| Logistic Regression (L2 Baseline) | 0,9608 | 96,02% | 96,05% | 96,02% | 96,03% | 2,73s | Rất mạnh, tuyến tính phù hợp không gian TF-IDF cao chiều |
| Gradient-Boosted Trees (GBT, 25 iter) | 0,9580 | 95,88% | 95,90% | 95,88% | 95,88% | 7,30s | Ensemble mạnh nhất nhưng chậm gấp 2,7× LR |
| Random Forest (30 trees, depth=8) | 0,9556 | 91,86% | 92,01% | 91,86% | 91,78% | 1,82s | AUC cao (+5,5% so với DT) nhưng ngưỡng mặc định 0,5 bị lệch nhẹ |
| Decision Tree (depth=8) | 0,9006 | 91,53% | 91,71% | 91,53% | 91,44% | **1,27s** | Nhanh nhất nhưng dễ overfit cục bộ, AUC thấp nhất |

*Ghi chú: Thời gian 3,41 giây của Tuned LR bao gồm fit lại trọn bộ 11 stage (cả TF-IDF + OHE + Classifier) từ dữ liệu thô; thời gian 4 mô hình trên chỉ tính riêng bước fit bộ phân loại trên tập đặc trưng đã chuẩn bị (thời gian fit riêng feature pipeline là 3,91 giây).*

**Phân tích sâu từ góc nhìn Học máy & Giáo trình:**
- **Vì sao Logistic Regression thắng cả Random Forest và GBT trên dữ liệu văn bản TF-IDF?** Trong không gian vector thưa 1.024 chiều (sparse high-dimensional text), ranh giới phân tách cảm xúc mang tính cộng tuyến tính (tổng trọng số các từ khóa tích cực trừ đi từ khóa tiêu cực). Logistic Regression tối ưu hóa lồi toàn cục trên toàn bộ 1.024 chiều cùng lúc, trong khi các thuật toán cây quyết định (DT/RF) chỉ rẽ nhánh trên từng đặc trưng đơn lẻ ở mỗi nút nên cần độ sâu lớn mới bao phủ đủ từ vựng.
- **Minh chứng Ensemble Learning:** So sánh theo ROC-AUC đúng như giáo trình *Pipeline (Ch. 4)*: **Decision Tree (0,9006) < Random Forest (0,9556) < GBT (0,9580)** — chứng tỏ cả hai cơ chế *Bagging* (RF) và *Boosting* (GBT) đều giảm phương sai và cải thiện mạnh khả năng xếp hạng xác suất so với một cây đơn lẻ.

### 5.2 Tối ưu Siêu tham số với 3-Fold CrossValidator & Regularization (Ridge vs ElasticNet vs Lasso)

Nhóm chạy tìm kiếm lưới (`ParamGridBuilder`) gồm **9 cấu hình** (λ ∈ {0.001, 0.01, 0.1} × α ∈ {0.0, 0.5, 1.0}) nhân với **3-fold Cross-Validation** (**27 lượt huấn luyện phân tán**, hoàn tất trong **28,27 giây** với `parallelism=4`):

| `regParam` (λ) | `0.0` (Ridge — L2) | `0.5` (ElasticNet) | `1.0` (Lasso — L1) |
|---|---:|---:|---:|
| **0.001** | 0,9629 | 0,9633 | **0,9633 (Tốt nhất)** |
| **0.01** | 0,9630 | 0,9612 | 0,9605 |
| **0.1** | 0,9627 | 0,9606 | 0,9352 |

**Nhận xét quan trọng về Điều chuẩn (Regularization):**
- Tại cường độ phạt nhẹ (λ = 0.001), **Lasso (L1, `elasticNetParam=1.0`)** và ElasticNet đạt CV ROC-AUC cao nhất (**0,9633**), vì hình phạt L1 đưa hệ số các bucket băm nhiễu về đúng 0 (*feature selection* đúng như bài giảng *Regularization*).
- Tuy nhiên khi phạt quá mạnh (λ = 0.1), Lasso sụt mạnh xuống **0,9352** (*underfitting* vì triệt tiêu cả những từ mang cảm xúc quan trọng), trong khi **Ridge (L2)** vẫn giữ ổn định **0,9627** nhờ chỉ co nhỏ chứ không xóa hẳn trọng số.

### 5.3 Ma trận Nhầm lẫn (Confusion Matrix) & Phân tích Lỗi (Error Analysis)

Trên tập kiểm thử **4.875 đánh giá**, mô hình **Tuned Logistic Regression** dự đoán đúng **4.681 trường hợp (96,02%)** và chỉ sai **194 trường hợp (3,98%)**:
- **True Positive (TP):** 2.764 (56,7%) | **True Negative (TN):** 1.917 (39,3%)
- **False Positive (FP):** 76 (1,6%) | **False Negative (FN):** 118 (2,4%)

Kiểm tra trực tiếp các mẫu dự đoán sai độ tin cậy cao trong `outputs/error_analysis.json` cho thấy phát hiện khoa học rất giá trị:
- **Ví dụ False Positive (`REV-18238`, Electronics, nhãn gốc=0, dự đoán=1 với xác suất 98,87%):** *"Honestly surprised by how well-made this wireless earbuds feels. Friends noticed it right away and asked where I got it because the charging speed is so good. No regrets at all with this purchase."* → Nội dung văn bản hoàn toàn tích cực, nhưng nhãn gốc bị gán 0 (tương ứng đúng ~4% **nhiễu nhãn thực tế** khi khách hàng chọn nhầm sao).
- **Ví dụ False Negative (`REV-12345`, Electronics, nhãn gốc=1, dự đoán=0 với xác suất 98,07%):** *"Very disappointed with this smartwatch; it did not live up to the listing. The bluetooth pairing is noticeably poor and feels poorly engineered. Look for a more reputable brand instead."* → Văn bản hoàn toàn tiêu cực nhưng nhãn gốc là 1.
- **Ví dụ giới hạn OOV & Va chạm băm (trong Live Demo `DEMO-02`):** Câu *"Terrible blender. It leaked on the first use and the motor stopped working after three days..."* chỉ đạt xác suất dự đoán 55,5% Positive do từ `leaked` chưa từng xuất hiện trong tập huấn luyện (*Out-of-Vocabulary*) và `HashingTF(1024)` xảy ra va chạm băm (*hash collision*) với các bucket mang trọng số dương. Đây là cơ sở thực nghiệm trực tiếp cho đề xuất nâng cấp lên `CountVectorizer` / N-grams hoặc mô hình Transformer ở phần hướng phát triển.

---

## 6. ĐÁNH GIÁ KHẢ NĂNG MỞ RỘNG (BIG DATA SCALABILITY BENCHMARK)

### 6.1 Thí nghiệm 1 — Tối ưu hóa Song song theo Số lượng Partition (25.000 dòng)

| Số Partition (`repartition(k)`) | Thời gian Fit trọn Pipeline (giây) | Thông lượng (dòng/giây) | Hệ số tăng tốc (Speedup) |
|---:|---:|---:|---:|
| **1 partition** | 3,39s | 7.374,5 | 1,00× (Baseline) |
| **2 partitions** | 2,24s | 11.177,4 | 1,51× |
| **4 partitions** | **1,61s** | **15.506,1** | **2,11× (Điểm tối ưu)** |
| **8 partitions** | 2,13s | 11.735,4 | 1,59× (Over-partition overhead) |

**Bài học kỹ thuật Big Data:** Trên tập dữ liệu 6,14 MB, tăng từ 1 lên 4 partitions tận dụng tốt đa nhân CPU giúp giảm hơn một nửa thời gian huấn luyện (3,39s → 1,61s). Tuy nhiên, tăng tiếp lên 8 partitions khiến mỗi partition chỉ còn ~768 KB — chi phí lập lịch tác vụ (*task scheduling*) và gom tổng trung gian (*shuffle/reduce overhead*) vượt quá lợi ích song song hóa. Điều này khẳng định nguyên tắc vàng trong vận hành Spark: **kích thước mỗi partition cần tương xứng với khối lượng dữ liệu** (thường 64–128 MB/partition trên cụm sản xuất).

### 6.2 Thí nghiệm 2 — Mở rộng theo Quy mô Dữ liệu (10.000 → 100.000 dòng, 8 partitions)

| Quy mô dữ liệu (dòng) | Hệ số dữ liệu | Thời gian Fit trọn Pipeline (giây) | Thông lượng (dòng/giây) |
|---:|---:|---:|---:|
| 10.000 | 1,0× | 1,86s | 5.384,9 |
| 25.000 | 2,5× | 2,08s | 12.021,4 |
| 50.000 | 5,0× | 2,48s | 20.153,9 |
| **100.000** | **10,0×** | **3,25s** | **30.799,4 (tăng 5,7×)** |

Khi quy mô dữ liệu tăng **10 lần**, thời gian huấn luyện chỉ tăng **1,75 lần** (tăng trưởng dưới tuyến tính — *sub-linear scaling*). Nguyên nhân là chi phí cố định khởi tạo DAG và JVM được phân bổ đều (*amortized*) trên tập dữ liệu lớn hơn, chứng minh sức mạnh thực sự của Apache Spark khi mở rộng lên hàng triệu bản ghi.

---

## 7. TRIỂN KHAI LIVE DEMO & ỨNG DỤNG GIÁM SÁT THỜI GIAN THỰC

Tệp `code/03_predict_live_demo.py` nạp trực tiếp mô hình đã lưu (`models/best_sentiment_pipeline_model`, 11 stages) trong **5,44 giây** và trình diễn hai kịch bản ứng dụng thực tế:
1. **Suy luận theo lô bình luận tùy chỉnh (8 mẫu phức tạp trong 988,9 ms):** Mô hình phân loại chính xác **7/8** trường hợp khó, bao gồm câu phủ định kép (*"Not bad at all! Nothing to complain about..."* → Positive 90,3%), câu phủ định tiêu cực (*"Not worth the price..."* → Negative 95,3%), câu tương phản (*"liked the sleek design... however the strap broke"* → Negative 90,2%), và cả câu mỉa mai (*"Looks amazing sitting on my shelf because the pump refuses to work"* → Negative 90,5%).
2. **Giám sát Cảm xúc Micro-Batch theo Danh mục (5 batch × 200 đánh giá, ngưỡng cảnh báo >45% tiêu cực):**
   - Thời gian xử lý mỗi micro-batch chỉ **280,6 – 641,2 ms**.
   - Hệ thống tự động phát cờ **`ALERT: HIGH NEGATIVE SPIKE!`** cho **Electronics (52,0% tiêu cực)** và **Fashion & Apparel (47,0% tiêu cực)**, trong khi giữ trạng thái **`NORMAL`** cho Books & Media (36,5% tiêu cực), Home & Kitchen (43,5%) và Beauty & Personal Care (44,0%).

---

## 8. HẠN CHẾ VÀ HƯỚNG PHÁT TRIỂN (LIMITATIONS & FUTURE WORK)

### 8.1 Hạn chế hiện tại
1. **Biểu diễn Bag-of-Words / Unigram & Va chạm băm:** `HashingTF(1024)` không nắm bắt thứ tự từ ở mức ngữ nghĩa sâu (ví dụ cụm 2 từ *"not good"* khác *"good"*) và có thể xảy ra va chạm băm (*hash collision*) cũng như yếu trước từ ngoài từ điển (*OOV*).
2. **Phân loại nhị phân (Binary Sentiment):** Chưa tách riêng lớp Trung tính (*Neutral*) và chưa thực hiện phân tích cảm xúc theo khía cạnh chi tiết (*Aspect-Based Sentiment Analysis — ABSA*, ví dụ: khen giao hàng nhưng chê pin).
3. **Môi trường thực nghiệm cục bộ (`local[*]`):** Thực nghiệm chạy trên một node 8 nhân CPU 15 GB RAM và mô phỏng luồng micro-batch từ file CSV thay vì kết nối cụm YARN/Kubernetes thực tế.

### 8.2 Hướng phát triển trong tương lai
1. **Mở rộng đặc trưng ngôn ngữ trên Spark:** Tăng `HashingTF(numFeatures=16384)` hoặc chuyển sang `CountVectorizer` + `NGram(n=2)` (Bigrams) để bắt trọn cấu trúc phủ định hai từ và loại bỏ va chạm băm.
2. **Kiến trúc Streaming sản xuất thực thụ:** Tích hợp **Apache Kafka → Spark Structured Streaming → Delta Lake → Grafana/PowerBI Dashboard** để giám sát hàng chục nghìn đánh giá/giây với độ trễ dưới 1 giây.
3. **Tích hợp Deep Learning / Transformer phân tán:** Áp dụng **Spark NLP** hoặc **Pandas UDF (`mapInPandas`)** kết hợp mô hình tiền huấn luyện nhẹ như **DistilBERT / PhoBERT** (hỗ trợ tiếng Việt) nhằm giải quyết triệt để ngữ cảnh phức tạp, mỉa mai và phân tích đa khía cạnh (ABSA).

---

## 9. TÀI LIỆU THAM KHẢO (REFERENCES)

1. Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., ... & Stoica, I. (2016). *Apache Spark: A Unified Engine for Big Data Processing*. Communications of the ACM, 59(11), 56–65.
2. Meng, X., Bradley, J., Yavuz, B., Sparks, E., Venkataraman, S., Liu, D., ... & Talwalkar, A. (2016). *MLlib: Machine Learning in Apache Spark*. Journal of Machine Learning Research, 17(34), 1–7.
3. Devisetty, U. (2024). *Big Data Fundamentals with PySpark* (Ch. 1–4: Fundamentals, RDD, DataFrames, MLlib). DataCamp Course Materials (Giáo trình môn học).
4. Collier, A. (2024). *Machine Learning with PySpark* (Ch. 1–4: ML & Spark, Data Preparation, One-Hot Encoding, Pipeline). DataCamp Course Materials (Giáo trình môn học).
5. deRoos, D., Zikopoulos, P., Brown, B., Coss, R., & Melnyk, R. (2014). *Hadoop For Dummies*. John Wiley & Sons (Giáo trình môn học).
6. Radtka, Z., & Miner, D. (2016). *Hadoop with Python*. O'Reilly Media (Giáo trình môn học).
7. Liu, B. (2012). *Sentiment Analysis and Opinion Mining*. Synthesis Lectures on Human Language Technologies, Morgan & Claypool Publishers.
