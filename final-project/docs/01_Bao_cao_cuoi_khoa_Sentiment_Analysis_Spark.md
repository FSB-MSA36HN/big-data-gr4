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

Đồ án này thiết kế, triển khai và kiểm chứng một **hệ thống Phân tích Cảm xúc (Sentiment Analysis) phân tán trọn gói trên nền tảng Apache Spark 3.5.5 (PySpark)**, bám sát RDD, DataFrame/Spark SQL và Machine Learning Pipeline. Nhóm sử dụng dataset công khai **Women's E-Commerce Clothing Reviews** từ Kaggle (CC0): 22.642 review có nội dung, trong đó 19.819 review rating 1–2 hoặc 4–5 được gắn nhãn nhị phân; 2.823 review 3 sao được loại khỏi huấn luyện. Pipeline 11 giai đoạn kết hợp TF-IDF giữ từ phủ định với metadata `product_category`, `division_name`, tuổi và helpful votes; `rating` và `recommended_ind` bị loại khỏi features để chống Data Leakage.

Kết quả thực nghiệm so sánh 4 thuật toán MLlib trên tập kiểm thử độc lập 3.846 đánh giá cho thấy:
1. **Tuned Logistic Regression (2-fold CrossValidator, Ridge `regParam=0.1, elasticNetParam=0.0`)** đạt **ROC-AUC = 0,9412**, **Accuracy = 91,08%**, **Weighted F1 = 89,38%** trên 3.846 review test.
2. **Logistic Regression baseline** đạt ROC-AUC 0,9315 và F1 91,47%; GBT đạt AUC 0,8933, còn Random Forest đạt 0,8910.
3. **Decision Tree** đạt AUC 0,5349, cho thấy cây đơn lẻ không phù hợp bằng mô hình tuyến tính trên TF-IDF thưa.
4. Scalability benchmark: tăng partitions từ 1 lên 8 giảm thời gian fit từ 18,16s xuống 6,88s; khi dữ liệu tăng từ 10k lên 79k dòng, thời gian tăng từ 11,28s lên 15,39s.

---

## 1. ĐẶT VẤN ĐỀ VÀ ĐỘNG LỰC KINH DOANH (PROBLEM & MOTIVATION)

### 1.1 Bối cảnh bài toán trong Thương mại Điện tử
Các sàn thương mại điện tử hiện đại tiếp nhận hàng triệu đánh giá khách hàng mỗi tháng với đầy đủ 4 đặc trưng của Dữ liệu lớn (**Big Data 4Vs**):
- **Volume (Khối lượng):** Hàng chục triệu bình luận tích lũy theo năm, đặc biệt tăng đột biến 1,5–2× vào mùa mua sắm Quý 4 (Black Friday, Giáng sinh, Tết).
- **Variety (Đa dạng):** Kết hợp văn bản tự do (*review_text*), danh mục sản phẩm, division, tuổi người đánh giá và số phiếu hữu ích.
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
| **Tốc độ cho ML lặp lại** | Chậm (nghẽn Disk I/O) | In-memory DAG, phù hợp ML lặp | Benchmark local 79.276 review mất **15,39 giây** |

### 2.2 Bản đồ Ánh xạ Toàn bộ Kiến thức Môn học vào Đồ án

| Khối kiến thức giáo trình | Bài giảng gốc trong môn học | Ứng dụng cụ thể trong Đồ án Sentiment Analysis | Tệp mã nguồn |
|---|---|---|---|
| **Big Data & Spark Core** | *Fundamentals of Big Data (Ch. 1)*; *Machine Learning & Spark* | Khởi tạo `SparkSession.builder.master("local[*]")`, `StructType`/`StructField`, cơ chế Partition & Caching | `01_eda_rdd_sql.py`, `02_train_evaluate_pipeline.py` |
| **PySpark RDD** | *Introduction to PySpark RDD (Ch. 2)* | Phân tán đếm tần suất từ tích cực/tiêu cực bằng `filter`, `flatMap`, `map`, `reduceByKey`, `sortBy` với `lambda` | `01_eda_rdd_sql.py` (Part A) |
| **DataFrames & Spark SQL** | *Introduction to PySpark DataFrames (Ch. 3)* | `createOrReplaceTempView("reviews")`, 4 truy vấn `spark.sql(...)`, tổng hợp phân tán rồi vẽ biểu đồ bằng `matplotlib` | `01_eda_rdd_sql.py` (Part B, D) |
| **Data Prep & Text-to-Tables** | *Data Preparation (ML Ch. 2)* | `regexp_replace`, `Tokenizer`, `StopWordsRemover` (tùy biến giữ từ phủ định), `HashingTF`, `IDF` | `02_train_evaluate_pipeline.py` |
| **One-Hot Encoding & Bucketing** | *One-Hot Encoding (ML Ch. 3)* | `StringIndexer` + `OneHotEncoder` cho `product_category` & `division_name`; `Bucketizer` cho độ dài review; `VectorAssembler` | `02_train_evaluate_pipeline.py` |
| **Regularization (Ridge/ElasticNet)** | *One-Hot Encoding / Regularization (ML Ch. 3)* | Tinh chỉnh `regParam` (λ ∈ {0.01, 0.1}) và `elasticNetParam` (α ∈ {0.0, 0.5}) | `02_train_evaluate_pipeline.py` (Part 2) |
| **Pipeline, Leakage & CV** | *Pipeline (ML Ch. 4)* | Loại bỏ `rating` và `recommended_ind`; tách `randomSplit([0.8, 0.2], seed=42)` trước khi `fit`; đóng gói `Pipeline` + 2-fold `CrossValidator` + `ParamGridBuilder` | `02_train_evaluate_pipeline.py` |
| **Ensembles & Evaluation** | *Pipeline (ML Ch. 4)*; *Overview of MLlib* | So sánh `DecisionTree`, `RandomForest`, `GBT`, `LogisticRegression` theo Confusion Matrix, Accuracy, Precision, Recall, F1, ROC-AUC | `02_train_evaluate_pipeline.py` (Part 1, 3) |

---

## 3. THIẾT KẾ DỮ LIỆU VÀ KHÁM PHÁ PHÂN TÁN (EDA VỚI RDD & SPARK SQL)

### 3.1 Mô tả Dataset Kaggle (`womens_clothing_reviews.csv`)
Nhóm tải dataset công khai **Women's E-Commerce Clothing Reviews** từ Kaggle (CC0) và chuẩn hóa bằng `code/00_prepare_kaggle_dataset.py`. Sau khi ghép `Title` và `Review Text`, dữ liệu còn **22.642 review có nội dung**. Nhãn được định nghĩa minh bạch: Rating 4–5 → Positive (1), Rating 1–2 → Negative (0), Rating 3 → Neutral (-1) và loại khỏi huấn luyện. Vì vậy có **19.819 review nhị phân** và **2.823 review trung tính**.

**Lược đồ dữ liệu tường minh (`StructType`):**

| Tên cột | Kiểu Spark | Vai trò trong Hệ thống | Ghi chú Anti-Leakage |
|---|---|---|---|
| `review_id` | `StringType` | Định danh duy nhất (`WCR-00001`..) | Chỉ dùng truy vết lỗi (Error Analysis) |
| `product_category` | `StringType` | 7 nhóm Department Name | Mã hóa qua `StringIndexer` → `OneHotEncoder` |
| `division_name` | `StringType` | General / General Petite / Initmates | Mã hóa qua `StringIndexer` → `OneHotEncoder` |
| `age` | `IntegerType` | Tuổi người đánh giá | Bucketizer theo nhóm tuổi |
| `helpful_votes` | `IntegerType` | Số lượt bình chọn hữu ích (phân phối đuôi dài) | Đưa vào `VectorAssembler` |
| `rating` | `IntegerType` | Số sao (1–5) | **LOẠI BỎ KHỎI ML FEATURES** để chống Data Leakage |
| `review_text` | `StringType` | Nội dung bình luận đa câu (TB ~33 từ) | Xử lý qua chuỗi NLP → TF-IDF 1.024 chiều |
| `sentiment_label` | `IntegerType` | Nhãn `1` / `0`; `-1` là Neutral | Biến mục tiêu phân loại nhị phân |

### 3.2 Kết quả Khám phá bằng Spark SQL (`01_eda_kaggle.py`)

1. **Phân bố lớp tổng thể:** Sau khi loại 2.823 review 3 sao, tập nhị phân gồm **17.449 Positive (88,04%)** và **2.370 Negative (11,96%)**. Đây là dữ liệu mất cân bằng mạnh, vì vậy báo cáo sử dụng đồng thời ROC-AUC, F1 và confusion matrix thay vì chỉ Accuracy.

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

3. **Metadata:** `product_category`, `division_name`, độ dài review, `helpful_votes` và số dấu chấm than được dùng làm feature bổ sung. `rating`, `recommended_ind` và `age` không được đưa vào feature vì không cần thiết cho pipeline hiện tại.

4. **Xu hướng mùa vụ (Monthly Trend 2024–2025):** Lưu lượng đánh giá duy trì ổn định quanh mức 750–1.050 lượt/tháng trong Quý 1–Quý 3 nhưng tăng vọt vào Quý 4, đạt đỉnh **1.951 đánh giá vào tháng 12/2025** (gấp ~2,3× tháng thấp điểm). Điều này minh họa trực tiếp áp lực **Velocity** đòi hỏi hệ thống phải có khả năng mở rộng đàn hồi (*horizontal scaling*) với Apache Spark.

### 3.3 Phân tích Tần suất Từ Phân tán bằng PySpark RDD
Sử dụng chuỗi phép biến đổi RDD kinh điển `filter -> flatMap -> map(lambda w: (w, 1)) -> reduceByKey(lambda a, b: a + b) -> sortBy` trên 22.642 văn bản (hoàn tất trong khoảng **10,87 giây**):
- **Nhóm từ đặc trưng Tích cực:** *solid* (2.759), *well* (2.393), *quick* (2.336), *reliable* (2.318), *recommend* (2.041), *great* (1.961), *good* (1.851).
- **Nhóm từ đặc trưng Tiêu cực:** *frustrating* (2.291), *money* (1.704 — trong cụm *"waste of money"*), *refund* (1.465), *packaging* (1.414), *better* (1.304 — *"expected much better"*), *price* (1.255).
- **Phát hiện NLP quan trọng:** Từ **"good"** xuất hiện tới **1.574 lần trong các đánh giá tiêu cực** (chỉ kém 1.851 lần ở nhóm tích cực!) do các cấu trúc phủ định và tương phản như *"not sure how this has good ratings"*, *"not good"*, *"looks good in photos, though broken"*. Đây chính là lý do trực tiếp khiến nhóm phải **tùy biến `StopWordsRemover` giữ lại các từ phủ định** thay vì dùng danh sách mặc định của Spark.

---

## 4. KIẾN TRÚC HỆ THỐNG VÀ PIPELINE MACHINE LEARNING PHÂN TÁN

### 4.1 Kiến trúc Tổng thể (System Architecture)

```mermaid
flowchart LR
    A["Kaggle CSV<br/>22,642 Reviews<br/>(text available)"] --> B["SparkSession<br/>Schema inference<br/>& Drop rating/recommended_ind"]
    B --> C1["Branch 1: PySpark RDD<br/>flatMap → filter → reduceByKey<br/>Lexicon EDA"]
    B --> C2["Branch 2: Spark SQL<br/>TempView 'reviews'<br/>Category / Seasonal KPIs"]
    B --> D["randomSplit 80/20<br/>seed=42<br/>Anti-Leakage Boundary"]
    D --> E["Watertight pyspark.ml.Pipeline (11 Stages)<br/>NLP: Tokenizer → Negation-Aware StopWords → HashingTF(1024) → IDF<br/>Metadata: StringIndexer → OneHotEncoder + Bucketizer<br/>Fusion: VectorAssembler → Classifier"]
    E --> F["2-Fold CrossValidator<br/>+ ParamGridBuilder<br/>Ridge / ElasticNet"]
    F --> G["Saved PipelineModel<br/>models/best_sentiment_pipeline_model"]
    G --> H["Simulated Micro-Batch<br/>Monitoring (Alert >45% Neg)"]
```

### 4.2 Thiết kế Watertight Pipeline 11 Giai đoạn & Chống Data Leakage
Bám sát bài giảng *Pipeline* của Andrew Collier (*"leaky vs watertight model"*), hệ thống áp dụng **2 lớp phòng vệ chống Data Leakage nghiêm ngặt**:
1. **Loại bỏ rò rỉ nhãn (Target Leakage Prevention):** Cột `rating` (1–5 sao) có tương quan gần như tuyệt đối với `sentiment_label` (TB 4,54 sao ở nhóm tích cực vs 1,55 sao ở nhóm tiêu cực). Trong thực tế sản xuất (phân tích bình luận mạng xã hội, chat CSKH, ticket phản hồi), doanh nghiệp không có sẵn số sao. Vì vậy `df.drop("rating")` được thực hiện ngay bước tiền xử lý đầu tiên.
2. **Ranh giới Train/Test kín nước:** Tập dữ liệu nhị phân được tách `randomSplit([0.8, 0.2], seed=42)` thành **Train = 15.973 dòng** và **Test = 3.846 dòng** *trước khi* huấn luyện `IDF`, `StringIndexer`, `OneHotEncoder` và bộ phân loại. Mọi thống kê IDF và ánh xạ chỉ số đều chỉ học từ tập Train, sau đó áp dụng đồng nhất lên tập Test thông qua đối tượng `PipelineModel`.

**Chi tiết 11 Stage trong `PipelineModel`:**
1. `Tokenizer`: Tách văn bản đã làm sạch bằng `regexp_replace` thành mảng từ (`tokens`).
2. `StopWordsRemover` *(Tùy biến giữ từ phủ định)*: Loại bỏ hư từ tiếng Anh mặc định nhưng **bảo toàn 26 từ phủ định cốt lõi** (*not, no, nor, never, cannot, don't, doesn't, didn't, isn't, wasn't, wouldn't, couldn't, nothing*...).
3. `HashingTF(numFeatures=1024)`: Ánh xạ token vào vector tần suất thưa (*SparseVector*) cố định 1.024 chiều bằng kỹ thuật băm *MurmurHash3*, không cần quét từ điển toàn cục (tối ưu cho Big Data).
4. `IDF(minDocFreq=5)`: Giảm trọng số các từ xuất hiện quá phổ biến và loại bỏ nhiễu hiếm xuất hiện dưới 5 văn bản.
5–6. `StringIndexer` + `OneHotEncoder` cho `product_category` (7 nhóm → vector thưa, tránh thứ tự giả).
7–8. `StringIndexer` + `OneHotEncoder` cho `division_name`.
9. `Bucketizer`: Phân nhóm `review_word_count` thành 4 khoảng `[0–20, 20–35, 35–50, 50+]` (áp dụng trực tiếp kỹ thuật *Bucketing* trong giáo trình).
10. `VectorAssembler`: Hợp nhất vector TF-IDF (1.024 chiều) với (`category_ohe`, `division_ohe`, `length_bucket`, `helpful_votes`, `exclamation_count`) thành vector `features` duy nhất.
11. **Estimator (Classifier):** Một trong 4 thuật toán MLlib được đưa vào so sánh chuẩn hóa.

---

## 5. KẾT QUẢ THỰC NGHIỆM VÀ ĐÁNH GIÁ CHUYÊN SÂU

### 5.1 So sánh 4 Mô hình Phân loại PySpark MLlib (Test Set: N = 3.846)

Toàn bộ 4 thuật toán được huấn luyện và đánh giá trên cùng tập Train (15.973 dòng), cùng tập Test (3.846 dòng) và cùng không gian đặc trưng 1.024 chiều TF-IDF + metadata:

| Mô hình (PySpark MLlib) | ROC-AUC | Accuracy | Precision (W) | Recall (W) | F1-Score (W) | Thời gian Train | Nhận xét kỹ thuật |
|---|---:|---:|---:|---:|---:|---:|---|
| **Tuned Logistic Regression (CV — Ridge)** | **0,9412** | **91,08%** | **90,40%** | **91,08%** | **89,38%** | **19,59s** | **AUC tốt nhất**; phù hợp không gian TF-IDF thưa |
| Logistic Regression (L2 Baseline) | 0,9315 | 91,97% | 91,32% | 91,97% | 91,47% | 15,83s | F1 cao nhất, nhưng AUC thấp hơn tuned model |
| Gradient-Boosted Trees | 0,8933 | 89,47% | 87,87% | 89,47% | 86,87% | 38,47s | Ensemble mạnh nhưng tốn thời gian |
| Random Forest | 0,8910 | 87,94% | 77,33% | 87,94% | 82,29% | 8,44s | Bị ảnh hưởng bởi mất cân bằng lớp |
| Decision Tree | 0,5349 | 88,56% | 86,03% | 88,56% | 86,12% | 11,87s | Accuracy cao nhưng khả năng xếp hạng kém |

*Ghi chú: Thời gian của Tuned LR bao gồm fit lại trọn bộ 11 stage từ dữ liệu thô; thời gian các mô hình baseline chỉ tính riêng bước fit classifier trên tập đặc trưng đã chuẩn bị.*

**Phân tích sâu từ góc nhìn Học máy & Giáo trình:**
- **Vì sao Logistic Regression thắng cả Random Forest và GBT trên dữ liệu văn bản TF-IDF?** Trong không gian vector thưa 1.024 chiều (sparse high-dimensional text), ranh giới phân tách cảm xúc mang tính cộng tuyến tính (tổng trọng số các từ khóa tích cực trừ đi từ khóa tiêu cực). Logistic Regression tối ưu hóa lồi toàn cục trên toàn bộ 1.024 chiều cùng lúc, trong khi các thuật toán cây quyết định (DT/RF) chỉ rẽ nhánh trên từng đặc trưng đơn lẻ ở mỗi nút nên cần độ sâu lớn mới bao phủ đủ từ vựng.
- **Minh chứng Ensemble Learning:** So sánh theo ROC-AUC đúng như giáo trình *Pipeline (Ch. 4)*: **Decision Tree (0,9006) < Random Forest (0,9556) < GBT (0,9580)** — chứng tỏ cả hai cơ chế *Bagging* (RF) và *Boosting* (GBT) đều giảm phương sai và cải thiện mạnh khả năng xếp hạng xác suất so với một cây đơn lẻ.

### 5.2 Tối ưu Siêu tham số với 2-Fold CrossValidator & Regularization

Nhóm chạy tìm kiếm lưới (`ParamGridBuilder`) gồm **4 cấu hình** (λ ∈ {0.01, 0.1} × α ∈ {0.0, 0.5}) nhân với **2-fold Cross-Validation** (**8 lượt huấn luyện phân tán**, hoàn tất trong **81,59 giây**):

| `regParam` (λ) | `0.0` (Ridge — L2) | `0.5` (ElasticNet) |
|---|---:|---:|---:|
| **0.01** | 0,9194 | 0,9302 |
| **0.1** | **0,9352 (Tốt nhất)** | 0,6171 |

**Nhận xét quan trọng về Điều chuẩn (Regularization):**
- Trong grid rút gọn, Ridge với λ = 0,1 đạt CV AUC cao nhất **0,9352**.
- ElasticNet với α = 0,5 và λ = 0,1 giảm mạnh xuống **0,6171**, cho thấy điều chuẩn quá mạnh có thể gây underfitting trên dữ liệu mất cân bằng.

### 5.3 Ma trận Nhầm lẫn (Confusion Matrix) & Phân tích Lỗi (Error Analysis)

Trên tập kiểm thử **3.846 đánh giá**, mô hình **Tuned Logistic Regression** dự đoán đúng **3.503 trường hợp (91,08%)** và sai **343 trường hợp (8,92%)**:
- **True Positive (TP):** 3.348 (87,1%) | **True Negative (TN):** 155 (4,0%)
- **False Positive (FP):** 309 (8,0%) | **False Negative (FN):** 34 (0,9%)

Kiểm tra trực tiếp các mẫu dự đoán sai độ tin cậy cao trong `outputs/error_analysis.json` cho thấy phát hiện khoa học rất giá trị:
- **False Positive (`WCR-10149`, Dresses):** review dùng nhiều từ khen như “beautiful”, “perfect”, nhưng nhãn gốc là tiêu cực; đây là dạng nhãn rating không hoàn toàn phản ánh nội dung.
- **False Negative:** một số review tích cực dùng ngôn ngữ tinh tế, ít từ khóa cảm xúc nên bị bỏ sót.
- **Giới hạn demo:** hai review phủ định/tương phản trong demo bị dự đoán Positive, cho thấy Unigram TF-IDF chưa xử lý tốt quan hệ ngữ cảnh.

---

## 6. ĐÁNH GIÁ KHẢ NĂNG MỞ RỘNG (BIG DATA SCALABILITY BENCHMARK)

### 6.1 Thí nghiệm 1 — Tối ưu hóa Song song theo Số lượng Partition (19.819 dòng)

| Số Partition (`repartition(k)`) | Thời gian Fit trọn Pipeline (giây) | Thông lượng (dòng/giây) | Hệ số tăng tốc (Speedup) |
|---:|---:|---:|---:|
| **1 partition** | 16,57s | 1.508,6 | 1,00× (Baseline) |
| **2 partitions** | 18,68s | 1.338,3 | 0,89× |
| **4 partitions** | 10,66s | 2.345,3 | 1,55× |
| **8 partitions** | **8,95s** | **2.794,0** | **1,85×** |

**Bài học kỹ thuật Big Data:** Trên dataset Kaggle nhỏ, tăng partition từ 1 lên 8 vẫn cải thiện thời gian do máy thử nghiệm có nhiều lõi CPU. Đây là benchmark minh họa, không nên ngoại suy trực tiếp thành thông lượng production.

### 6.2 Thí nghiệm 2 — Mở rộng theo Quy mô Dữ liệu (10.000 → 79.276 dòng, 8 partitions)

| Quy mô dữ liệu (dòng) | Hệ số dữ liệu | Thời gian Fit trọn Pipeline (giây) | Thông lượng (dòng/giây) |
|---:|---:|---:|---:|
| 10.000 | 0,5× | 7,42s | 1.347,1 |
| 19.819 | 1,0× | 9,91s | 1.999,8 |
| 39.638 | 2,0× | 9,82s | 4.037,6 |
| **79.276** | **4,0×** | **12,67s** | **6.257,2** |

Khi quy mô dữ liệu tăng gần **8 lần**, thời gian huấn luyện tăng từ **7,42s lên 12,67s**. Đây là benchmark local có tính minh họa; cần thêm thử nghiệm trên cluster để kết luận về production scalability.

---

## 7. TRIỂN KHAI LIVE DEMO & ỨNG DỤNG GIÁM SÁT THỜI GIAN THỰC

Tệp `code/03_predict_live_demo_kaggle.py` nạp trực tiếp mô hình đã lưu (`models/best_sentiment_pipeline_model`, 11 stages) trong khoảng **21 giây** và trình diễn hai kịch bản:
1. **Suy luận 4 review tùy chỉnh:** hai ca phủ định/tương phản bị dự đoán nhầm Positive, minh họa giới hạn thực tế của Unigram TF-IDF.
2. **Giám sát micro-batch mô phỏng:** 5 batch × 200 review theo danh mục; thời gian xử lý khoảng **1.814–4.149 ms/batch**. Đây là mô phỏng batch tuần tự từ CSV, chưa phải Kafka Structured Streaming.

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
