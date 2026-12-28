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

Đồ án xây dựng một quy trình phân tích cảm xúc review thương mại điện tử bằng **Apache Spark 3.5.5 (PySpark)**: EDA bằng RDD và Spark SQL, huấn luyện bằng `pyspark.ml`, và suy luận từ mô hình đã lưu. Dữ liệu là bộ **Women's E-Commerce Clothing Reviews** (Kaggle, CC0) với 22.642 review có nội dung. Trong đó 19.819 review 1–2 sao hoặc 4–5 sao được gắn nhãn nhị phân; 2.823 review 3 sao không dùng để huấn luyện.

Chỉ 12,0% review là tiêu cực, trong khi đây là nhóm doanh nghiệp cần phát hiện. Vì vậy nhóm chọn mô hình theo **F1 của lớp Negative**, không theo Accuracy. Kết quả trên 3.967 review test:

1. **Logistic Regression (λ = 0,05, α = 0,1)** bắt được **89,0%** review tiêu cực với precision 62,4%, F1 Negative **0,7339**, ROC-AUC **0,9672**.
2. Accuracy là 92,6%. Để so sánh, luôn đoán Positive đã đạt 88,6%.
3. Random Forest, GBT và Decision Tree có F1 Negative thấp hơn (0,5246, 0,4731 và 0,3935).
4. Tăng số partition giảm thời gian fit từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64× trên một máy 8 luồng.
5. Phần EDA đã chạy trên HDFS + YARN (một node) và cho cùng số liệu với bản chạy cục bộ.

---

## 1. ĐẶT VẤN ĐỀ VÀ ĐỘNG LỰC KINH DOANH (PROBLEM & MOTIVATION)

### 1.1 Bối cảnh bài toán trong Thương mại Điện tử
Các sàn thương mại điện tử hiện đại tiếp nhận hàng triệu đánh giá khách hàng mỗi tháng với đầy đủ 4 đặc trưng của Dữ liệu lớn (**Big Data 4Vs**):
- **Volume (Khối lượng):** Các sàn lớn tích lũy hàng triệu bình luận theo năm. Dataset của đồ án nhỏ hơn nhiều, nên khả năng mở rộng được đo riêng ở mục 6.
- **Variety (Đa dạng):** Kết hợp văn bản tự do (*review_text*), danh mục sản phẩm, division, tuổi người đánh giá và số phiếu hữu ích.
- **Velocity (Tốc độ):** Đánh giá chảy về liên tục; nếu một lô hàng điện tử bị lỗi pin hoặc lô hàng thời trang bị sai kích cỡ, doanh nghiệp cần phát hiện đột biến phản hồi tiêu cực trong vài phút thay vì chờ báo cáo cuối tháng.
- **Veracity (Độ xác thực & Nhiễu):** Văn bản thực tế chứa nhiều sắc thái khó như câu phủ định (*"not bad at all"*, *"would not recommend"*), câu tương phản (*"giao hàng nhanh nhưng dùng 3 ngày đã hỏng"*), mỉa mai (*sarcasm*) và số sao không khớp lời viết (xem mục 5.4).

### 1.2 Hạn chế của Hệ thống Truyền thống & Mục tiêu Đồ án
Các giải pháp đơn máy (`pandas` + `scikit-learn`) yêu cầu nạp toàn bộ ma trận đặc trưng vào RAM của một máy chủ duy nhất, dẫn tới lỗi tràn bộ nhớ (*Out-of-Memory*) khi tập từ vựng và số bản ghi tăng lên hàng triệu. Trong khi đó, kiến trúc **Hadoop MapReduce** thế hệ đầu tuy phân tán tốt nhưng phải ghi output của pha *Map* xuống đĩa cục bộ và output của pha *Reduce* lên HDFS, nên mỗi vòng lặp (một job) lại phải đọc ghi đĩa, gây nghẽn cổ chai I/O nghiêm trọng đối với các thuật toán Machine Learning cần lặp đi lặp lại nhiều vòng (*iterative optimization* như L-BFGS trong Logistic Regression hay các vòng boosting trong GBT).

Do đó, đồ án đặt ra **4 mục tiêu cụ thể**:
1. Xây dựng quy trình xử lý và phân tích dữ liệu đánh giá phân tán hoàn toàn bằng **Apache Spark (PySpark)**, kết hợp nhuần nhuyễn RDD, DataFrame và Spark SQL.
2. Thiết kế một **Watertight ML Pipeline** kết hợp NLP (TF-IDF giữ từ phủ định) và đặc trưng có cấu trúc (One-Hot Encoding + Bucketizer), đảm bảo không xảy ra Data Leakage.
3. Thực nghiệm đối chứng công bằng **4 mô hình phân loại MLlib**, tối ưu hóa điều chuẩn (*Regularization*) bằng **Cross-Validation + Grid Search**, và phân tích lỗi chuyên sâu.
4. Đo khả năng mở rộng theo partition và khối lượng dữ liệu, chạy thử trên HDFS + YARN, và xây dựng demo suy luận từ mô hình đã lưu.

---

## 2. CƠ SỞ LÝ THUYẾT VÀ LIÊN KẾT CHẶT CHẼ VỚI GIÁO TRÌNH MÔN BIG DATA

### 2.1 Tiến hóa từ Hadoop MapReduce sang Apache Spark
Trong giáo trình môn Big Data (*BigData1.key*, *MapReduce*, *Hadoop For Dummies* và *Big Data Fundamentals with PySpark Ch. 1*), sự chuyển dịch từ Hadoop MapReduce sang Apache Spark được lý giải qua 4 khác biệt kiến trúc cốt lõi:

| Tiêu chí so sánh | Hadoop MapReduce (HDFS + YARN) | Apache Spark (In-Memory DAG Engine) | Ý nghĩa đối với Sentiment Analysis |
|---|---|---|---|
| **Cơ chế lưu trữ trung gian** | Output của Map ghi ra đĩa cục bộ, output của Reduce ghi lên HDFS; job sau phải đọc lại từ HDFS | Lưu trữ trên bộ nhớ RAM (RDD/DataFrame `.cache()`) | Tối ưu cho các thuật toán lặp (L-BFGS, GBT, Cross-Validation) |
| **Mô hình thực thi** | Cứng nhắc 2 pha Map → Shuffle/Sort → Reduce | Đồ thị không chu trình có hướng (**DAG**) + **Lazy Evaluation** | Spark chỉ tính khi gặp action như `count()`, và Catalyst tối ưu cả kế hoạch truy vấn |
| **Hệ sinh thái xử lý** | Chủ yếu Batch Processing (Java/Streaming) | Thống nhất Batch, SQL, MLlib, GraphX, Streaming | Cùng một `PipelineModel` dùng cho huấn luyện và suy luận theo batch |
| **Tốc độ cho ML lặp lại** | Chậm (nghẽn Disk I/O) | In-memory DAG, phù hợp ML lặp | Fit trọn pipeline trên 158.552 dòng mất 24,4s (một máy) |

### 2.2 Bản đồ Ánh xạ Toàn bộ Kiến thức Môn học vào Đồ án

| Khối kiến thức giáo trình | Bài giảng gốc trong môn học | Ứng dụng cụ thể trong Đồ án Sentiment Analysis | Tệp mã nguồn |
|---|---|---|---|
| **Big Data & Spark Core** | *Fundamentals of Big Data (Ch. 1)*; *Machine Learning & Spark* | Khởi tạo `SparkSession.builder.master("local[*]")`, `StructType`/`StructField`, cơ chế Partition & Caching | `sentiment_common.py` |
| **PySpark RDD** | *Introduction to PySpark RDD (Ch. 2)* | Phân tán đếm tần suất từ tích cực/tiêu cực bằng `filter`, `flatMap`, `map`, `reduceByKey`, `sortBy` với `lambda` | `01_eda_kaggle.py` |
| **DataFrames & Spark SQL** | *Introduction to PySpark DataFrames (Ch. 3)* | `createOrReplaceTempView("reviews")`, 5 truy vấn `spark.sql(...)`, tổng hợp phân tán rồi vẽ biểu đồ bằng `matplotlib` | `01_eda_kaggle.py` |
| **Data Prep & Text-to-Tables** | *Data Preparation (ML Ch. 2)* | `regexp_replace`, `Tokenizer`, `StopWordsRemover` (tùy biến giữ từ phủ định), `NGram`, `HashingTF`, `IDF` | `02_train_evaluate_pipeline.py` |
| **One-Hot Encoding & Bucketing** | *One-Hot Encoding (ML Ch. 3)* | `StringIndexer` + `OneHotEncoder` cho `product_category` & `division_name`; `Bucketizer` cho độ dài review; `VectorAssembler` | `02_train_evaluate_pipeline.py` |
| **Regularization (Ridge/ElasticNet)** | *One-Hot Encoding / Regularization (ML Ch. 3)* | Tinh chỉnh `regParam` (λ ∈ {0.01, 0.05, 0.1, 0.3}) và `elasticNetParam` (α ∈ {0.0, 0.1}) | `02_train_evaluate_pipeline.py` |
| **Pipeline, Leakage & CV** | *Pipeline (ML Ch. 4)* | Loại bỏ `rating` và `recommended_ind`; tách train/test 80/20 trước khi `fit`; `CrossValidator` 3-fold bao toàn bộ `Pipeline` | `02_train_evaluate_pipeline.py` |
| **Ensembles & Evaluation** | *Pipeline (ML Ch. 4)*; *Overview of MLlib* | So sánh `DecisionTree`, `RandomForest`, `GBT`, `LogisticRegression` theo Precision, Recall, F1 của lớp Negative, ROC-AUC và Confusion Matrix | `02_train_evaluate_pipeline.py` |
| **HDFS & YARN** | *Hadoop with Python (Ch. 1)* | Đưa CSV lên HDFS, chạy EDA với `master=yarn` | `01_eda_kaggle.py` |

---

## 3. THIẾT KẾ DỮ LIỆU VÀ KHÁM PHÁ PHÂN TÁN (EDA VỚI RDD & SPARK SQL)

### 3.1 Mô tả Dataset Kaggle (`womens_clothing_reviews.csv`)
Nhóm tải dataset công khai **Women's E-Commerce Clothing Reviews** từ Kaggle (CC0) và chuẩn hóa bằng `code/00_prepare_kaggle_dataset.py`. Sau khi ghép `Title` và `Review Text`, dữ liệu còn **22.642 review có nội dung**. Nhãn được định nghĩa minh bạch: Rating 4–5 → Positive (1), Rating 1–2 → Negative (0), Rating 3 → Neutral (-1) và loại khỏi huấn luyện. Vì vậy có **19.819 review nhị phân** và **2.823 review trung tính**.

**Lược đồ dữ liệu tường minh** (`StructType` trong `sentiment_common.py`, các cột chính):

| Tên cột | Kiểu Spark | Vai trò |
|---|---|---|
| `review_id` | `StringType` | Định danh; hash của cột này quyết định dòng thuộc train hay test |
| `review_text` | `StringType` | Title ghép Review Text, đầu vào của TF-IDF |
| `product_category` | `StringType` | Department Name, mã hóa One-Hot |
| `division_name` | `StringType` | Division, mã hóa One-Hot |
| `helpful_votes` | `IntegerType` | Số lượt đánh giá hữu ích, feature số |
| `age` | `IntegerType` | Chỉ dùng trong EDA |
| `rating`, `recommended_ind` | `IntegerType` | **Loại khỏi feature** vì gần như tiết lộ nhãn |
| `sentiment_label` | `IntegerType` | Nhãn 1 / 0; -1 là review 3 sao |

### 3.2 Kết quả khám phá bằng Spark SQL (`01_eda_kaggle.py`)

**Phân bố lớp:** 17.449 Positive (88,04%) và 2.370 Negative (11,96%). Mức lệch này quyết định cách đánh giá mô hình ở mục 5.

**Theo danh mục:**

| Danh mục | Tổng review | Tích cực | Tiêu cực | % Tích cực | Sao TB | Số từ TB |
|---|---:|---:|---:|---:|---:|---:|
| Tops | 8.748 | 7.652 | 1.096 | 87,47% | 4,33 | 59,6 |
| Dresses | 5.316 | 4.635 | 681 | 87,19% | 4,32 | 66,9 |
| Bottoms | 3.255 | 2.938 | 317 | 90,26% | 4,44 | 63,5 |
| Intimate | 1.476 | 1.329 | 147 | 90,04% | 4,42 | 57,3 |
| Jackets | 912 | 804 | 108 | 88,16% | 4,38 | 67,7 |
| Trend | 99 | 78 | 21 | 78,79% | 4,00 | 70,2 |
| Unknown | 13 | 13 | 0 | 100,00% | 5,00 | 36,4 |

*Trend* có tỷ lệ tích cực thấp nhất nhưng chỉ có 99 review, nên con số này kém chắc chắn. Trong các danh mục lớn, *Dresses* và *Tops* có tỷ lệ tiêu cực cao nhất. *Unknown* chỉ có 13 review nên không dùng để kết luận.

**Lượt hữu ích:** review tiêu cực nhận trung bình 3,43 lượt, so với 2,43 ở review tích cực.

### 3.3 Đếm từ phân tán bằng PySpark RDD

Chuỗi `filter → flatMap → map → reduceByKey → sortBy` chạy trên 19.819 review nhị phân trong 3,4 giây.

- **Review tích cực:** *dress* (9.510), *love* (9.427), *size* (7.252), *great* (7.041), *not* (6.995), *top* (6.494).
- **Review tiêu cực:** *not* (1.754), *dress* (1.188), *like* (1.141), *too* (913), *top* (878), *fit* (797).

Hai danh sách trùng nhau nhiều từ (*dress*, *fit*, *size*), nên đếm từ đơn lẻ chưa đủ để phân biệt cảm xúc. Khác biệt rõ hơn nằm ở từ phủ định: **75,6%** review tiêu cực có ít nhất một từ phủ định, so với **51,0%** ở review tích cực. Đây là lý do nhóm giữ từ phủ định lại và thêm bigram.

---

## 4. KIẾN TRÚC HỆ THỐNG VÀ PIPELINE MACHINE LEARNING PHÂN TÁN

### 4.1 Kiến trúc Tổng thể (System Architecture)

```mermaid
flowchart LR
    A["Kaggle CSV<br/>22,642 Reviews<br/>(text available)"] --> B["SparkSession<br/>Explicit StructType<br/>& Drop rating/recommended_ind"]
    B --> C1["Branch 1: PySpark RDD<br/>flatMap → filter → reduceByKey<br/>Lexicon EDA"]
    B --> C2["Branch 2: Spark SQL<br/>TempView 'reviews'<br/>Category / Age / Negation"]
    B --> D["Split 80/20<br/>hash(review_id)<br/>Anti-Leakage Boundary"]
    D --> E["Watertight pyspark.ml.Pipeline (13 Stages)<br/>NLP: Tokenizer → Negation-Aware StopWords → NGram(2) → HashingTF(16384) → IDF<br/>Metadata: StringIndexer → OneHotEncoder + Bucketizer<br/>Fusion: VectorAssembler → Classifier"]
    E --> F["3-Fold CrossValidator<br/>+ ParamGridBuilder<br/>Ridge / ElasticNet"]
    F --> G["Saved PipelineModel<br/>models/best_sentiment_pipeline_model"]
    G --> H["Simulated batches<br/>on unseen reviews (Alert >25% Neg)"]
```

### 4.2 Pipeline 13 giai đoạn và chống Data Leakage

1. **Rò rỉ nhãn:** `rating` và `recommended_ind` bị loại ngay ở bước tiền xử lý, vì nhãn được tạo từ số sao.
2. **Ranh giới train/test:** dữ liệu được chia trước khi fit, thành **15.852 dòng train** và **3.967 dòng test**. Cách chia dựa trên hash của `review_id`, vì `randomSplit` cho kết quả khác nhau khi số partition thay đổi.
3. **Rò rỉ giữa các fold:** `CrossValidator` nhận cả `Pipeline`, nên IDF và các indexer được fit lại trong từng fold.
4. **Trọng số lớp:** n / (2 × n_lớp), chỉ tính từ tập train (Negative 4,14, Positive 0,57).

**Các stage trong `PipelineModel`:**

1. `Tokenizer`: tách `clean_text` thành token.
2. `StopWordsRemover`: bỏ hư từ, nhưng giữ lại 20 từ phủ định có trong danh sách mặc định của Spark (*not, no, nor, don't, didn't, wouldn't, can't*...).
3. `NGram(n=2)`: tạo cụm hai từ, ví dụ *not worth*.
4. `SQLTransformer`: ghép unigram và bigram thành một mảng.
5. `HashingTF(16.384)`: băm token sang vector thưa, không cần từ điển toàn cục.
6. `IDF(minDocFreq=5)`: giảm trọng số từ phổ biến.
7. `StringIndexer` và 8. `OneHotEncoder` cho `product_category`.
9. `StringIndexer` và 10. `OneHotEncoder` cho `division_name`.
11. `Bucketizer`: chia độ dài review thành 4 khoảng (0–20, 20–35, 35–50, từ 50 từ).
12. `VectorAssembler`: ghép TF-IDF với metadata, `helpful_votes` và `exclamation_count`.
13. `LogisticRegression` có `weightCol="class_weight"`.

---

## 5. KẾT QUẢ THỰC NGHIỆM VÀ ĐÁNH GIÁ

Mọi lựa chọn (đặc trưng, trọng số lớp, điều chuẩn) đều dựa trên 3-fold cross-validation trong tập train. Tập test chỉ dùng để báo cáo kết quả cuối.

### 5.1 Đặc trưng và trọng số lớp (λ = 0,1, Ridge)

| Đặc trưng | Trọng số lớp | F1 Negative (CV) |
|---|---|---:|
| Unigram, 1.024 chiều | Không | 0,4741 |
| Unigram, 1.024 chiều | Có | 0,6556 |
| Unigram + Bigram, 16.384 chiều | Không | 0,5322 |
| Unigram + Bigram, 16.384 chiều | Có | 0,6623 |

Trọng số lớp đóng góp nhiều nhất. Không có nó, mô hình nghiêng về Positive và bỏ sót phần lớn review tiêu cực. Khi đã có trọng số, bigram và không gian băm lớn chỉ cải thiện thêm một chút ở mức λ này; lợi ích rõ hơn khi chỉnh điều chuẩn ở bước sau.

### 5.2 Tối ưu điều chuẩn

Lưới gồm 8 cấu hình × 3 fold = 24 lượt fit trọn pipeline, mất 153 giây. Giá trị là F1 Negative trung bình:

| λ (`regParam`) | α = 0,0 (Ridge) | α = 0,1 (ElasticNet) |
|---:|---:|---:|
| 0,01 | 0,6352 | 0,7339 |
| 0,05 | 0,6526 | **0,7429** |
| 0,10 | 0,6623 | 0,7057 |
| 0,30 | 0,6858 | 0,6043 |

Cấu hình tốt nhất là **λ = 0,05, α = 0,1**. Thêm một ít L1 (α = 0,1) giúp ích khi λ nhỏ, vì L1 đưa trọng số của nhiều từ nhiễu về 0. Khi λ = 0,3, cùng mức α đó làm mô hình bị phạt quá mạnh và F1 giảm.

### 5.3 So sánh 4 thuật toán trên tập test (N = 3.967)

| Mô hình | ROC-AUC | Accuracy | Precision Neg | Recall Neg | F1 Neg | Thời gian fit |
|---|---:|---:|---:|---:|---:|---:|
| Tuned Logistic Regression | 0,9672 | 92,6% | 62,4% | 89,0% | 0,7339 | 6,1s |
| Logistic Regression (no regularisation) | 0,9207 | 91,5% | 64,0% | 59,5% | 0,6164 | 3,9s |
| Gradient-Boosted Trees | 0,8881 | 80,2% | 34,0% | 77,5% | 0,4731 | 108,7s |
| Random Forest | 0,9011 | 83,7% | 39,4% | 78,6% | 0,5246 | 9,2s |
| Decision Tree | 0,7687 | 73,7% | 26,7% | 74,5% | 0,3935 | 12,2s |

Tất cả mô hình dùng cùng đặc trưng và cùng trọng số lớp. Thời gian chỉ tính bước fit bộ phân loại, đo một lần. Chỉ Logistic Regression được tìm siêu tham số; các mô hình cây dùng một cấu hình cố định, nên khoảng cách có thể hẹp lại nếu tinh chỉnh chúng.

- **Logistic Regression phù hợp nhất** với TF-IDF thưa: mỗi từ góp một phần vào điểm số. Cây quyết định chỉ xét một từ ở mỗi nút, nên với độ sâu 5–8 chỉ dùng được rất ít từ trong 16.384 chiều.
- **Điều chuẩn có tác dụng:** cùng là Logistic Regression, bản λ = 0 có F1 Negative 0,6164, thấp hơn 0,7339 của bản tinh chỉnh.
- **Ensemble tốt hơn cây đơn:** ROC-AUC của Random Forest (0,9011) và GBT (0,8881) cao hơn Decision Tree (0,7687).
- **Lưu ý khi đo AUC:** `rawPrediction` của `DecisionTreeClassifier` là số đếm chưa chuẩn hóa ở nút lá. Tính AUC từ cột này cho kết quả sai (khoảng 0,55), nên nhóm tính AUC từ xác suất.
- **CV và test gần nhau:** F1 Negative là 0,7429 khi CV và 0,7339 trên test, chưa thấy dấu hiệu overfitting.

### 5.4 Ma trận nhầm lẫn và phân tích lỗi

| | Dự đoán Negative | Dự đoán Positive |
|---|---:|---:|
| **Thực tế Negative** | 404 (bắt đúng) | 50 (bỏ sót) |
| **Thực tế Positive** | 243 (báo động nhầm) | 3.270 |

Mô hình bắt được 404 trong 454 review tiêu cực. Đổi lại, trong 647 cảnh báo có 243 là nhầm. Với mục tiêu chăm sóc khách hàng, đọc thêm một review thường rẻ hơn bỏ lỡ một khách không hài lòng.

Các lỗi có độ tin cậy cao nhất (`outputs/error_analysis.json`) thuộc hai dạng:

- **Bỏ sót:** review khen nhiều rồi mới chê. Ví dụ `WCR-09208` khen màu và chất vải nhưng chê áo quá rộng; `WCR-17940` khen gần hết chiếc váy rồi chê phần cổ và tay.
- **Báo động nhầm:** nội dung thật sự là lời chê nhưng khách vẫn cho 4–5 sao. Ví dụ `WCR-07848` kể rằng áo bị bung chỉ ngay lần mặc đầu. Ở những ca này, nhãn tạo từ số sao không phản ánh đúng lời viết.

---

## 6. ĐÁNH GIÁ KHẢ NĂNG MỞ RỘNG

Cách đo (`04_scalability_benchmark.py`): fit trọn pipeline 13 stage, có một lượt khởi động không tính giờ, mỗi cấu hình đo 3 lần theo thứ tự xáo trộn, lấy trung vị. Máy thử có 8 luồng, chạy trong WSL cùng các dịch vụ Hadoop nền.

### 6.1 Theo số partition (19.819 dòng)

| Partition | Trung vị (s) | Min–Max (s) | Dòng/giây | Speedup |
|---:|---:|---:|---:|---:|
| 1 | 8,82 | 8,7–8,9 | 2.248 | 1,00× |
| 2 | 6,59 | 6,1–6,8 | 3.008 | 1,34× |
| 4 | 5,38 | 4,9–6,0 | 3.682 | 1,64× |
| 8 | 7,78 | 6,9–7,9 | 2.549 | 1,13× |

Nhanh nhất ở 4 partition: từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64×. Với 8 partition, thời gian lại tăng lên 7,8s. Dữ liệu nhỏ nên mỗi partition có ít việc, và chi phí điều phối thêm task lớn hơn phần tính toán tiết kiệm được. Nhiều partition hơn không đồng nghĩa với nhanh hơn.

### 6.2 Theo khối lượng dữ liệu (8 partition)

| Số dòng | Hệ số | Trung vị (s) | Min–Max (s) | Dòng/giây |
|---:|---:|---:|---:|---:|
| 19.819 | 1× | 7,99 | 6,8–8,1 | 2.480 |
| 39.638 | 2× | 10,00 | 9,6–12,1 | 3.963 |
| 79.276 | 4× | 15,26 | 15,2–15,6 | 5.194 |
| 158.552 | 8× | 24,36 | 23,5–25,5 | 6.509 |

Khi dữ liệu tăng 8 lần (19.819 → 158.552 dòng, nhân bản) thì thời gian fit tăng 3,0 lần (8,0s → 24,4s). Phần chi phí cố định của mỗi job Spark được chia cho nhiều dòng hơn, nên số dòng xử lý mỗi giây tăng. Dữ liệu lớn được tạo bằng cách nhân bản review, vì vậy thí nghiệm chỉ đo chi phí tính toán trên một máy, không đại diện cho dữ liệu lớn thật.

### 6.3 Chạy trên HDFS và YARN

File CSV được đưa lên HDFS bằng `hdfs dfs -put`, sau đó `01_eda_kaggle.py` chạy với `SPARK_MASTER=yarn` (application `application_1797173955461_0024`). Toàn bộ số đếm trùng với bản chạy cục bộ; kết quả lưu ở `outputs/eda_summary_yarn.json`. Riêng bước WordCount mất 3,2 giây, so với 3,4 giây ở chế độ `local[*]`. Cụm chỉ có một node với một executor 2 core, nên lần chạy này chứng minh code chạy được trên cụm chứ không chứng minh tăng tốc.

---

## 7. DEMO SUY LUẬN

`code/03_predict_live_demo_kaggle.py` nạp `PipelineModel` đã lưu (12,2 giây) và chạy hai phần:

1. **4 review tự viết**, gồm một ca phủ định và một ca tương phản: đúng 4/4.
2. **5 batch mô phỏng**, mỗi batch tối đa 200 review cùng danh mục, chỉ lấy từ tập test:

| Danh mục | Số review | % Negative dự đoán | % Negative thực tế | Thời gian (ms) | Trạng thái |
|---|---:|---:|---:|---:|---|
| Bottoms | 200 | 16,0% | 10,0% | 1.246 | NORMAL |
| Dresses | 200 | 19,0% | 13,0% | 707 | NORMAL |
| Intimate | 200 | 16,0% | 10,0% | 561 | NORMAL |
| Jackets | 171 | 18,1% | 9,9% | 803 | NORMAL |
| Tops | 200 | 14,0% | 11,0% | 605 | NORMAL |

Tỷ lệ dự đoán cao hơn thực tế vì mô hình chấp nhận báo động nhầm. Ngưỡng cảnh báo 25% được đặt theo mức dự đoán thường gặp (16,3%), không theo tỷ lệ thật. Các batch được đọc tuần tự từ file; đây chưa phải Structured Streaming.

---

## 8. HẠN CHẾ VÀ HƯỚNG PHÁT TRIỂN (LIMITATIONS & FUTURE WORK)

### 8.1 Hạn chế hiện tại
1. **TF-IDF không hiểu ngữ cảnh dài:** bigram bắt được *not worth* nhưng bỏ lỡ lời chê gián tiếp. 16.384 ô băm vẫn có va chạm.
2. **Nhãn suy từ số sao:** một số nhãn không khớp nội dung, nên điểm số trên test có giới hạn.
3. **Phân loại nhị phân:** bỏ review 3 sao và chưa tách theo khía cạnh (kích cỡ, chất vải, giá).
4. **Quy mô nhỏ:** khoảng 20 nghìn review và một máy. Với cỡ này, thư viện đơn máy vẫn xử lý được; đồ án dùng Spark để có quy trình mở rộng được.

### 8.2 Hướng phát triển trong tương lai
1. **Cụm nhiều node:** chạy lại toàn bộ pipeline trên YARN nhiều máy với dữ liệu lớn thật, và tinh chỉnh cả các mô hình cây.
2. **Kiến trúc Streaming sản xuất thực thụ:** Tích hợp **Apache Kafka → Spark Structured Streaming → Delta Lake → Grafana/PowerBI Dashboard** để xử lý đánh giá ngay khi phát sinh.
3. **Tích hợp Deep Learning / Transformer phân tán:** Áp dụng **Spark NLP** hoặc **Pandas UDF (`mapInPandas`)** kết hợp mô hình tiền huấn luyện nhẹ như **DistilBERT / PhoBERT** (hỗ trợ tiếng Việt) nhằm xử lý tốt hơn ngữ cảnh phức tạp, mỉa mai và phân tích đa khía cạnh (ABSA).

---

## 9. TÀI LIỆU THAM KHẢO (REFERENCES)

1. Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., ... & Stoica, I. (2016). *Apache Spark: A Unified Engine for Big Data Processing*. Communications of the ACM, 59(11), 56–65.
2. Meng, X., Bradley, J., Yavuz, B., Sparks, E., Venkataraman, S., Liu, D., ... & Talwalkar, A. (2016). *MLlib: Machine Learning in Apache Spark*. Journal of Machine Learning Research, 17(34), 1–7.
3. Devisetty, U. (2024). *Big Data Fundamentals with PySpark* (Ch. 1–4: Fundamentals, RDD, DataFrames, MLlib). DataCamp Course Materials (Giáo trình môn học).
4. Collier, A. (2024). *Machine Learning with PySpark* (Ch. 1–4: ML & Spark, Data Preparation, One-Hot Encoding, Pipeline). DataCamp Course Materials (Giáo trình môn học).
5. deRoos, D., Zikopoulos, P., Brown, B., Coss, R., & Melnyk, R. (2014). *Hadoop For Dummies*. John Wiley & Sons (Giáo trình môn học).
6. Radtka, Z., & Miner, D. (2016). *Hadoop with Python*. O'Reilly Media (Giáo trình môn học).
7. Liu, B. (2012). *Sentiment Analysis and Opinion Mining*. Synthesis Lectures on Human Language Technologies, Morgan & Claypool Publishers.
