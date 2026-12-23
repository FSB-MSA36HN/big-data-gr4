# HƯỚNG DẪN KỸ THUẬT PYSPARK & 15 CÂU HỎI PHẢN BIỆN BẢO VỆ (Q&A)

Tài liệu này giúp cả 4 thành viên nhóm (kể cả các bạn không chuyên sâu lập trình) nắm vững ý nghĩa từng API PySpark trong 3 tệp code và tự tin trả lời mọi câu hỏi vặn vẹo của giảng viên hội đồng bảo vệ FSB.

---

## PHẦN 1: GIẢI THÍCH TỪNG MODULE & API PYSPARK ĐÃ SỬ DỤNG

### 1. Khởi tạo và Đọc dữ liệu (`SparkSession` & `StructType`)
- `SparkSession.builder.master("local[*]").appName(...).getOrCreate()`: Điểm vào thống nhất cho Spark SQL, DataFrame và MLlib. Tham số `local[*]` cho phép Spark sử dụng toàn bộ 8 luồng CPU hiện có trên máy cục bộ; khi đưa lên cụm sản xuất YARN/Kubernetes, chỉ cần đổi `master("yarn")` mà **không cần sửa một dòng code xử lý nào**.
- Pipeline hiện dùng `inferSchema=True` để đọc CSV Kaggle cho gọn trong demo; khi triển khai production nên chuyển sang `StructType([...StructField(...)])` để khóa schema, tránh Spark nhận sai kiểu cột.
- `.cache()`: Lưu DataFrame trong bộ nhớ RAM sau lần hành động đầu tiên (`count()`), giúp các vòng lặp huấn luyện MLlib và Cross-Validation phía sau đọc trực tiếp từ RAM thay vì đọc lại CSV từ ổ đĩa.

### 2. Xử lý phân tán cấp thấp với PySpark RDD (`01_eda_rdd_sql.py`)
- `.rdd`: Chuyển DataFrame sang RDD các bản ghi `Row` để thao tác phân tán linh hoạt trên văn bản.
- `.filter(lambda row: row[0] == 1)`: Biến đổi lười (*lazy transformation*) chỉ giữ lại các đánh giá tích cực (hoặc tiêu cực).
- `.flatMap(lambda row: tokenize_clean(row[1]))`: Khác với `map` (1 vào → 1 ra), `flatMap` tách 1 bình luận thành nhiều từ rồi làm phẳng thành một luồng token duy nhất.
- `.map(lambda w: (w, 1))` → `.reduceByKey(lambda a, b: a + b)`: Biến đổi thành Pair RDD `(key, value)` và cộng dồn tần suất theo khóa. **Lưu ý ghi điểm:** `reduceByKey` tốt hơn `groupByKey` vì Spark tự động cộng gộp cục bộ (*map-side combine*) trên từng partition trước khi *shuffle* qua mạng!
- `.sortBy(lambda kv: kv[1], ascending=False).take(15)`: Hành động (*action*) kích hoạt toàn bộ DAG và chỉ kéo đúng 15 kết quả top về Driver (tránh dùng `.collect()` trên dữ liệu lớn vì dễ tràn RAM Driver).

### 3. Phân tích với DataFrame & Spark SQL (`01_eda_rdd_sql.py`)
- EDA Kaggle hiện thực hiện tổng hợp bằng DataFrame API; có thể đăng ký `df.createOrReplaceTempView("reviews")` nếu cần trình diễn truy vấn SQL trực tiếp.
- `.toPandas()`: Chỉ gọi **sau khi** đã `GROUP BY` tổng hợp xuống còn 2–24 dòng; tuyệt đối không gọi `.toPandas()` trực tiếp trên bảng gốc hàng triệu dòng (đúng khuyến cáo trong bài giảng *Introduction to PySpark DataFrames Ch. 3*).

### 4. Chuỗi Feature Engineering & Watertight Pipeline (`02_train_evaluate_pipeline.py`)
- `df.drop("rating")`: Loại bỏ số sao (1–5) để chống **Target Leakage** vì số sao gần như quyết định trực tiếp nhãn cảm xúc và không tồn tại trên văn bản tự do ngoài thực tế.
- `F.regexp_replace(...)`: Làm sạch ký tự đặc biệt bằng biểu thức chính quy, giữ lại dấu nháy đơn `'` để không làm vỡ các từ phủ định viết tắt như `don't`, `didn't`, `couldn't`.
- `Tokenizer`: Tách chuỗi văn bản đã làm sạch theo khoảng trắng thành mảng token.
- `StopWordsRemover(stopWords=custom_stops)`: Lọc từ dừng tiếng Anh mặc định nhưng **giữ lại 26 từ phủ định** (*not, no, never, didn't, couldn't...*). Nếu dùng mặc định, câu *"not good"* bị rút gọn thành *"good"* làm sai lệch hoàn toàn cảm xúc!
- `HashingTF(numFeatures=1024)`: Chuyển mảng từ thành `SparseVector` 1.024 chiều bằng hàm băm *MurmurHash3*. Ưu điểm Big Data: không cần xây dựng bảng từ điển toàn cục (*global vocabulary*) tốn bộ nhớ khi dữ liệu lên tới hàng chục triệu văn bản; nhược điểm: có thể xảy ra va chạm băm (*hash collision*).
- `IDF(minDocFreq=5)`: Là một `Estimator` (cần `.fit()` trên tập Train), nhân trọng số Nghịch đảo Tần suất Văn bản để giảm ảnh hưởng các từ xuất hiện tràn lan và loại từ nhiễu hiếm (<5 văn bản).
- `StringIndexer` + `OneHotEncoder`: Chuyển biến phân loại (`product_category`, `division_name`) thành chỉ số rồi sang vector nhị phân thưa.
- `Bucketizer(splits=[0, 20, 35, 50, inf])`: Rời rạc hóa biến liên tục `review_word_count` thành 4 nhóm độ dài (ngắn, trung bình, dài, rất dài).
- `VectorAssembler`: Gom tất cả cột đặc trưng văn bản (1.024 chiều) + metadata thành một cột vector duy nhất tên `features` cho MLlib.
- `Pipeline(stages=[...])`: Đóng gói toàn bộ 11 stage thành một đối tượng duy nhất; khi gọi `.fit(train_df)` chỉ học từ tập Train, khi lưu bằng `.write().overwrite().save(MODEL_DIR)` và nạp lại bằng `PipelineModel.load(MODEL_DIR)` đảm bảo 100% tính nhất quán giữa môi trường huấn luyện và triển khai thực tế.

### 5. Huấn luyện, Regularization & Đánh giá (`02_train_evaluate_pipeline.py`)
- `LogisticRegression(regParam, elasticNetParam)`: Hỗ trợ đầy đủ điều chuẩn **Ridge L2** (`elasticNetParam=0.0`), **ElasticNet** (`0.5`) và **Lasso L1** (`1.0`).
- `CrossValidator(numFolds=2, parallelism=4)` + `ParamGridBuilder`: Huấn luyện 4 cấu hình × 2 fold = 8 lượt fit, chọn cấu hình đạt `areaUnderROC` trung bình cao nhất rồi fit lại trên toàn tập Train.
- `BinaryClassificationEvaluator(metricName="areaUnderROC")` & `MulticlassClassificationEvaluator(metricName="f1"/"accuracy"/"weightedPrecision"/"weightedRecall")`: Đánh giá phân tán ngay trên Spark DataFrame mà không cần gom toàn bộ dự đoán về 1 máy.

---

## PHẦN 2: 15 CÂU HỎI PHẢN BIỆN THƯỜNG GẶP & CÂU TRẢ LỜI MẪU (DEFENSE Q&A)

### Câu 1: Tại sao nhóm dùng Apache Spark thay vì chạy `scikit-learn` hay Hadoop MapReduce?
**Trả lời:** `scikit-learn` chạy đơn máy, còn Spark cung cấp RDD, SQL, MLlib và khả năng mở rộng cluster trong cùng hệ sinh thái. Hadoop MapReduce ghi dữ liệu trung gian ra đĩa sau mỗi pha, không phù hợp với ML lặp. Đồ án hiện chạy `local[*]` để minh họa, chưa phải benchmark cluster production.

### Câu 2: Tại sao nhóm lại loại bỏ cột `rating` (số sao) khỏi đặc trưng đầu vào của mô hình?
**Trả lời:** Vì `rating` gây ra **Target Leakage (rò rỉ nhãn)** nghiêm trọng — số sao 4–5 gần như đồng nghĩa với Positive và 1–2 đồng nghĩa với Negative. Nếu đưa `rating` vào, mô hình sẽ đạt ~99% giả tạo bằng cách chỉ nhìn vào số sao mà không học hiểu văn bản. Trong thực tế (bình luận Facebook, chat CSKH, email khiếu nại), doanh nghiệp không hề có số sao đi kèm. Bỏ `rating` buộc mô hình học đúng từ ngôn ngữ và metadata hợp lệ.

### Câu 3: Nhóm phòng chống Data Leakage ở bước tiền xử lý như thế nào?
**Trả lời:** Nhóm áp dụng đúng nguyên tắc *watertight pipeline*: tách `randomSplit([0.8, 0.2], seed=42)` trước khi học IDF, indexer, encoder và classifier. Toàn bộ 11 stage chỉ `.fit(train_df)`. Tập `test_df` gồm 3.846 dòng hoàn toàn bị cách ly và chỉ đi qua `.transform(test_df)`.

### Câu 4: Tại sao không dùng danh sách stopword mặc định của `StopWordsRemover`?
**Trả lời:** Danh sách stopword tiếng Anh mặc định của Spark xóa bỏ cả các từ phủ định như `not`, `no`, `never`, `didn't`, `couldn't`. Kết quả EDA bằng RDD cho thấy từ `good` xuất hiện tới 1.574 lần trong các đánh giá tiêu cực (ví dụ: *"not good"*, *"not sure how this has good ratings"*). Nếu xóa từ phủ định, câu tiêu cực sẽ biến thành tích cực. Vì vậy nhóm tùy biến giữ lại 26 từ phủ định cốt lõi.

### Câu 5: Sự khác biệt giữa `HashingTF` và `CountVectorizer` trong PySpark là gì? Tại sao nhóm chọn `HashingTF`?
**Trả lời:** `CountVectorizer` phải quét toàn bộ tập dữ liệu để xây dựng bảng từ điển toàn cục (tốn RAM và tốn thêm 1 bước shuffle trên Big Data), nhưng không bị va chạm từ và truy ngược được tên từ. `HashingTF` dùng hàm băm *MurmurHash3* ánh xạ trực tiếp từ sang chỉ số cố định (`numFeatures=1024`) trong một lượt quét duy nhất — rất nhanh và mở rộng tốt cho Big Data. Tuy nhiên nhược điểm là có thể bị va chạm băm (*hash collision*), như nhóm đã trung thực chỉ ra ở mẫu `DEMO-02`.

### Câu 6: Tại sao Logistic Regression lại phù hợp với TF-IDF?
**Trả lời:** Trên TF-IDF thưa, Logistic Regression học ranh giới tuyến tính trên nhiều token cùng lúc. Kết quả hiện tại: tuned LR đạt AUC 0,9412, LR baseline đạt F1 0,9147; GBT đạt AUC 0,8933 và tốn 38,47s.

### Câu 7: Tại sao Random Forest có ROC-AUC rất cao (0,9556) nhưng Accuracy chỉ đạt 91,86%?
**Trả lời:** Dữ liệu hiện tại mất cân bằng mạnh: 88,04% là Positive. Vì vậy Accuracy 87,94% của RF không đủ để kết luận mô hình tốt; cần xem thêm F1 từng lớp, confusion matrix và PR-AUC.

### Câu 8: Kết quả Cross-Validation giữa Ridge (L2), ElasticNet và Lasso (L1) nói lên điều gì?
**Trả lời:** Grid hiện tại có 4 cấu hình. Ridge λ=0,1 đạt CV AUC cao nhất 0,9352; ElasticNet α=0,5 ở λ=0,1 giảm xuống 0,6171, cho thấy điều chuẩn quá mạnh có thể gây underfitting.

### Câu 9: Chênh lệch giữa CV và Test có cho thấy overfitting không?
**Trả lời:** CV AUC là 0,9352 và test AUC là 0,9412, khá gần nhau; tuy nhiên test F1 chỉ 0,8938 và dữ liệu mất cân bằng mạnh. Vì vậy chỉ có thể nói chưa thấy overfit rõ, không nên tuyên bố mô hình đạt giới hạn tối ưu.

### Câu 10: Benchmark partition hiện tại cho thấy điều gì?
**Trả lời:** Với dataset hiện tại, tăng từ 1 lên 8 partitions giảm thời gian từ 18,16s xuống 6,88s. Đây là benchmark local; số partition tối ưu trên cluster còn phụ thuộc executor, bộ nhớ và chi phí shuffle.

### Câu 11: Thí nghiệm mở rộng dữ liệu chứng minh điều gì?
**Trả lời:** Khi dữ liệu tăng từ 10k lên 79.276 dòng, thời gian fit tăng từ 11,28s lên 15,39s. Đây là tín hiệu tốt trong thí nghiệm local, nhưng chưa đủ để khẳng định khả năng mở rộng production vì chưa chạy trên cluster.

### Câu 12: Tại sao hai review phủ định trong Live Demo bị dự đoán nhầm Positive?
**Trả lời:** Hai review phủ định/tương phản bị dự đoán Positive vì Unigram TF-IDF chưa biểu diễn tốt quan hệ ngữ cảnh như “not ...” hoặc “however ...”. Hướng khắc phục là tăng kích thước HashingTF, dùng NGram hoặc CountVectorizer.

### Câu 13: Tại sao nhóm vẫn dùng `RDD` ở bước 1 trong khi Spark khuyến khích dùng `DataFrame`?
**Trả lời:** Nhóm cố ý kết hợp cả hai để bám sát toàn bộ giáo trình và tận dụng đúng thế mạnh: `RDD` (`flatMap -> reduceByKey`) rất trực quan cho các phép biến đổi văn bản tự do cấp thấp (word-count phân tán), còn `DataFrame/Spark SQL` tận dụng *Catalyst Optimizer* và *Tungsten* để chạy truy vấn tổng hợp và Pipeline MLlib nhanh, tối ưu bộ nhớ hơn.

### Câu 14: Nếu doanh nghiệp cần phân tích bình luận tiếng Việt có dấu (như Shopee, Tiki), hệ thống cần thay đổi những gì?
**Trả lời:** Kiến trúc Spark Pipeline 11 stage giữ nguyên 100%. Chỉ cần thay 2 thành phần ở tầng NLP: (1) Thay `Tokenizer` bằng bộ tách từ tiếng Việt (`underthesea` hoặc `pyvi` bọc trong Spark UDF / Pandas UDF) để tách đúng từ ghép như `không_tốt`, `giao_hàng`; (2) Thay danh sách stopword sang tiếng Việt (vẫn giữ nguyên nguyên tắc bảo toàn từ phủ định `không`, `chẳng`, `chưa`, `đừng`). Nếu cần hiểu sâu tiếng lóng/mỉa mai, tích hợp **PhoBERT** chạy phân tán qua `mapInPandas`.

### Câu 15: Để đưa hệ thống này lên môi trường sản xuất (Production) xử lý triệu đánh giá/ngày, kiến trúc sẽ nâng cấp ra sao?
**Trả lời:** Thay nguồn CSV tĩnh bằng **Apache Kafka** nhận luồng đánh giá theo thời gian thực, dùng **Spark Structured Streaming** nạp chính đối tượng `PipelineModel` đã lưu (không phải viết lại logic suy luận!), ghi kết quả xuống **Delta Lake / Parquet**, đẩy cảnh báo tự động qua Slack/Email khi tỷ lệ tiêu cực vượt ngưỡng 45% trong cửa sổ trượt 15 phút, và lập lịch retrain mô hình hàng tuần bằng **Apache Airflow**.
