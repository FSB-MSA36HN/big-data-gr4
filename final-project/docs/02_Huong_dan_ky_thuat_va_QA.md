# HƯỚNG DẪN KỸ THUẬT PYSPARK & 15 CÂU HỎI PHẢN BIỆN BẢO VỆ (Q&A)

Tài liệu này giúp cả 4 thành viên nhóm (kể cả các bạn không chuyên sâu lập trình) nắm vững ý nghĩa từng API PySpark trong 3 tệp code và tự tin trả lời mọi câu hỏi vặn vẹo của giảng viên hội đồng bảo vệ FSB.

---

## PHẦN 1: GIẢI THÍCH TỪNG MODULE & API PYSPARK ĐÃ SỬ DỤNG

### 1. Khởi tạo và Đọc dữ liệu (`SparkSession` & `StructType`)
- `SparkSession.builder.master("local[*]").appName(...).getOrCreate()`: Điểm vào thống nhất cho Spark SQL, DataFrame và MLlib. Tham số `local[*]` cho phép Spark sử dụng toàn bộ 8 luồng CPU hiện có trên máy cục bộ; khi đưa lên cụm sản xuất YARN/Kubernetes, chỉ cần đổi `master("yarn")` mà **không cần sửa một dòng code xử lý nào**.
- `StructType([...StructField(...)])`: Khai báo lược đồ kiểu dữ liệu tường minh thay vì `inferSchema=True`. Lợi ích: tránh Spark phải quét file CSV hai lần (tăng tốc nạp dữ liệu) và ngăn lỗi nhận sai kiểu cột.
- `.cache()`: Lưu DataFrame trong bộ nhớ RAM sau lần hành động đầu tiên (`count()`), giúp các vòng lặp huấn luyện MLlib và Cross-Validation phía sau đọc trực tiếp từ RAM thay vì đọc lại CSV từ ổ đĩa.

### 2. Xử lý phân tán cấp thấp với PySpark RDD (`01_eda_rdd_sql.py`)
- `.rdd`: Chuyển DataFrame sang RDD các bản ghi `Row` để thao tác phân tán linh hoạt trên văn bản.
- `.filter(lambda row: row[0] == 1)`: Biến đổi lười (*lazy transformation*) chỉ giữ lại các đánh giá tích cực (hoặc tiêu cực).
- `.flatMap(lambda row: tokenize_clean(row[1]))`: Khác với `map` (1 vào → 1 ra), `flatMap` tách 1 bình luận thành nhiều từ rồi làm phẳng thành một luồng token duy nhất.
- `.map(lambda w: (w, 1))` → `.reduceByKey(lambda a, b: a + b)`: Biến đổi thành Pair RDD `(key, value)` và cộng dồn tần suất theo khóa. **Lưu ý ghi điểm:** `reduceByKey` tốt hơn `groupByKey` vì Spark tự động cộng gộp cục bộ (*map-side combine*) trên từng partition trước khi *shuffle* qua mạng!
- `.sortBy(lambda kv: kv[1], ascending=False).take(15)`: Hành động (*action*) kích hoạt toàn bộ DAG và chỉ kéo đúng 15 kết quả top về Driver (tránh dùng `.collect()` trên dữ liệu lớn vì dễ tràn RAM Driver).

### 3. Phân tích với DataFrame & Spark SQL (`01_eda_rdd_sql.py`)
- `df.createOrReplaceTempView("reviews")`: Đăng ký DataFrame thành bảng tạm trong phiên Spark để truy vấn bằng cú pháp SQL chuẩn thông qua `spark.sql("SELECT ... GROUP BY ...")`.
- `.toPandas()`: Chỉ gọi **sau khi** đã `GROUP BY` tổng hợp xuống còn 2–24 dòng; tuyệt đối không gọi `.toPandas()` trực tiếp trên bảng gốc hàng triệu dòng (đúng khuyến cáo trong bài giảng *Introduction to PySpark DataFrames Ch. 3*).

### 4. Chuỗi Feature Engineering & Watertight Pipeline (`02_train_evaluate_pipeline.py`)
- `df.drop("rating")`: Loại bỏ số sao (1–5) để chống **Target Leakage** vì số sao gần như quyết định trực tiếp nhãn cảm xúc và không tồn tại trên văn bản tự do ngoài thực tế.
- `F.regexp_replace(...)`: Làm sạch ký tự đặc biệt bằng biểu thức chính quy, giữ lại dấu nháy đơn `'` để không làm vỡ các từ phủ định viết tắt như `don't`, `didn't`, `couldn't`.
- `Tokenizer`: Tách chuỗi văn bản đã làm sạch theo khoảng trắng thành mảng token.
- `StopWordsRemover(stopWords=custom_stops)`: Lọc từ dừng tiếng Anh mặc định nhưng **giữ lại 26 từ phủ định** (*not, no, never, didn't, couldn't...*). Nếu dùng mặc định, câu *"not good"* bị rút gọn thành *"good"* làm sai lệch hoàn toàn cảm xúc!
- `HashingTF(numFeatures=1024)`: Chuyển mảng từ thành `SparseVector` 1.024 chiều bằng hàm băm *MurmurHash3*. Ưu điểm Big Data: không cần xây dựng bảng từ điển toàn cục (*global vocabulary*) tốn bộ nhớ khi dữ liệu lên tới hàng chục triệu văn bản; nhược điểm: có thể xảy ra va chạm băm (*hash collision*).
- `IDF(minDocFreq=5)`: Là một `Estimator` (cần `.fit()` trên tập Train), nhân trọng số Nghịch đảo Tần suất Văn bản để giảm ảnh hưởng các từ xuất hiện tràn lan và loại từ nhiễu hiếm (<5 văn bản).
- `StringIndexer` + `OneHotEncoder`: Chuyển biến phân loại (`product_category`, `verified_purchase`) thành chỉ số rồi sang vector nhị phân thưa kích thước `k - 1` (tránh gán thứ tự giả giữa các danh mục và tránh đa cộng tuyến).
- `Bucketizer(splits=[0, 20, 35, 50, inf])`: Rời rạc hóa biến liên tục `review_word_count` thành 4 nhóm độ dài (ngắn, trung bình, dài, rất dài).
- `VectorAssembler`: Gom tất cả cột đặc trưng văn bản (1.024 chiều) + metadata thành một cột vector duy nhất tên `features` cho MLlib.
- `Pipeline(stages=[...])`: Đóng gói toàn bộ 11 stage thành một đối tượng duy nhất; khi gọi `.fit(train_df)` chỉ học từ tập Train, khi lưu bằng `.write().overwrite().save(MODEL_DIR)` và nạp lại bằng `PipelineModel.load(MODEL_DIR)` đảm bảo 100% tính nhất quán giữa môi trường huấn luyện và triển khai thực tế.

### 5. Huấn luyện, Regularization & Đánh giá (`02_train_evaluate_pipeline.py`)
- `LogisticRegression(regParam, elasticNetParam)`: Hỗ trợ đầy đủ điều chuẩn **Ridge L2** (`elasticNetParam=0.0`), **ElasticNet** (`0.5`) và **Lasso L1** (`1.0`).
- `CrossValidator(numFolds=3, parallelism=4)` + `ParamGridBuilder`: Tự động chia tập Train thành 3 fold, huấn luyện song song 9 cấu hình × 3 fold = 27 mô hình, chọn cấu hình đạt `areaUnderROC` trung bình cao nhất rồi tự động fit lại trên toàn tập Train.
- `BinaryClassificationEvaluator(metricName="areaUnderROC")` & `MulticlassClassificationEvaluator(metricName="f1"/"accuracy"/"weightedPrecision"/"weightedRecall")`: Đánh giá phân tán ngay trên Spark DataFrame mà không cần gom toàn bộ dự đoán về 1 máy.

---

## PHẦN 2: 15 CÂU HỎI PHẢN BIỆN THƯỜNG GẶP & CÂU TRẢ LỜI MẪU (DEFENSE Q&A)

### Câu 1: Tại sao nhóm dùng Apache Spark thay vì chạy `scikit-learn` hay Hadoop MapReduce?
**Trả lời:** `scikit-learn` chạy đơn máy, giới hạn bởi RAM một node nên sẽ tràn bộ nhớ khi dữ liệu mở rộng lên hàng triệu đánh giá và ma trận TF-IDF hàng chục nghìn chiều. Hadoop MapReduce phân tán được nhưng ghi đĩa HDFS sau mỗi pha Map/Reduce, rất chậm cho thuật toán ML lặp nhiều vòng (như L-BFGS hay Cross-Validation 27 lần fit). Apache Spark xử lý trong RAM (*in-memory DAG*) nhanh gấp 10–100×, hỗ trợ thống nhất cả RDD, SQL, MLlib và Streaming trên cùng một mã nguồn.

### Câu 2: Tại sao nhóm lại loại bỏ cột `rating` (số sao) khỏi đặc trưng đầu vào của mô hình?
**Trả lời:** Vì `rating` gây ra **Target Leakage (rò rỉ nhãn)** nghiêm trọng — số sao 4–5 gần như đồng nghĩa với Positive và 1–2 đồng nghĩa với Negative. Nếu đưa `rating` vào, mô hình sẽ đạt ~99% giả tạo bằng cách chỉ nhìn vào số sao mà không học hiểu văn bản. Trong thực tế (bình luận Facebook, chat CSKH, email khiếu nại), doanh nghiệp không hề có số sao đi kèm. Bỏ `rating` buộc mô hình học đúng từ ngôn ngữ và metadata hợp lệ.

### Câu 3: Nhóm phòng chống Data Leakage ở bước tiền xử lý như thế nào?
**Trả lời:** Nhóm áp dụng đúng nguyên tắc *watertight pipeline* trong giáo trình: tách tập dữ liệu `randomSplit([0.8, 0.2], seed=42)` **trước khi** chạy bất kỳ bước nào cần học thống kê từ dữ liệu (`IDF`, `StringIndexer`, `OneHotEncoder`, bộ phân loại). Toàn bộ 11 stage được đóng gói vào `pyspark.ml.Pipeline` và chỉ gọi `.fit(train_df)`. Tập `test_df` (4.875 dòng) hoàn toàn bị cách ly và chỉ đi qua `.transform(test_df)`.

### Câu 4: Tại sao không dùng danh sách stopword mặc định của `StopWordsRemover`?
**Trả lời:** Danh sách stopword tiếng Anh mặc định của Spark xóa bỏ cả các từ phủ định như `not`, `no`, `never`, `didn't`, `couldn't`. Kết quả EDA bằng RDD cho thấy từ `good` xuất hiện tới 1.574 lần trong các đánh giá tiêu cực (ví dụ: *"not good"*, *"not sure how this has good ratings"*). Nếu xóa từ phủ định, câu tiêu cực sẽ biến thành tích cực. Vì vậy nhóm tùy biến giữ lại 26 từ phủ định cốt lõi.

### Câu 5: Sự khác biệt giữa `HashingTF` và `CountVectorizer` trong PySpark là gì? Tại sao nhóm chọn `HashingTF`?
**Trả lời:** `CountVectorizer` phải quét toàn bộ tập dữ liệu để xây dựng bảng từ điển toàn cục (tốn RAM và tốn thêm 1 bước shuffle trên Big Data), nhưng không bị va chạm từ và truy ngược được tên từ. `HashingTF` dùng hàm băm *MurmurHash3* ánh xạ trực tiếp từ sang chỉ số cố định (`numFeatures=1024`) trong một lượt quét duy nhất — rất nhanh và mở rộng tốt cho Big Data. Tuy nhiên nhược điểm là có thể bị va chạm băm (*hash collision*), như nhóm đã trung thực chỉ ra ở mẫu `DEMO-02`.

### Câu 6: Tại sao Logistic Regression (AUC 0,9609) lại vượt cả Random Forest (0,9556) và GBT (0,9580)?
**Trả lời:** Trên dữ liệu văn bản biểu diễn bằng TF-IDF (vector thưa 1.024 chiều), cảm xúc là tổng hợp tuyến tính trọng số của rất nhiều từ khóa xuất hiện đồng thời. Logistic Regression tối ưu hóa hàm lồi trên toàn bộ 1.024 chiều cùng lúc nên rất mạnh và nhanh (2,73s). Ngược lại, các mô hình cây (DT/RF/GBT) chia nhánh từng đặc trưng một ở mỗi nút, phải xây nhiều cây sâu mới phủ hết không gian từ vựng thưa, dẫn tới vừa chậm hơn (GBT mất 7,30s) vừa khó vượt tuyến tính trên TF-IDF.

### Câu 7: Tại sao Random Forest có ROC-AUC rất cao (0,9556) nhưng Accuracy chỉ đạt 91,86%?
**Trả lời:** Đây là hiện tượng kinh điển của Random Forest trên dữ liệu thưa hơi mất cân bằng (58,7% Positive): ROC-AUC đo khả năng *xếp hạng xác suất* trên mọi ngưỡng, còn Accuracy đo ở đúng ngưỡng cắt mặc định `threshold = 0.5`. Do mỗi cây trong RF chỉ chọn ngẫu nhiên một tập con nhỏ các cột TF-IDF ở mỗi nút, xác suất dự đoán bị kéo về gần tỷ lệ nền 0,587, khiến số False Positive tăng lên (295 ca ở ngưỡng 0,5). Nếu hiệu chỉnh ngưỡng phân loại (*threshold tuning*), Accuracy của RF sẽ tăng sát mức của GBT.

### Câu 8: Kết quả Cross-Validation giữa Ridge (L2), ElasticNet và Lasso (L1) nói lên điều gì?
**Trả lời:** Khi phạt nhẹ (`regParam=0.001`), Lasso (L1) đạt CV AUC cao nhất (0,9633) vì L1 triệt tiêu hệ số các bucket băm nhiễu về đúng 0 (*feature selection*). Nhưng khi tăng phạt mạnh lên `0.1`, Lasso tụt mạnh xuống 0,9352 vì xóa luôn cả các từ cảm xúc quan trọng (*underfitting*), trong khi Ridge (L2) vẫn giữ rất ổn định ở 0,9627. Điều này khớp hoàn toàn với lý thuyết Regularization trong giáo trình.

### Câu 9: Độ chính xác 96,02% có phải là quá cao (overfitting) không?
**Trả lời:** Không hề overfit, vì 2 lý do định lượng: (1) Hiệu năng trên 3-fold CV của tập Train (AUC 0,9633) gần như trùng khớp với tập Test độc lập (AUC 0,9609 — chênh lệch chỉ 0,0024); (2) Bộ dữ liệu benchmark có ~4% nhiễu nhãn tự nhiên (giới hạn Bayes lý thuyết ~96%), và phân tích lỗi trên 194 ca sai cho thấy đa số là các câu có văn bản đối nghịch với nhãn gốc do nhiễu nhãn.

### Câu 10: Tại sao trong Scalability Benchmark, tăng từ 4 partitions lên 8 partitions lại chạy chậm hơn (1,61s → 2,13s)?
**Trả lời:** Vì bộ dữ liệu 25.000 dòng chỉ nặng 6,14 MB. Chia thành 4 partitions (~1,5 MB/partition) tận dụng tốt đa nhân CPU giúp tăng tốc 2,11× so với 1 partition (3,39s). Nhưng chia thành 8 partitions làm mỗi mảnh quá nhỏ (~768 KB), khiến chi phí lập lịch task, tuần tự hóa (*serialization*) và shuffle cộng dồn của Spark lớn hơn thời gian tính toán thực tế. Trên cụm sản xuất với dữ liệu hàng chục GB, quy tắc chuẩn là giữ mỗi partition khoảng 64–128 MB.

### Câu 11: Thí nghiệm mở rộng lên 100.000 dòng chứng minh điều gì?
**Trả lời:** Khi dữ liệu tăng gấp **10 lần** (10k → 100k dòng), thời gian fit trọn Pipeline chỉ tăng **1,75 lần** (1,86s → 3,25s), đẩy thông lượng tăng **5,7 lần** lên **30.799 đánh giá/giây**. Điều này chứng minh chi phí cố định của Spark DAG được phân bổ đều (*amortized*) khi dữ liệu lớn lên — đúng bản chất mở rộng của hệ thống Big Data.

### Câu 12: Tại sao mẫu `DEMO-02` (*"Terrible blender. It leaked..."*) lại bị dự đoán nhầm sang Positive (55,5%) trong Live Demo?
**Trả lời:** Đây là minh chứng thực tế cho hai hạn chế của `HashingTF(1024)` unigram: từ `leaked` chưa có trong tập huấn luyện (*Out-of-Vocabulary*), đồng thời kích thước bảng băm 1.024 tạo ra va chạm băm (*hash collision*) giữa một số token của câu này với các bucket mang trọng số dương. Cách khắc phục ngay là tăng `numFeatures` lên `16384` hoặc dùng `CountVectorizer` + `NGram(2)` (Bigrams).

### Câu 13: Tại sao nhóm vẫn dùng `RDD` ở bước 1 trong khi Spark khuyến khích dùng `DataFrame`?
**Trả lời:** Nhóm cố ý kết hợp cả hai để bám sát toàn bộ giáo trình và tận dụng đúng thế mạnh: `RDD` (`flatMap -> reduceByKey`) rất trực quan cho các phép biến đổi văn bản tự do cấp thấp (word-count phân tán), còn `DataFrame/Spark SQL` tận dụng *Catalyst Optimizer* và *Tungsten* để chạy truy vấn tổng hợp và Pipeline MLlib nhanh, tối ưu bộ nhớ hơn.

### Câu 14: Nếu doanh nghiệp cần phân tích bình luận tiếng Việt có dấu (như Shopee, Tiki), hệ thống cần thay đổi những gì?
**Trả lời:** Kiến trúc Spark Pipeline 11 stage giữ nguyên 100%. Chỉ cần thay 2 thành phần ở tầng NLP: (1) Thay `Tokenizer` bằng bộ tách từ tiếng Việt (`underthesea` hoặc `pyvi` bọc trong Spark UDF / Pandas UDF) để tách đúng từ ghép như `không_tốt`, `giao_hàng`; (2) Thay danh sách stopword sang tiếng Việt (vẫn giữ nguyên nguyên tắc bảo toàn từ phủ định `không`, `chẳng`, `chưa`, `đừng`). Nếu cần hiểu sâu tiếng lóng/mỉa mai, tích hợp **PhoBERT** chạy phân tán qua `mapInPandas`.

### Câu 15: Để đưa hệ thống này lên môi trường sản xuất (Production) xử lý triệu đánh giá/ngày, kiến trúc sẽ nâng cấp ra sao?
**Trả lời:** Thay nguồn CSV tĩnh bằng **Apache Kafka** nhận luồng đánh giá theo thời gian thực, dùng **Spark Structured Streaming** nạp chính đối tượng `PipelineModel` đã lưu (không phải viết lại logic suy luận!), ghi kết quả xuống **Delta Lake / Parquet**, đẩy cảnh báo tự động qua Slack/Email khi tỷ lệ tiêu cực vượt ngưỡng 45% trong cửa sổ trượt 15 phút, và lập lịch retrain mô hình hàng tuần bằng **Apache Airflow**.
