# HƯỚNG DẪN KỸ THUẬT PYSPARK & 15 CÂU HỎI PHẢN BIỆN BẢO VỆ (Q&A)

Tài liệu này giúp cả 4 thành viên nhóm (kể cả các bạn không chuyên sâu lập trình) nắm vững ý nghĩa từng API PySpark trong các tệp code và tự tin trả lời mọi câu hỏi vặn vẹo của giảng viên hội đồng bảo vệ FSB.

---

## PHẦN 1: GIẢI THÍCH TỪNG MODULE & API PYSPARK ĐÃ SỬ DỤNG

### 1. Khởi tạo và Đọc dữ liệu (`SparkSession` & `StructType`)
- `SparkSession.builder.master("local[*]").appName(...).getOrCreate()`: Điểm vào thống nhất cho Spark SQL, DataFrame và MLlib. Tham số `local[*]` dùng toàn bộ luồng CPU trên máy. Khi chạy trên cụm, đặt `SPARK_MASTER=yarn` và `REVIEWS_PATH=hdfs:///...`; code xử lý không đổi. Nhóm đã chạy phần EDA theo cách này trên một node.
- `StructType([...])` khai báo tên và kiểu của từng cột. So với `inferSchema=True`, Spark không phải đọc file thêm một lượt để đoán kiểu và không đoán sai.
- `.cache()`: Lưu DataFrame trong bộ nhớ RAM sau lần hành động đầu tiên (`count()`), giúp các vòng lặp huấn luyện MLlib và Cross-Validation phía sau đọc trực tiếp từ RAM thay vì đọc lại CSV từ ổ đĩa.

### 2. Xử lý phân tán cấp thấp với PySpark RDD (`01_eda_kaggle.py`)
- `.rdd`: Chuyển DataFrame sang RDD các bản ghi `Row` để thao tác phân tán linh hoạt trên văn bản.
- `.filter(lambda row: row[0] == 1)`: Biến đổi lười (*lazy transformation*) chỉ giữ lại các đánh giá tích cực (hoặc tiêu cực).
- `.flatMap(lambda row: tokenize_clean(row[1]))`: Khác với `map` (1 vào → 1 ra), `flatMap` tách 1 bình luận thành nhiều từ rồi làm phẳng thành một luồng token duy nhất.
- `.map(lambda w: (w, 1))` → `.reduceByKey(lambda a, b: a + b)`: Biến đổi thành Pair RDD `(key, value)` và cộng dồn tần suất theo khóa. **Lưu ý ghi điểm:** `reduceByKey` tốt hơn `groupByKey` vì Spark tự động cộng gộp cục bộ (*map-side combine*) trên từng partition trước khi *shuffle* qua mạng!
- `.sortBy(lambda kv: kv[1], ascending=False).take(15)`: Hành động (*action*) kích hoạt toàn bộ DAG và chỉ kéo đúng 15 kết quả top về Driver (tránh dùng `.collect()` trên dữ liệu lớn vì dễ tràn RAM Driver).

### 3. Phân tích với DataFrame & Spark SQL (`01_eda_kaggle.py`)
- `df.createOrReplaceTempView("reviews")` đăng ký DataFrame thành bảng tạm, sau đó 5 truy vấn `spark.sql(...)` tổng hợp theo nhãn, danh mục, division, nhóm tuổi và từ phủ định.
- `.toPandas()`: Chỉ gọi **sau khi** đã `GROUP BY` tổng hợp xuống còn 2–24 dòng; tuyệt đối không gọi `.toPandas()` trực tiếp trên bảng gốc hàng triệu dòng (đúng khuyến cáo trong bài giảng *Introduction to PySpark DataFrames Ch. 3*).

### 4. Chuỗi Feature Engineering & Watertight Pipeline (`02_train_evaluate_pipeline.py`)
- `df.drop("rating", "recommended_ind")`: Loại bỏ số sao (1–5) để chống **Target Leakage** vì số sao gần như quyết định trực tiếp nhãn cảm xúc và không tồn tại trên văn bản tự do ngoài thực tế.
- `F.regexp_replace(...)`: Làm sạch ký tự đặc biệt bằng biểu thức chính quy, giữ lại dấu nháy đơn `'` để không làm vỡ các từ phủ định viết tắt như `don't`, `didn't`, `couldn't`.
- `Tokenizer`: Tách chuỗi văn bản đã làm sạch theo khoảng trắng thành mảng token.
- `StopWordsRemover(stopWords=custom_stops)`: Lọc từ dừng tiếng Anh mặc định nhưng **giữ lại 20 từ phủ định** (*not, no, didn't, couldn't...*). Nếu dùng mặc định, câu *"not good"* bị rút gọn thành *"good"* làm sai lệch hoàn toàn cảm xúc!
- `NGram(n=2)` + `SQLTransformer`: tạo cụm hai từ (*not worth*) rồi ghép với unigram thành một mảng.
- `HashingTF(numFeatures=16384)`: Chuyển mảng từ thành `SparseVector` 16.384 chiều bằng hàm băm *MurmurHash3*. Ưu điểm Big Data: không cần xây dựng bảng từ điển toàn cục (*global vocabulary*) tốn bộ nhớ khi dữ liệu lên tới hàng chục triệu văn bản; nhược điểm: có thể xảy ra va chạm băm (*hash collision*).
- `IDF(minDocFreq=5)`: Là một `Estimator` (cần `.fit()` trên tập Train), nhân trọng số Nghịch đảo Tần suất Văn bản để giảm ảnh hưởng các từ xuất hiện tràn lan và loại từ nhiễu hiếm (<5 văn bản).
- `StringIndexer` + `OneHotEncoder`: Chuyển biến phân loại (`product_category`, `division_name`) thành chỉ số rồi sang vector nhị phân thưa.
- `Bucketizer(splits=[0, 20, 35, 50, inf])`: Rời rạc hóa biến liên tục `review_word_count` thành 4 nhóm độ dài (ngắn, trung bình, dài, rất dài).
- `VectorAssembler`: Gom tất cả cột đặc trưng văn bản (16.384 chiều) + metadata thành một cột vector duy nhất tên `features` cho MLlib.
- `Pipeline(stages=[...])`: đóng gói 13 stage thành một đối tượng. `.fit(train_df)` chỉ học từ Train; `PipelineModel.load(...)` nạp lại đúng các bước đó khi suy luận.
- `weightCol="class_weight"`: mỗi review Negative có trọng số 4,14, mỗi review Positive 0,57, để hai lớp đóng góp ngang nhau khi huấn luyện.

### 5. Huấn luyện, Regularization & Đánh giá (`02_train_evaluate_pipeline.py`)
- `LogisticRegression(regParam, elasticNetParam)`: Hỗ trợ đầy đủ điều chuẩn **Ridge L2** (`elasticNetParam=0.0`), **ElasticNet** (`0.5`) và **Lasso L1** (`1.0`).
- `CrossValidator(numFolds=3)` + `ParamGridBuilder`: 8 cấu hình × 3 fold = 24 lượt fit. Estimator là cả `Pipeline`, nên IDF được fit lại trong từng fold. Cấu hình có F1 Negative trung bình cao nhất được fit lại trên toàn tập Train.
- `MulticlassClassificationEvaluator(metricName="fMeasureByLabel", metricLabel=0.0)`: tính F1 của riêng lớp Negative, dùng để chọn mô hình.
- `BinaryClassificationEvaluator`: tính ROC-AUC từ cột xác suất. Không dùng `rawPrediction` của `DecisionTreeClassifier`, vì cột đó là số đếm chưa chuẩn hóa ở nút lá và cho AUC sai.

---

## PHẦN 2: 15 CÂU HỎI PHẢN BIỆN THƯỜNG GẶP & CÂU TRẢ LỜI MẪU (DEFENSE Q&A)

### Câu 1: Dữ liệu chỉ khoảng 20 nghìn review, tại sao dùng Spark thay vì `scikit-learn` hay MapReduce?
**Trả lời:** Với cỡ dữ liệu này, `scikit-learn` vẫn chạy được và có thể nhanh hơn. Mục tiêu của đồ án là quy trình mở rộng được: cùng code chạy từ `local[*]` sang YARN và đọc từ HDFS. So với MapReduce, Spark giữ dữ liệu trung gian trong RAM, nên hợp với Logistic Regression và cross-validation, vốn đọc lại dữ liệu nhiều lần.

### Câu 2: Tại sao nhóm lại loại bỏ cột `rating` (số sao) khỏi đặc trưng đầu vào của mô hình?
**Trả lời:** Vì `rating` gây ra **Target Leakage (rò rỉ nhãn)** nghiêm trọng — số sao 4–5 gần như đồng nghĩa với Positive và 1–2 đồng nghĩa với Negative. Nếu đưa `rating` vào, mô hình chỉ cần nhìn vào số sao mà không học hiểu văn bản. Trong thực tế (bình luận Facebook, chat CSKH, email khiếu nại), doanh nghiệp không hề có số sao đi kèm. Bỏ `rating` buộc mô hình học đúng từ ngôn ngữ và metadata hợp lệ.

### Câu 3: Nhóm phòng chống Data Leakage như thế nào?
**Trả lời:** Có bốn lớp. (1) Bỏ `rating` và `recommended_ind`. (2) Chia 15.852 train / 3.967 test trước khi fit bất kỳ thứ gì. (3) `CrossValidator` nhận cả Pipeline, nên IDF không thấy fold đang dùng để đánh giá. (4) Mọi lựa chọn dựa trên CV của tập train; tập test chỉ dùng để báo cáo. Nhóm chia theo hash của `review_id` thay cho `randomSplit`, vì kết quả `randomSplit` phụ thuộc cách dữ liệu được phân partition.

### Câu 4: Tại sao không dùng danh sách stopword mặc định của `StopWordsRemover`?
**Trả lời:** Danh sách mặc định xóa cả từ phủ định như `not`, `no`, `didn't`. Trong dataset này, 75,6% review tiêu cực có từ phủ định, so với 51,0% ở review tích cực, nên xóa chúng là mất tín hiệu. Nhóm giữ lại 20 từ, và nhờ vậy bigram như *not worth* mới tồn tại.

### Câu 5: `HashingTF` khác `CountVectorizer` thế nào? Tại sao chọn `HashingTF` 16.384 chiều?
**Trả lời:** `CountVectorizer` phải quét dữ liệu để xây từ điển, đổi lại không va chạm và tra ngược được từ. `HashingTF` băm thẳng từ sang chỉ số nên không cần từ điển, nhưng hai từ có thể rơi vào cùng ô. Tập train có khoảng 13 nghìn từ khác nhau; với 1.024 ô, trung bình khoảng 13 từ chung một ô. Khi thêm khoảng 163 nghìn bigram, nhóm tăng lên 16.384 ô để mật độ va chạm không tăng (khoảng 11 cụm mỗi ô). Va chạm vẫn còn, nhưng cách này cho F1 Negative cao nhất trong các cấu hình đã thử.

**Nếu bị hỏi thêm: bigram đóng góp bao nhiêu?** Giữ nguyên 16.384 chiều, trọng số lớp, λ = 0,05 và α = 0,1, rồi so sánh có và không có bigram:

| 16.384 chiều | F1 Negative (CV) | F1 Negative (test) | Recall Negative | Báo động nhầm |
|---|---:|---:|---:|---:|
| Chỉ unigram | 0,732 | 0,709 | 91,4% | 301 |
| Unigram + bigram | 0,743 | 0,734 | 89,0% | 243 |

Bigram giúp giảm 58 báo động nhầm, đổi lại bỏ sót thêm 11 review tiêu cực (39 → 50). Phần tăng lớn hơn đến từ số chiều: chỉ dùng unigram, tăng từ 1.024 lên 16.384 ô đưa F1 khi CV từ 0,644 lên 0,732. Đây là thí nghiệm bổ sung sau khi đã chọn mô hình, không dùng để chọn cấu hình.

### Câu 6: Tại sao Logistic Regression tốt hơn các mô hình cây?
**Trả lời:** Trong TF-IDF thưa, cảm xúc đến từ nhiều từ, mỗi từ góp một ít. Logistic Regression cộng tất cả đóng góp đó; cây chỉ xét một từ ở mỗi nút. F1 Negative của LR là 0,7339, Random Forest 0,5246, GBT 0,4731. Nhóm chỉ tinh chỉnh LR, nên các mô hình cây có thể còn cải thiện được.

### Câu 7: Accuracy 92,6% có tốt không?
**Trả lời:** Accuracy không phải thước đo chính ở đây. Luôn đoán Positive đã đạt 88,6% mà không bắt được review tiêu cực nào. Vì vậy nhóm nhìn vào lớp Negative: recall 89,0%, precision 62,4%, F1 0,7339.

### Câu 8: Kết quả cross-validation giữa Ridge và ElasticNet nói lên điều gì?
**Trả lời:** Cấu hình tốt nhất là λ = 0,05, α = 0,1 với F1 Negative 0,7429; Ridge tốt nhất đạt 0,6858. Phần L1 đưa trọng số của nhiều từ nhiễu về 0. Khi λ tăng lên 0,3 thì ElasticNet phạt quá mạnh và F1 tụt còn 0,6043.

### Câu 9: Mô hình có bị overfitting không?
**Trả lời:** F1 Negative là 0,7429 khi CV và 0,7339 trên test. Hai số gần nhau nên chưa thấy overfitting rõ. Bản không điều chuẩn (λ = 0) thì chỉ đạt 0,6164 trên test.

### Câu 10: Benchmark partition cho thấy điều gì?
**Trả lời:** Thời gian fit giảm từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64×, nhưng 8 partition lại mất 7,8s. Dữ liệu nhỏ nên chi phí điều phối thêm task vượt phần tiết kiệm được. Số liệu là trung vị của 3 lần đo trên một máy.

### Câu 11: Thí nghiệm tăng dữ liệu chứng minh điều gì?
**Trả lời:** Khi dữ liệu tăng 8 lần (19.819 → 158.552 dòng, nhân bản) thì thời gian fit tăng 3,0 lần (8,0s → 24,4s). Thời gian tăng chậm hơn dữ liệu vì mỗi job có chi phí cố định. Tuy vậy, dữ liệu được nhân bản và chỉ có một máy, nên chưa thể kết luận về khả năng mở rộng trên cụm.

### Câu 12: Mô hình còn sai ở đâu?
**Trả lời:** Trong 454 review tiêu cực có 50 bị bỏ sót, thường là review khen nhiều rồi mới chê, như `WCR-09208`. Ngoài ra 243 trong 647 cảnh báo là nhầm; một phần là review kể lỗi thật nhưng khách vẫn cho 4–5 sao, như `WCR-07848`. Muốn bắt được sắc thái này cần mô hình hiểu ngữ cảnh như BERT.

### Câu 13: Tại sao nhóm vẫn dùng `RDD` ở bước 1 trong khi Spark khuyến khích dùng `DataFrame`?
**Trả lời:** Nhóm cố ý kết hợp cả hai để bám sát toàn bộ giáo trình và tận dụng đúng thế mạnh: `RDD` (`flatMap -> reduceByKey`) rất trực quan cho các phép biến đổi văn bản tự do cấp thấp (word-count phân tán), còn `DataFrame/Spark SQL` tận dụng *Catalyst Optimizer* và *Tungsten* để chạy truy vấn tổng hợp và Pipeline MLlib nhanh, tối ưu bộ nhớ hơn.

### Câu 14: Nếu doanh nghiệp cần phân tích bình luận tiếng Việt có dấu (như Shopee, Tiki), hệ thống cần thay đổi những gì?
**Trả lời:** Khung Pipeline giữ nguyên nhưng phải huấn luyện lại trên dữ liệu tiếng Việt, và thay 2 thành phần ở tầng NLP: (1) Thay `Tokenizer` bằng bộ tách từ tiếng Việt (`underthesea` hoặc `pyvi` bọc trong Spark UDF / Pandas UDF) để tách đúng từ ghép như `không_tốt`, `giao_hàng`; (2) Thay danh sách stopword sang tiếng Việt (vẫn giữ nguyên nguyên tắc bảo toàn từ phủ định `không`, `chẳng`, `chưa`, `đừng`). Nếu cần hiểu sâu tiếng lóng/mỉa mai, tích hợp **PhoBERT** chạy phân tán qua `mapInPandas`.

### Câu 15: Để đưa hệ thống này lên môi trường sản xuất (Production) xử lý triệu đánh giá/ngày, kiến trúc sẽ nâng cấp ra sao?
**Trả lời:** Thay nguồn CSV tĩnh bằng **Apache Kafka** nhận luồng đánh giá theo thời gian thực, dùng **Spark Structured Streaming** nạp chính đối tượng `PipelineModel` đã lưu (không phải viết lại logic suy luận!), ghi kết quả xuống **Delta Lake / Parquet**, gửi cảnh báo khi tỷ lệ tiêu cực vượt ngưỡng trong một cửa sổ thời gian, và lập lịch retrain mô hình hàng tuần bằng **Apache Airflow**.
