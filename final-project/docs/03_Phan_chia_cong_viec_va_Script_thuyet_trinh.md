# PHÂN CHIA CÔNG VIỆC NHÓM & KỊCH BẢN THUYẾT TRÌNH BẢO VỆ CUỐI KHÓA

**Môn học:** Big Data (FSB)  
**Đề tài:** Sentiment Analysis with Apache Spark (PySpark)  
**Tổng thời lượng bảo vệ dự kiến:** **16 – 18 phút** (13–15 phút trình bày 15 slide + 3 phút Live Demo trực tiếp; chưa kể phần Q&A với hội đồng).

---

## PHẦN 1: PHÂN CHIA CÔNG VIỆC ĐỒNG ĐỀU CHO 4 THÀNH VIÊN

| Thành viên | Email FSB | Nhiệm vụ Xây dựng Đồ án (Offline) | Phụ trách Slide Bảo vệ | Thời lượng nói |
|---|---|---|---|---|
| **1. Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Nghiên cứu bối cảnh thương mại điện tử, Big Data 4Vs, so sánh Hadoop MapReduce vs Apache Spark, tổng hợp bản đồ liên kết 14 tài liệu giáo trình | **Slide 7, 8, 13** (Kiến trúc, Pipeline Anti-Leakage & **Live Demo 3 phút**) | ~5,5 phút (gồm Demo) |
| **2. Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Kiểm định thiết kế bộ dữ liệu 25k đánh giá, viết & chạy phân tích EDA bằng PySpark RDD & Spark SQL (`01_eda_rdd_sql.py`), phân tích insight danh mục & mùa vụ | **Slide 4, 5, 6** (Dữ liệu, EDA Spark SQL & RDD WordCount) | ~3,5 phút |
| **3. Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Thiết kế Kiến trúc hệ thống, lập trình Watertight `pyspark.ml.Pipeline` (11 stages, chống Data Leakage, giữ từ phủ định), lưu model & thực hiện **Live Demo** (`03_predict_live_demo.py`) | **Slide 1, 2, 3** (Mở đầu, Bài toán & Nền tảng Spark) | ~3,5 phút |
| **4. Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | Đánh giá đối chứng 4 mô hình MLlib, 3-fold Cross-Validation (Ridge/ElasticNet/Lasso), Phân tích lỗi (Error Analysis), Scalability Benchmark & Tổng kết hướng phát triển | **Slide 9, 10, 11, 12, 14, 15** (Mô hình, ROC/CM, Lỗi, Scalability, Hạn chế & Kết luận) | ~4,5 phút |

### Bảng Mốc Tiến độ Nhóm (Project Milestones)

| Giai đoạn | Nội dung công việc | Người chủ trì | Đầu ra kiểm chứng |
|---|---|---|---|
| **Mốc 1** | Chốt đề tài, đối chiếu giáo trình, thiết kế schema & sinh tập dữ liệu 25.000 dòng | Trọng + Vũ | `data/ecommerce_reviews_25k.csv` |
| **Mốc 2** | Chạy EDA phân tán với PySpark RDD & Spark SQL, xuất biểu đồ `fig1`, `fig2` | Vũ | `01_eda_rdd_sql.py`, `eda_summary.json` |
| **Mốc 3** | Xây dựng Watertight Pipeline 11 stage, so sánh 4 mô hình, 3-fold CV, Error Analysis & Scalability | Hoà + Sơn | `02_train_evaluate_pipeline.py`, `fig3..5`, `models/` |
| **Mốc 4** | Xây dựng Live Demo (`03_predict_live_demo.py`), hoàn thiện Báo cáo, Q&A & Slide `.pptx`, chạy thử ghép thoại 4 người | Cả nhóm (Hoà điều phối Demo) | Bộ ZIP hoàn chỉnh sẵn sàng bảo vệ |

---

## PHẦN 2: KỊCH BẢN THUYẾT TRÌNH CHI TIẾT THEO TỪNG SLIDE (16 – 18 PHÚT)

### PHẦN A — PHẠM NGỌC HOÀ (Slide 1 – 3 | ~3,5 phút)

#### Slide 1 — Trang bìa (0:00 – 0:30)
> *"Em xin kính chào thầy và toàn thể các anh chị học viên lớp Big Data FSB. Hôm nay nhóm em gồm 4 thành viên: em là Phạm Ngọc Hoà, cùng các anh Nguyễn Văn Vũ, Nguyễn Công Trọng và Dương Long Sơn xin trình bày đồ án cuối khóa với chủ đề: **Xây dựng Hệ thống Phân tích Cảm xúc Khách hàng Thương mại Điện tử Phân tán với Apache Spark (PySpark)**."*

#### Slide 2 — Bài toán & Động lực Kinh doanh (0:30 – 2:00)
> *"Như chúng ta đã học ngay từ buổi đầu môn Big Data, mỗi phút trên Internet tạo ra hàng trăm nghìn lượt đánh giá sản phẩm. Bài toán phân tích cảm xúc trong thương mại điện tử hội tụ đủ 4 chữ V: **Volume** hàng triệu bình luận tích lũy; **Variety** kết hợp cả văn bản phi cấu trúc lẫn dữ liệu có cấu trúc như danh mục, trạng thái mua hàng; **Velocity** tăng vọt hơn 2 lần vào mùa cao điểm Quý 4; và **Veracity** đầy nhiễu ngôn ngữ như câu phủ định, tương phản hay mỉa mai.*  
> *Nếu dùng công cụ đơn máy như `pandas` hay `scikit-learn`, bộ nhớ RAM sẽ nhanh chóng quá tải. Mục tiêu của nhóm là xây dựng một hệ thống trọn gói trên Apache Spark vừa phân tích khám phá phân tán, vừa dự báo cảm xúc chính xác, chống rò rỉ dữ liệu và sẵn sàng cảnh báo đột biến tiêu cực theo thời gian thực."*

#### Slide 3 — Nền tảng Lý thuyết: Hadoop MapReduce vs Spark & Liên kết Giáo trình (2:00 – 3:30)
> *"Vì sao nhóm chọn Apache Spark thay vì Hadoop MapReduce? Như bảng so sánh trên slide, MapReduce ghi đĩa HDFS sau mỗi pha Map và Reduce nên rất chậm khi chạy các thuật toán Machine Learning lặp đi lặp lại nhiều vòng như Logistic Regression hay Cross-Validation. Spark khắc phục hoàn toàn bằng xử lý trong bộ nhớ RAM qua đồ thị DAG và Lazy Evaluation, nhanh hơn từ 10 đến 100 lần.*  
> *Đặc biệt, đồ án của nhóm kết nối chặt chẽ toàn bộ 4 khối kiến thức cốt lõi trong giáo trình môn học: từ PySpark RDD, DataFrame/Spark SQL, Data Preparation & TF-IDF, One-Hot Encoding & Regularization, cho đến Watertight Pipeline, Cross-Validation và Ensemble Learning. Sau đây em xin mời anh **Nguyễn Văn Vũ** trình bày phần Dữ liệu và Khám phá phân tán bằng RDD và Spark SQL."*

---

### PHẦN B — NGUYỄN VĂN VŨ (Slide 4 – 6 | ~3,5 phút)

#### Slide 4 — Thiết kế Bộ dữ liệu & Chống Rò rỉ Dữ liệu (3:30 – 4:40)
> *"Cảm ơn Hoà. Để kiểm thử trọn vẹn sự kết hợp giữa văn bản phi cấu trúc và metadata có cấu trúc, đồng thời đảm bảo chạy tái lập 100% offline, nhóm xây dựng bộ dữ liệu benchmark gồm **25.000 đánh giá thương mại điện tử** (6,14 MB) trên 6 danh mục sản phẩm trong 2 năm 2024–2025.*  
> *Nhóm khai báo lược đồ `StructType` tường minh khi nạp vào Spark. Điểm thiết kế then chốt là chúng em mô phỏng đầy đủ các ca NLP khó (câu tương phản, phủ định, mỉa mai cùng ~4% nhiễu nhãn tự nhiên) và **loại bỏ hoàn toàn cột `rating` (số sao)** khỏi tập đặc trưng huấn luyện để ngăn chặn tuyệt đối hiện tượng Target Leakage."*

#### Slide 5 — Khám phá Dữ liệu với Spark SQL (`fig1`) (4:40 – 6:00)
> *"Nhóm đăng ký bảng tạm `reviews` và chạy 4 truy vấn Spark SQL, tổng hợp thành dashboard 4 biểu đồ trên slide:*  
> *- Thứ nhất, phân bố nhãn có độ mất cân bằng nhẹ thực tế: **58,72% Tích cực** (14.679) và **41,28% Tiêu cực** (10.321).*  
> *- Thứ hai, theo danh mục: **Books & Media** hài lòng nhất (67,3%), trong khi **Fashion & Apparel (53,6%)** và **Electronics (56,2%)** có tỷ lệ phàn nàn cao nhất — đây chính là hai danh mục cần ưu tiên giám sát.*  
> *- Thứ ba, biểu đồ xu hướng 24 tháng cho thấy đỉnh mùa vụ Quý 4 rất rõ, đạt **1.951 đánh giá vào tháng 12/2025**.*  
> *- Thứ tư, nhóm **Verified Purchase** có tỷ lệ tích cực **60,0%**, cao hơn nhóm chưa xác minh (**53,0%**) tới 7 điểm phần trăm — chứng minh đây là đặc trưng metadata có giá trị dự báo cao."*

#### Slide 6 — Phân tích Tần suất Từ Phân tán bằng PySpark RDD (`fig2`) (6:00 – 7:00)
> *"Song song với Spark SQL, nhóm ứng dụng chuỗi biến đổi PySpark RDD (`filter -> flatMap -> map -> reduceByKey -> sortBy`) để đếm từ phân tán trên 25.000 bình luận trong khoảng **1,62 giây**.*  
> *Trên biểu đồ bên phải có một phát hiện NLP rất thú vị: bên cạnh các từ tiêu cực rõ ràng như `frustrating` (2.291) hay `refund` (1.465), từ **`good` xuất hiện tới 1.574 lần trong các đánh giá tiêu cực** (do các cụm *'not good'* hay *'good ratings'*). Phát hiện này trực tiếp dẫn tới quyết định kỹ thuật giữ lại từ phủ định trong bước tiền xử lý. Xin mời anh **Nguyễn Công Trọng** trình bày Kiến trúc hệ thống và Pipeline MLlib."*

---

### PHẦN C — NGUYỄN CÔNG TRỌNG (Slide 7, 8 & Live Demo Slide 13 | ~5,5 phút)

#### Slide 7 — Kiến trúc Hệ thống Tổng thể (7:00 – 8:15)
> *"Cảm ơn Vũ. Em là Trọng. Trên slide là kiến trúc end-to-end mà nhóm triển khai trên **Apache Spark 3.5.5**. Từ dữ liệu CSV đầu vào, `SparkSession` định nghĩa schema tường minh, loại bỏ `rating`, rồi rẽ làm ba luồng: luồng EDA bằng RDD & Spark SQL, luồng huấn luyện MLlib tách Train/Test 80/20 (`20.125` Train / `4.875` Test) trước khi đi vào **Watertight Pipeline 11 stage**, tối ưu bằng 3-fold CrossValidator, lưu thành `PipelineModel` hoàn chỉnh để phục vụ trực tiếp cho tầng suy luận Live Demo và giám sát micro-batch."*

#### Slide 8 — Chi tiết Watertight Pipeline 11 Giai đoạn & Chống Data Leakage (8:15 – 9:30)
> *"Bám sát bài giảng *Pipeline* và *One-Hot Encoding*, nhóm kết hợp hai nhánh đặc trưng trong cùng một `Pipeline`:*  
> *- **Nhánh văn bản NLP:** Làm sạch bằng `regexp_replace` → `Tokenizer` → **`StopWordsRemover` tùy biến giữ lại 26 từ phủ định** (*not, no, never, didn't...*) → `HashingTF(1024)` → `IDF(minDocFreq=5)`.*  
> *- **Nhánh Metadata có cấu trúc:** `StringIndexer` + `OneHotEncoder` cho danh mục và trạng thái xác minh mua hàng (tránh thứ tự giả), `Bucketizer` chia độ dài bình luận thành 4 nhóm, rồi gom tất cả cùng `helpful_votes` và số dấu chấm than qua `VectorAssembler`.*  
> *Toàn bộ 11 stage chỉ được `.fit()` trên tập Train, đảm bảo không rò rỉ một chút thông tin nào từ tập Test. Tiếp theo, xin mời anh **Dương Long Sơn** trình bày kết quả đối chứng 4 mô hình, Cross-Validation và Scalability Benchmark, sau đó em sẽ quay lại chạy Live Demo trực tiếp."*

---

### PHẦN D — DƯƠNG LONG SƠN (Slide 9, 10, 11, 12 | ~3,5 phút)

#### Slide 9 — So sánh 4 Mô hình PySpark MLlib (`fig3`) (9:30 – 10:35)
> *"Cảm ơn Trọng. Nhóm đối chứng công bằng 4 thuật toán MLlib trên cùng tập kiểm thử 4.875 dòng:*  
> *- **Tuned Logistic Regression (CV — Lasso)** dẫn đầu toàn diện với **ROC-AUC 0,9609**, **Accuracy 96,02%**, **Weighted F1 96,03%**, huấn luyện trọn 11 stage chỉ mất **3,41 giây**.*  
> *- **Gradient-Boosted Trees (GBT)** đứng thứ hai với AUC **0,9580** và F1 **95,88%**, nhưng tốn **7,30 giây** (chậm hơn 2,7 lần).*  
> *- **Random Forest** đạt AUC **0,9556** (F1 91,78%), cải thiện rõ rệt so với **Decision Tree** đơn lẻ (**AUC 0,9006**), xác nhận sức mạnh của Ensemble Learning đúng như giáo trình. Tuy nhiên trên không gian TF-IDF thưa 1.024 chiều, mô hình tuyến tính Logistic Regression vẫn vượt trội cả về độ chính xác lẫn tốc độ."*

#### Slide 10 — Tối ưu Regularization với 3-Fold CrossValidator & ROC / Confusion Matrix (`fig4`) (10:35 – 11:35)
> *"Trên biểu đồ bên trái là đường cong ROC của cả 5 cấu hình, cho thấy Tuned LR và GBT ôm sát góc trên bên trái. Bên phải là Ma trận nhầm lẫn của Tuned LR trên 4.875 mẫu test: dự đoán đúng **4.681 mẫu** (TP = 2.764, TN = 1.917), chỉ sai **194 mẫu** (76 FP và 118 FN).*  
> *Với 3-fold CrossValidator trên lưới 9 cấu hình (27 lượt fit trong 28,27 giây), **Lasso L1 (`regParam=0.001, elasticNetParam=1.0`)** đạt CV AUC cao nhất **0,9633** nhờ triệt tiêu trọng số các bucket nhiễu; còn khi phạt quá mạnh (`0.1`), Lasso giảm xuống 0,9352 trong khi Ridge L2 giữ vững 0,9627."*

#### Slide 11 — Phân tích Lỗi (Error Analysis) & Insight Nghiệp vụ (11:35 – 12:20)
> *"Nhóm không chỉ nhìn vào con số tổng mà kiểm tra trực tiếp 194 ca dự đoán sai. Phát hiện đáng chú ý là phần lớn ca sai độ tin cậy cao — như mã `REV-18238` (văn bản khen hết lời nhưng nhãn gốc là 0) hay `REV-12345` (chê thậm tệ nhưng nhãn gốc là 1) — phản ánh đúng ~4% nhiễu nhãn thực tế khi khách hàng bấm nhầm sao. Điều này khẳng định mô hình đã tiệm cận giới hạn tối ưu Bayes của dữ liệu (~96%)."*

#### Slide 12 — Đánh giá Khả năng Mở rộng Big Data Scalability (`fig5`) (12:20 – 13:15)
> *"Để chứng minh đúng bản chất Big Data, nhóm thực hiện hai thí nghiệm Scalability trên Spark:*  
> *- **Biểu đồ giữa (Partition Scaling trên 25k dòng):** Tăng từ 1 lên **4 partitions** giúp giảm thời gian fit từ **3,39s xuống 1,61s (tăng tốc 2,11×)**; tăng tiếp lên 8 partitions lại chậm lên **2,13s** do chi phí lập lịch task vượt quá lợi ích khi mỗi mảnh dữ liệu quá nhỏ (~768 KB).*  
> *- **Biểu đồ phải (Volume Scaling 10k → 100k dòng):** Khi dữ liệu tăng **10 lần**, thời gian fit chỉ tăng **1,75 lần** (1,86s → 3,25s), đẩy thông lượng tăng **5,7 lần** lên **30.799 đánh giá/giây**. Sau đây em xin mời anh **Nguyễn Công Trọng** chạy **Live Demo** trực tiếp trên terminal."*

---

### PHẦN E — NGUYỄN CÔNG TRỌNG: LIVE DEMO TRỰC TIẾP (Slide 13 | ~3,0 phút)

#### Slide 13 — Live Demo (`python code/03_predict_live_demo.py`) (13:15 – 16:15)
> *(Trọng chuyển sang cửa sổ Terminal và chạy `python code/03_predict_live_demo.py`)*  
> *"Thưa thầy, trên màn hình em đang chạy trực tiếp script `03_predict_live_demo.py` trên Apache Spark thật. Như thầy thấy, mô hình `PipelineModel` 11 stage đã lưu sẵn được nạp trong khoảng **5 giây** mà không cần huấn luyện lại.*  
> *- Ở **Demo 1**, hệ thống suy luận 8 bình luận khó trong chưa đầy **1 giây**: mô hình xử lý đúng 7/8 ca, bao gồm câu phủ định kép **'Not bad at all!'** (Positive 90,3%), câu phủ định **'Not worth the price'** (Negative 95,3%), câu tương phản **'liked the design... however broke'** (Negative 90,2%) và cả câu mỉa mai **'Looks amazing on my shelf because it refuses to work'** (Negative 90,5%). Đặc biệt em cũng xin chỉ ra ca `DEMO-02` bị phân vân 55,5% do từ mới `leaked` chưa gặp và va chạm băm của `HashingTF(1024)` — đây là minh họa rất thực tế cho giới hạn kỹ thuật mà nhóm sẽ nêu ở slide tiếp theo.*  
> *- Ở **Demo 2**, hệ thống mô phỏng 5 micro-batch (200 đánh giá/batch) chạy trong chỉ **280–640 mili-giây/batch**, và tự động bật cờ cảnh báo **`ALERT: HIGH NEGATIVE SPIKE!`** cho **Electronics (52% tiêu cực)** và **Fashion & Apparel (47% tiêu cực)**. Em xin mời anh **Dương Long Sơn** chốt lại phần Hạn chế, Hướng phát triển và Kết luận."*

---

### PHẦN F — DƯƠNG LONG SƠN: KẾT LUẬN & Q&A (Slide 14 – 15 | ~1,5 phút)

#### Slide 14 — Hạn chế & Hướng Phát triển Tương lai (16:15 – 17:10)
> *"Cảm ơn phần demo rất trực quan của Trọng. Nhóm nhìn nhận thẳng thắn 3 hạn chế: biểu diễn Unigram `HashingTF(1024)` có thể gặp va chạm băm/OOV; bài toán mới dừng ở phân loại nhị phân chưa tách khía cạnh (ABSA); và mới chạy trên chế độ `local[*]`.*  
> *Hướng mở rộng trong thực tế sản xuất gồm 3 trụ cột: (1) Nâng cấp đặc trưng lên `CountVectorizer` + Bigrams (`NGram(2)`); (2) Kết nối **Apache Kafka → Spark Structured Streaming → Delta Lake**; và (3) Tích hợp **Spark NLP / PhoBERT** qua Pandas UDF để hỗ trợ tiếng Việt và phân tích cảm xúc theo từng khía cạnh sản phẩm."*

#### Slide 15 — Tổng kết, Đóng góp Nhóm & Q&A (17:10 – 17:45)
> *"Tóm lại, đồ án đã hoàn thành trọn vẹn hệ thống Sentiment Analysis phân tán trên Apache Spark 3.5.5, đạt **ROC-AUC 0,9609 / F1 96,03%**, thông lượng **30.799 dòng/giây**, bám sát toàn bộ giáo trình Big Data và có sản phẩm Live Demo chạy thực tế. Nhóm em xin chân thành cảm ơn thầy và lớp đã lắng nghe; nhóm rất mong nhận được câu hỏi và góp ý của thầy ạ!"*
