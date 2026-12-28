# PHÂN CHIA CÔNG VIỆC NHÓM & KỊCH BẢN THUYẾT TRÌNH BẢO VỆ CUỐI KHÓA

**Môn học:** Big Data (FSB)  
**Đề tài:** Sentiment Analysis with Apache Spark (PySpark)  
**Tổng thời lượng bảo vệ dự kiến:** **16 – 18 phút** (13–15 phút trình bày 14 slide + khoảng 3 phút Live Demo trên terminal; chưa kể phần Q&A với hội đồng).

---

## PHẦN 1: PHÂN CHIA CÔNG VIỆC ĐỒNG ĐỀU CHO 4 THÀNH VIÊN

| Thành viên | Email FSB | Nhiệm vụ Xây dựng Đồ án (Offline) | Phụ trách Slide Bảo vệ | Thời lượng nói |
|---|---|---|---|---|
| **1. Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Thiết kế Kiến trúc hệ thống và liên kết Pipeline MLlib với dataset Kaggle, chống Data Leakage, xây dựng Live Demo | **Slide 7, 8** (Kiến trúc, Pipeline Anti-Leakage) và **Live Demo** sau slide 12 | ~5,5 phút (gồm Demo) |
| **2. Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Chuẩn hóa dataset Kaggle Women's E-Commerce Clothing Reviews, viết & chạy EDA bằng PySpark RDD & Spark SQL (`01_eda_kaggle.py`), phân tích insight danh mục & nhóm tuổi | **Slide 4, 5, 6** (Dữ liệu, EDA Spark SQL & RDD WordCount) | ~3,5 phút |
| **3. Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Nghiên cứu bối cảnh thương mại điện tử, Big Data 4Vs, so sánh Hadoop MapReduce vs Apache Spark, tổng hợp bản đồ liên kết 14 tài liệu giáo trình | **Slide 1, 2, 3** (Mở đầu, Bài toán & Nền tảng Spark) | ~3,5 phút |
| **4. Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | Đánh giá đối chứng 4 mô hình MLlib, 3-fold Cross-Validation (Ridge/ElasticNet), Phân tích lỗi (Error Analysis), Scalability Benchmark & Tổng kết hướng phát triển | **Slide 9 – 14** (Mô hình, ROC/CM, Lỗi, Scalability, Hạn chế & Kết luận) | ~4,5 phút |

### Bảng Mốc Tiến độ Nhóm (Project Milestones)

| Giai đoạn | Nội dung công việc | Người chủ trì | Đầu ra kiểm chứng |
|---|---|---|---|
| **Mốc 1** | Tải và chuẩn hóa dataset Kaggle, thiết kế nhãn nhị phân và schema | Trọng + Vũ | `data/womens_clothing_reviews.csv` |
| **Mốc 2** | Chạy EDA phân tán với PySpark RDD & Spark SQL, xuất biểu đồ `fig1`, `fig2` | Vũ | `01_eda_kaggle.py`, `eda_summary.json` |
| **Mốc 3** | Xây dựng Watertight Pipeline 13 stage, so sánh 4 mô hình, 3-fold CV, Error Analysis & Scalability | Trọng + Sơn | `02_train_evaluate_pipeline.py`, `04_scalability_benchmark.py`, `fig3..5`, `models/` |
| **Mốc 4** | Xây dựng Live Demo (`03_predict_live_demo_kaggle.py`), hoàn thiện Báo cáo, Q&A & Slide `.pptx`, chạy thử ghép thoại 4 người | Cả nhóm (Trọng điều phối Demo) | Bộ ZIP hoàn chỉnh sẵn sàng bảo vệ |

---

## PHẦN 2: KỊCH BẢN THUYẾT TRÌNH CHI TIẾT THEO TỪNG SLIDE (16 – 18 PHÚT)

### PHẦN A — PHẠM NGỌC HOÀ (Slide 1 – 3 | ~3,5 phút)

#### Slide 1 — Trang bìa (0:00 – 0:30)
> *"Em xin kính chào thầy và toàn thể các anh chị học viên lớp Big Data FSB. Hôm nay nhóm em gồm 4 thành viên: em là Phạm Ngọc Hoà, cùng các anh Nguyễn Văn Vũ, Nguyễn Công Trọng và Dương Long Sơn xin trình bày đồ án cuối khóa với chủ đề: **Xây dựng Hệ thống Phân tích Cảm xúc Khách hàng Thương mại Điện tử Phân tán với Apache Spark (PySpark)**."*

#### Slide 2 — Bài toán & Động lực (0:30 – 2:00)
> *"Bình luận sản phẩm có đủ 4 chữ V. Volume: các sàn lớn có hàng triệu bình luận. Variety: vừa có văn bản tự do, vừa có dữ liệu bảng như danh mục, tuổi. Velocity: đánh giá mới đến liên tục. Veracity: có câu phủ định, câu vừa khen vừa chê, và số sao không khớp lời viết.*  
> *Doanh nghiệp cần biết sớm khách nào không hài lòng. Vì vậy mục tiêu chính của nhóm là phát hiện review tiêu cực, dù chúng chỉ chiếm khoảng 12% dữ liệu. Dataset của nhóm còn nhỏ; nhóm dùng Spark để xây dựng một quy trình có thể chuyển lên cụm."*

#### Slide 3 — MapReduce và Spark (2:00 – 3:30)
> *"MapReduce ghi kết quả trung gian xuống đĩa sau mỗi bước. Thuật toán cần 10 vòng lặp sẽ đọc ghi đĩa 10 lần. Spark giữ dữ liệu trong RAM giữa các bước, nên hợp với Logistic Regression và cross-validation. Theo giáo trình, Spark có thể nhanh hơn tới 100 lần.*  
> *Đồ án đi qua 4 khối của môn học: Spark Core, RDD, DataFrame và Spark SQL, rồi pyspark.ml. Em xin mời anh Nguyễn Văn Vũ trình bày phần dữ liệu."*

---

### PHẦN B — NGUYỄN VĂN VŨ (Slide 4 – 6 | ~3,5 phút)

#### Slide 4 — Bộ dữ liệu & Chống rò rỉ (3:30 – 4:40)
> *"Nhóm dùng dataset Women's E-Commerce Clothing Reviews trên Kaggle, có 22.642 review có nội dung. Review 4–5 sao là tích cực, 1–2 sao là tiêu cực. 2.823 review 3 sao không dùng để huấn luyện, còn lại 19.819 review.*  
> *Nhãn được tạo từ số sao, nên nhóm bỏ cột rating và cột recommended khỏi đặc trưng. Nếu giữ lại, mô hình chỉ cần nhìn số sao là biết đáp án.*  
> *Một điểm quan trọng: nếu luôn đoán tích cực thì đã đúng 88,6%. Vì vậy nhóm không dùng Accuracy để chọn mô hình."*

#### Slide 5 — Spark SQL (`fig1`) (4:40 – 6:00)
> *"Nhóm đăng ký bảng tạm reviews và chạy 5 truy vấn Spark SQL. Có 88,0% review tích cực và 12,0% tiêu cực.*  
> *Theo danh mục, Trend có tỷ lệ tích cực thấp nhất, 78,8%, nhưng chỉ có 99 review nên chưa chắc chắn. Trong các danh mục lớn, Dresses và Tops bị chê nhiều nhất.*  
> *Review tiêu cực cũng được người đọc bấm hữu ích nhiều hơn: trung bình 3,4 lượt so với 2,4."*

#### Slide 6 — WordCount bằng RDD (`fig2`) (6:00 – 7:00)
> *"Đây là bài WordCount của môn học, áp dụng cho review: filter, flatMap, map, reduceByKey rồi sortBy. Các bước này đều lười; Spark chỉ thực sự chạy khi gặp action.*  
> *Hai nhóm dùng nhiều từ giống nhau như dress, fit, size. Khác biệt nằm ở từ phủ định: 75,6% review tiêu cực có từ phủ định, so với 51,0% ở review tích cực. Vì vậy nhóm giữ từ phủ định và thêm cụm hai từ. Xin mời anh Nguyễn Công Trọng."*

---

### PHẦN C — NGUYỄN CÔNG TRỌNG (Slide 7 – 8 | ~2,5 phút)

#### Slide 7 — Kiến trúc (7:00 – 8:15)
> *"Dữ liệu được đọc với schema khai báo sẵn, rồi chia thành 15.852 dòng train và 3.967 dòng test. Mô hình tốt nhất được lưu lại thành PipelineModel để dùng cho demo.*  
> *Nhóm cũng đưa dữ liệu lên HDFS và chạy phần EDA trên YARN với một node. Kết quả trùng với bản chạy trên máy cá nhân; code không phải sửa, chỉ đổi biến môi trường."*

#### Slide 8 — Pipeline 13 giai đoạn (8:15 – 9:30)
> *"Nhánh văn bản: tách từ, bỏ hư từ nhưng giữ 20 từ phủ định, tạo thêm cụm hai từ, rồi HashingTF 16.384 chiều và IDF. Nhánh dữ liệu bảng: mã hóa danh mục, chia khoảng độ dài review, số lượt hữu ích và số dấu chấm than.*  
> *Mọi bước chỉ học từ tập train. Khi cross-validation, IDF được học lại trong từng fold. Mỗi review tiêu cực được tăng trọng số để mô hình không bỏ qua lớp ít dữ liệu. Xin mời anh Dương Long Sơn trình bày kết quả."*

---

### PHẦN D — DƯƠNG LONG SƠN (Slide 9 – 12 | ~4 phút)

#### Slide 9 — So sánh 4 thuật toán (`fig3`) (9:30 – 10:35)
> *"Logistic Regression sau khi tinh chỉnh bắt được 89,0% review tiêu cực, F1 của lớp tiêu cực là 0,734, ROC-AUC 0,967. Random Forest và GBT cũng bắt được gần 80%, nhưng báo động nhầm nhiều hơn hẳn.*  
> *Lý do là cảm xúc nằm rải ở nhiều từ. Mô hình tuyến tính cộng được tất cả, còn cây chỉ xét từng từ một."*

#### Slide 10 — ROC & Ma trận nhầm lẫn (`fig4`) (10:35 – 11:35)
> *"Trong 454 review tiêu cực của tập test, mô hình bắt đúng 404 và bỏ sót 50. Mô hình đưa ra 647 cảnh báo, trong đó 243 là nhầm, tức precision 62,4%.*  
> *F1 khi cross-validation là 0,743 và trên test là 0,734, khá gần nhau nên chưa thấy overfitting."*

#### Slide 11 — Phân tích lỗi (11:35 – 12:20)
> *"Có hai dạng lỗi chính. Dạng bỏ sót: khách khen nhiều rồi mới chê, ví dụ khen áo đẹp nhưng quá rộng. Dạng báo nhầm: khách kể rằng áo bung chỉ ngay lần mặc đầu nhưng vẫn cho 4–5 sao. Ở ca này, lời viết và số sao không khớp nhau."*

#### Slide 12 — Cross-Validation & Scalability (`fig5`) (12:20 – 13:15)
> *"Trọng số lớp nâng F1 từ 0,47 lên 0,66. Tinh chỉnh điều chuẩn trên nền bigram nâng tiếp lên 0,74.*  
> *Về partition, thời gian giảm từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64×. Nhưng 8 partition lại chậm hơn, vì dữ liệu nhỏ mà phải quản lý nhiều task. Khi nhân dữ liệu lên 8 lần, thời gian tăng khoảng 3,0 lần. Đây là số đo trên một máy. Xin mời anh Trọng chạy demo."*

---

### PHẦN E — NGUYỄN CÔNG TRỌNG: LIVE DEMO (terminal, không có slide riêng | ~3 phút) (13:15 – 16:15)

> *(Chuyển sang Terminal và chạy `python code/03_predict_live_demo_kaggle.py`. Nên chạy thử trước giờ bảo vệ.)*  
> *"Mô hình đã lưu được nạp trong khoảng 12 giây, không cần train lại.*  
> *Phần một là 4 review nhóm tự viết. Câu 'Not worth the price at all' và câu 'I liked the color, however...' đều được nhận ra là tiêu cực.*  
> *Phần hai mô phỏng 5 batch theo danh mục, chỉ lấy review trong tập test. Mỗi dòng có tỷ lệ tiêu cực dự đoán và thực tế. Dự đoán cao hơn thực tế vì mô hình chấp nhận báo nhầm để ít bỏ sót. Hệ thống báo ALERT khi tỷ lệ dự đoán vượt 25%. Xin mời anh Sơn kết luận."*

---

### PHẦN F — DƯƠNG LONG SƠN: KẾT LUẬN & Q&A (Slide 13 – 14 | ~1,5 phút)

#### Slide 13 — Hạn chế & Hướng phát triển (16:15 – 17:10)
> *"Nhóm thấy ba hạn chế. Một, TF-IDF chưa hiểu lời chê gián tiếp. Hai, mô hình chỉ phân loại hai lớp, chưa biết khách chê kích cỡ hay chất vải. Ba, dữ liệu còn nhỏ và YARN mới chạy một node.*  
> *Hướng tiếp theo là đo trên cụm nhiều máy, xử lý luồng với Kafka và Structured Streaming, và thử mô hình ngôn ngữ như DistilBERT hoặc PhoBERT cho tiếng Việt."*

#### Slide 14 — Tổng kết & Q&A (17:10 – 17:45)
> *"Tóm lại, nhóm đã xây dựng quy trình phân tích cảm xúc hoàn chỉnh trên Spark, bắt được 89,0% review tiêu cực trên dữ liệu chưa từng thấy, và đã chạy thử trên HDFS với YARN. Nhóm em xin cảm ơn thầy và lớp đã lắng nghe!"*
