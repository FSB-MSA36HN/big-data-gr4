# SLIDE BLUEPRINT (14 SLIDES) — SENTIMENT ANALYSIS WITH APACHE SPARK

**Mục đích:** Tóm tắt nội dung từng slide. Slide được sinh bởi `slides/build_slides.py`; mọi số liệu thực nghiệm được đọc từ `outputs/*.json`, nên hãy sửa ở đó thay vì gõ số vào slide.

**Thông tin chung:**
- **Đề tài:** Sentiment Analysis with Apache Spark (PySpark 3.5.5)
- **Nhóm 4 thành viên (FSB):** Nguyễn Công Trọng (`trong25MS13297@fsb.edu.vn`), Nguyễn Văn Vũ (`vu25MS13298@fsb.edu.vn`), Phạm Ngọc Hoà (`hoa25MS13299@fsb.edu.vn`), Dương Long Sơn (`son25MS13300@fsb.edu.vn`)
- **Tổng thời lượng trình bày:** 16–18 phút (gồm 3 phút Live Demo)

---

## DANH SÁCH 14 SLIDE CHI TIẾT

### Slide 1 — Trang bìa (Title Slide)
- **Người trình bày:** Phạm Ngọc Hoà
- **Tiêu đề:** PHÂN TÍCH CẢM XÚC KHÁCH HÀNG THƯƠNG MẠI ĐIỆN TỬ PHÂN TÁN VỚI APACHE SPARK
- **Phụ đề:** Đồ án Cuối khóa Môn Big Data (FSB) — Sentiment Analysis with PySpark MLlib
- **Thông tin nhóm:** Danh sách 4 thành viên + Email FSB | Apache Spark 3.5.5 • PySpark • 12/2026
- **Bố cục:** Dark Navy hero cover với accent Teal, 4 badge công nghệ (`PySpark RDD`, `Spark SQL`, `MLlib Pipeline`, `Cross-Validation`).

### Slide 2 — Bài toán & Động lực
- **Người trình bày:** Phạm Ngọc Hoà
- Big Data 4Vs trong đánh giá sản phẩm; 4 mục tiêu của đồ án.
- Mục tiêu chính: phát hiện review tiêu cực (12% dữ liệu).

### Slide 3 — MapReduce vs Spark & bản đồ giáo trình
- **Người trình bày:** Phạm Ngọc Hoà
- Bảng so sánh 4 tiêu chí; 4 khối kiến thức môn học được dùng.

### Slide 4 — Bộ dữ liệu Kaggle & chống rò rỉ
- **Người trình bày:** Nguyễn Văn Vũ
- 22.642 review có text, 19.819 review nhị phân, 15.852 train / 3.967 test.
- Cách tạo nhãn từ số sao; loại `rating`, `recommended_ind`; đoán toàn Positive đã đúng 88,6%.

### Slide 5 — EDA với Spark SQL
- **Người trình bày:** Nguyễn Văn Vũ
- Hình: `outputs/fig1_eda_sentiment_and_categories.png`.
- Phân bố lớp, danh mục cần chú ý, lượt hữu ích.

### Slide 6 — WordCount bằng PySpark RDD
- **Người trình bày:** Nguyễn Văn Vũ
- Hình: `outputs/fig2_top_words_rdd_comparison.png`.
- Từ phủ định có trong 75,6% review tiêu cực, 51,0% review tích cực.

### Slide 7 — Kiến trúc end-to-end
- **Người trình bày:** Nguyễn Công Trọng
- 5 bước từ đọc dữ liệu đến suy luận; EDA đã chạy trên HDFS + YARN một node.

### Slide 8 — Pipeline 13 giai đoạn
- **Người trình bày:** Nguyễn Công Trọng
- Luồng văn bản, luồng metadata và khung Anti-Leakage.

### Slide 9 — So sánh 4 thuật toán
- **Người trình bày:** Dương Long Sơn
- Hình: `outputs/fig3_model_comparison_metrics.png`.
- Tuned LR: recall Negative 89,0%, precision 62,4%, F1 0,7339, ROC-AUC 0,9672.

### Slide 10 — ROC & ma trận nhầm lẫn
- **Người trình bày:** Dương Long Sơn
- Hình: `outputs/fig4_roc_curves_and_confusion_matrix.png`.
- Bắt đúng 404/454 review tiêu cực, 243 báo động nhầm.

### Slide 11 — Phân tích lỗi & giá trị nghiệp vụ
- **Người trình bày:** Dương Long Sơn
- Hai ví dụ thật: `WCR-09208` (bỏ sót), `WCR-07848` (báo động nhầm).

### Slide 12 — Cross-Validation & Scalability
- **Người trình bày:** Dương Long Sơn
- Hình: `outputs/fig5_cv_hyperparameter_and_scalability.png`.
- λ = 0,05, α = 0,1, F1 Negative 0,7429; thời gian fit giảm từ 8,8s (1 partition) xuống 5,4s (4 partition), tức 1,64×.
- Sau slide này là Live Demo trên terminal (Nguyễn Công Trọng).

### Slide 13 — Hạn chế & Hướng phát triển
- **Người trình bày:** Dương Long Sơn
- 3 hạn chế và 3 hướng nâng cấp.

### Slide 14 — Tổng kết & Q&A
- **Người trình bày:** Dương Long Sơn
- 4 kết quả chính, phân công, tài liệu tham khảo.
