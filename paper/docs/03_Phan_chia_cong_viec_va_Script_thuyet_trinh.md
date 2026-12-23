# 03. Phân chia công việc & Kịch bản thuyết trình nhóm (13,5 phút)

## 1. Bảng phân chia công việc & thời lượng thuyết trình (4 thành viên — FSB)

Tổng thời lượng thuyết trình mục tiêu: **13,5 phút** (nằm gọn trong khung yêu cầu **10–15 phút** của giảng viên, có 1,5 phút dự phòng cho chuyển slide / mở terminal demo).

| STT | Thành viên & Email FSB | Vai trò chuẩn bị trước buổi báo cáo | Slide phụ trách | Nội dung thuyết trình | Thời lượng |
|---|---|---|---|---|---|
| 1 | **Phạm Ngọc Hoà** (`hoa25MS13299@fsb.edu.vn`) | Tổng hợp bối cảnh, ví dụ dữ liệu bẩn, tài liệu tham khảo và lý thuyết | **Slide 1–5** | Title, Problem & Motivation, Ví dụ dữ liệu bẩn, Related Works, Related Theory | **4,0 phút** |
| 2 | **Nguyễn Văn Vũ** (`vu25MS13298@fsb.edu.vn`) | Biên tập phần Data/Metadata và kiến trúc ACR | **Slide 6–8** | Data & Metadata Taxonomy, System Architecture, 4 Core Tables & 2-Stage Autonomy | **3,0 phút** |
| 3 | **Nguyễn Công Trọng** (`trong25MS13297@fsb.edu.vn`) | Phụ trách Strategy Pattern và phân tích kết quả đầu | **Slide 9–10** | Methodology, Strategy Pattern, Imputation & Anomaly Analysis | **3,0 phút** |
| 4 | **Dương Long Sơn** (`son25MS13300@fsb.edu.vn`) | Phân tích kết quả cuối và phản biện bài báo | **Slide 11–12** | Convergence, Performance, Conclusion / Critical Review / Future Work | **3,5 phút** |
| | **Phần trình diễn chung** | | **Slide 13–14** | Setup & Live Demo + Demo Overview — không phân công riêng cho thành viên nào | **tuỳ thời gian** |
| | **Tổng cộng** | | **15 Slides** | **Nội dung chính + 2 slide demo + Q&A** | **13,5 phút** |

---

## 2. Kịch bản lời thuyết trình chi tiết (Slide-by-Slide Script)

### PHẦN 1 — PHẠM NGỌC HOÀ (Slides 1–5 | 4,0 phút)

#### Slide 1 — Title Slide (~20 giây)
> "Em xin kính chào thầy và các anh chị trong lớp. Hôm nay nhóm chúng em gồm 4 thành viên: Nguyễn Công Trọng, Nguyễn Văn Vũ, Phạm Ngọc Hoà và Dương Long Sơn xin trình bày bài báo nghiên cứu đăng tại hội nghị **IEEE ICMCS 2018** của nhóm tác giả **Sidi Mohamed Snineh và cộng sự** (Đại học Hassan II, Morocco) với tiêu đề: **'Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)'**. Em là Hoà, xin phép mở đầu với phần Vấn đề, Nghiên cứu liên quan và Cơ sở lý thuyết."

#### Slide 2 — Problem & Motivation (~55 giây)
> "Trong kỷ nguyên IoT, điện thoại thông minh và điện toán đám mây, theo trích dẫn [3], **90% dữ liệu toàn cầu được tạo ra chỉ trong 2 năm gần nhất**. Nhưng thách thức không chỉ nằm ở khối lượng hay tốc độ, mà còn là **lỗi dữ liệu** phát sinh trong quá trình trích xuất, biến đổi và tích hợp.
> Theo nghiên cứu của Sharma & Attar [4], dữ liệu thiếu tin cậy gây thiệt hại trung bình **14,2 triệu USD** cho các tổ chức. Các công cụ thương mại hiện nay có profiling, parsing, cleansing hay monitoring, nhưng **thiếu cơ chế xác thực dữ liệu (data validation)** phục vụ trực tiếp cho Data Warehouse và Data Mart — nơi ra quyết định.
> Đặc biệt, mỗi ngành nghề có các lỗi thường gặp đặc thù và dòng dữ liệu thay đổi rất nhanh. Đó là động lực để bài báo tập trung vào chữ V thứ tư — **Veracity (Độ tin cậy)** — bằng mô hình kho làm sạch tự động **ACR**."

#### Slide 3 — Ví dụ dữ liệu bẩn: ngày tháng không thống nhất (~60 giây)
> "Một ví dụ quen thuộc của dữ liệu bẩn là ngày tháng không thống nhất khi gộp nhiều nguồn. Giả sử hệ thống đích yêu cầu năm, tháng, ngày nhưng một nguồn gửi 31/12/2026 theo ngày, tháng, năm. Nếu biết định dạng nguồn, ta chuyển thành 2026-12-31 mà không thay đổi ngày thực tế. Khó hơn là chuỗi 03/04/2026: theo ngày, tháng thì đó là ngày 3 tháng 4; theo tháng, ngày thì lại là ngày 4 tháng 3. Cả hai đều hợp lệ, nên chỉ kiểm tra chuỗi có chuyển được thành ngày hay không vẫn chưa đủ. Nếu hiểu sai, giao dịch tháng 4 có thể bị tính vào tháng 3, làm sai báo cáo doanh thu. Liên hệ với ACR, ta cần metadata về nguồn để chọn quy tắc chuẩn hóa phù hợp và ghi lại cách xử lý. Nếu chưa đủ thông tin thì đánh dấu để kiểm tra, không tự đoán. Đây là ví dụ minh họa của nhóm. Tiếp theo, chúng ta xem các nghiên cứu trước đã tiếp cận vấn đề chất lượng dữ liệu như thế nào."

#### Slide 4 — Related Works (Ref) (~55 giây)
> "Trước ACR, các nhóm nghiên cứu đã tiếp cận bài toán chất lượng Big Data theo nhiều hướng rời rạc:
> - **Cai & Zhu [5]** đề xuất khung đánh giá chất lượng phân cấp; **Immonen et al. [6]** đánh giá chất lượng dữ liệu mạng xã hội theo thời gian thực.
> - **Ahmad et al. [7]** dùng mạng **HTM** phát hiện bất thường streaming không giám sát; **Hasani [16]** so sánh các thuật toán nhanh như MAD, RunMAD, Boxplot, DBSCAN.
> - **Liu et al. [8]** dùng kỹ thuật Data Association & Repairing có tương tác; còn **Oliveira [13]**, **Ezeife [14]**, **Basha [15]** giải quyết phân loại lỗi và khử trùng lặp bằng Smart Tokens trong Data Warehouse tĩnh.
>
> **Khoảng trống nghiên cứu** là chưa có một kho quản trị thống nhất vừa chạy được cả **Real-Time lẫn Batch**, vừa cho phép **thêm/đổi thuật toán động không cần sửa mã nguồn**, lại vừa **tự học cách chọn thuật toán tối ưu**."

#### Slide 5 — Related Theory (~50 giây)
> "Để thiết kế ACR, bài báo đặt nền tảng trên hai trụ cột lý thuyết gắn liền với môn học của chúng ta:
> Thứ nhất là **4Vs của Big Data** [2] với trọng tâm **Veracity**.
> Thứ hai là **3 loại Framework xử lý dòng dữ liệu**: **Batch-only** như Apache Hadoop (HDFS + MapReduce), **Stream-only** như Apache Storm và Samza, và **Hybrid** như Apache Spark, Flink hay **kiến trúc Lambda** [10] gồm 3 lớp Batch, Speed và Serving.
> Điểm hay của ACR là **không phụ thuộc cố định vào một framework** — nó có thể tích hợp vào cả nhánh Real-Time lẫn nhánh Batch. Tiếp theo, em xin nhường lời cho anh **Vũ** trình bày về Dữ liệu và Kiến trúc hệ thống ACR."

---

### PHẦN 2 — NGUYỄN VĂN VŨ (Slides 6–8 | 3,0 phút)

#### Slide 6 — Data & Metadata Taxonomy (~55 giây)
> "Cảm ơn anh Trọng. Em là Vũ, xin trình bày phần Dữ liệu và Kiến trúc hệ thống.
> Để quản trị lỗi có hệ thống, ACR dựa vào **Metadata** — gồm 3 loại theo chuẩn NISO [11]: *Descriptive* (mô tả nghiệp vụ), *Structural* (cấu trúc) và *Administrative* (quản trị).
> Dữ liệu đầu vào bao trùm cả 3 dạng: **Structured (S)** như kiểu Date, cảm biến số; **Semi-Structured (SS)** như Email, log; và **Unstructured (US)** như ảnh, video.
> Từ đó, bài báo xây dựng **Taxonomy phân loại lỗi (Fig. 7)**: mỗi lỗi được gắn chặt với nguồn dữ liệu (S/SS/US), kiểu dữ liệu và mức độ ảnh hưởng đến quyết định kinh doanh. Điều này giúp hệ thống không xử lý dàn trải mà tập trung đúng vào các **lỗi thường xuyên (frequent errors)** có tần suất vượt ngưỡng do chuyên gia quy định."

#### Slide 7 — System Architecture: Automatic Clean Repository (ACR) (~65 giây)
> "Về kiến trúc tổng thể, điểm sáng của ACR là **cơ chế xử lý 2 bước (Two-Step Error Management — Fig. 4)**:
> - **Bước 1 — Real-Time:** Chặn dòng dữ liệu ngay đầu vào — trong hệ sinh thái Hadoop, ACR được đặt **giữa Data Flow và pha Map** (trước khi dữ liệu bị phân mảnh và nhân bản vào HDFS) để xử lý ngay các lỗi mức luồng như giá trị thiếu, sai định dạng ngày, nhiễu.
> - **Bước 2 — Batch:** Xử lý các lỗi mức bản ghi (record-level) đã lưu trong **Data Warehouse** theo quy trình **Big ETL [17]**, ví dụ khử bản ghi trùng lặp.
>
> Kho ACR cung cấp 8 khả năng cốt lõi cho lập trình viên và quản trị viên: tự động chọn thuật toán, cập nhật động, dùng chung cho Real-Time & Batch, chạy song song nhiều thuật toán để so sánh, và đặc biệt là có thể **xuất khẩu (export)** kho tri thức sang doanh nghiệp khác cùng ngành."

#### Slide 8 — 4 Core Repository Tables & 2-Stage Autonomy (~60 giây)
> "Trái tim của ACR gồm **4 bảng dữ liệu quan hệ (Tables I–IV)**:
> - **Table I** lưu danh mục kiểu dữ liệu đặc thù doanh nghiệp (S/SS/US).
> - **Table II** lưu các loại lỗi, tần suất `Err_Frequency` để lọc lỗi thường xuyên vượt ngưỡng, và `Scope-Error` (Real-Time hay Batch).
> - **Table III** liên kết lỗi với `Impact_Error (+/-)` lên quyết định kinh doanh nhằm tăng tốc xử lý thời gian thực.
> - **Table IV** lưu lịch sử chạy thuật toán kèm trường `Impact_Algo (+/-)`.
>
> Quy trình vận hành gồm **2 giai đoạn**: Giai đoạn 1 có **Advisor** giám sát, gán thử thuật toán và đánh giá `+/-` vào Table IV; sang Giai đoạn 2, **Learning Module** đọc lịch sử Table IV để **tự động chọn thuật toán tối ưu** mà không cần con người can thiệp. Tiếp theo, xin mời anh **Trọng** trình bày về Phương pháp luận và phân tích kết quả."

---

### PHẦN 3 — NGUYỄN CÔNG TRỌNG (Slides 9–10 | 3,0 phút)

#### Slide 9 — Methodology: Strategy Design Pattern & Cleaning Algorithms (~75 giây)
> "Cảm ơn anh Vũ. Em là Trọng, xin trình bày phần Phương pháp luận kỹ thuật. Câu hỏi đặt ra là: *Làm sao ACR có thể nạp thêm và hoán đổi nhiều thuật toán làm sạch cho từng ngành mà không phải sửa code lõi?* Câu trả lời của bài báo là **Strategy Design Pattern**. Lớp **Context** chỉ giao tiếp với interface **Strategy**; mỗi thuật toán được đóng gói thành một class độc lập và được chọn ở runtime. Bài báo cũng minh họa mã giả điền giá trị thiếu ở Section III.E: tìm `Min(c)`, `Max(c)` rồi thay ô thiếu bằng giá trị trong khoảng đó."

#### Slide 10 — Result Analysis (1/2): Strategy & Anomaly Benchmarks (~75 giây)
> "Kết quả PoC cho thấy không có thuật toán làm sạch vạn năng. Với missing value, RandomRange có RMSE **23,79 km/h**, còn RollingMedian giảm xuống **4,62 km/h**. Với anomaly detection, MAD và Boxplot_IQR đạt **F1 = 100%**, RunMAD đạt **98,28%**, trong khi MovingAverage chỉ đạt **58,45%**. Điều này giải thích vì sao ACR cần lưu lịch sử tác động của các Strategy để chọn cách phù hợp với từng loại lỗi."

### PHẦN 4 — DƯƠNG LONG SƠN (Slides 11–12 | 3,5 phút)

#### Slide 11 — Result Analysis (2/2): Two-Stage Convergence & Throughput (~55 giây)
> "Biểu đồ này minh họa cơ chế hai giai đoạn của ACR qua 20 micro-batch. Chất lượng dữ liệu tăng từ **64,02%** ở dữ liệu thô lên **90,72%** trong Stage 1, rồi ổn định ở **99,97%** trong Stage 2 khi Learning Module khai thác lịch sử Table IV. Thông lượng đạt khoảng **43.500 sự kiện/giây**, còn bước Batch DW khử đúng **300/300** bản ghi trùng."

#### Slide 12 — Conclusion, Critical Evaluation & Future Work (~50 giây)
> "Tổng kết lại, bài báo đóng góp kiến trúc ACR kết hợp Metadata, Strategy Pattern và lộ trình tự trị hai giai đoạn cho cả Real-Time lẫn Batch. Tuy nhiên, bài báo gốc thiếu thực nghiệm định lượng, Learning Module chưa được hình thức hóa và mã giả xử lý giá trị thiếu còn sơ khai. Hướng phát triển là triển khai phân tán với Kafka và PySpark Structured Streaming, đồng thời nâng cấp cơ chế tự học."

#### Slide 13 — Setup & Live Demo (phần trình diễn chung, không phân công riêng)
> **[Nếu còn thời gian: mở terminal và chạy `python demo_main.py`]**
> "Đây là phần setup và demo chung của nhóm. PoC dùng 5.000 sự kiện Smart Highway, thêm 300 bản ghi trùng cho nhánh Batch và đặt ngưỡng Advisor ở 5%. Demo đi qua profiling lỗi, thay đổi Strategy ở runtime, quan sát Stage 1 chuyển sang Stage 2 và khử trùng lặp trong Data Warehouse. Đây là kết quả PoC của nhóm, không phải thực nghiệm trong bài báo gốc."

#### Slide 14 — Demo Overview (~30 giây, phần trình diễn chung)
> "Slide này tóm tắt demo đang thực hiện những gì. Đầu tiên, chương trình sinh 5.000 sự kiện Smart Highway, chèn các lỗi dữ liệu và 300 bản ghi trùng. Tiếp theo, ACR profiling lỗi, ghi metadata vào 4 bảng lõi, rồi thử nhiều Strategy làm sạch. Sau đó, 20 micro-batch được chạy qua Stage 1 Advisor và Stage 2 Autonomous. Cuối cùng, chương trình xuất các bảng CSV, cơ sở dữ liệu SQLite, biểu đồ kết quả và loại 300/300 bản ghi trùng trong Batch DW."

#### Slide 15 — References & Q&A (~20 giây)
> "Trên đây là danh mục tài liệu tham khảo chính và toàn bộ phần trình bày của nhóm. Em xin chân thành cảm ơn thầy và các anh chị đã lắng nghe. Nhóm chúng em xin tiếp nhận câu hỏi và góp ý phản biện."

## 3. Lưu ý kỹ thuật trước khi lên thuyết trình
- **Chạy thử demo trước 10 phút** trên máy trình chiếu: mở sẵn 1 cửa sổ Terminal tại thư mục `demo/` (font chữ phóng to 16–18pt cho cả lớp nhìn rõ) và mở sẵn thư mục `demo/outputs/` để click xem nhanh biểu đồ nếu thầy muốn xem kỹ.
- **Giữ nhịp chuyển người mượt mà:** Người nói trước chủ động giới thiệu tên người nói tiếp theo như trong kịch bản.
- **Phân công trả lời Q&A:**
  - Câu hỏi về bối cảnh, 4Vs, Related Works → **Trọng**
  - Câu hỏi về Metadata, 4 bảng Tables I–IV, kiến trúc 2 bước → **Vũ**
  - Câu hỏi về Strategy Pattern, code demo, PySpark/Kafka mở rộng → **Hoà**
  - Câu hỏi về phân tích kết quả, phản biện bài báo, Concept Drift → **Sơn**
