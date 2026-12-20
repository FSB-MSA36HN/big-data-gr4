# 03. Phân chia công việc & Kịch bản thuyết trình nhóm (13,5 phút)

## 1. Bảng phân chia công việc & thời lượng thuyết trình (4 thành viên — FSB)

Tổng thời lượng thuyết trình mục tiêu: **13,5 phút** (nằm gọn trong khung yêu cầu **10–15 phút** của giảng viên, dự phòng 1,5 phút cho chuyển slide / mở terminal demo).

| STT | Thành viên & Email FSB | Vai trò chuẩn bị trước buổi báo cáo | Slide phụ trách | Nội dung thuyết trình | Thời lượng |
|---|---|---|---|---|---|
| 1 | **Nguyễn Công Trọng** (`trong25MS13297@fsb.edu.vn`) | Tổng hợp bối cảnh, tài liệu tham khảo [1]–[16], rà soát thuật ngữ lý thuyết 4Vs & Framework | **Slide 1–4** | Title, Problem & Motivation, Related Works (Ref), Related Theory | **3,0 phút** |
| 2 | **Nguyễn Văn Vũ** (`vu25MS13298@fsb.edu.vn`) | Biên tập phần Data/Metadata, thiết kế sơ đồ kiến trúc ACR & 4 bảng Tables I–IV | **Slide 5–7** | Data & Metadata Taxonomy, System Architecture (ACR 2-step), 4 Core Tables & 2-Stage Autonomy | **3,0 phút** |
| 3 | **Phạm Ngọc Hoà** (`hoa25MS13299@fsb.edu.vn`) *(Developer)* | Phụ trách Strategy Pattern (OOP), cài đặt & chạy **Code Demo PoC Smart Highway**, xuất 4 biểu đồ | **Slide 8–10** | Methodology (Strategy Pattern & mã giả Sec III.E), Experimental Setup, **Live Demo (2 phút)** | **4,5 phút** |
| 4 | **Dương Long Sơn** (`son25MS13300@fsb.edu.vn`) | Phân tích số liệu thực nghiệm, tổng hợp ưu/nhược điểm phản biện, chốt Q&A & References | **Slide 11–14** | Result Analysis (1/2 & 2/2), Conclusion / Critical Review / Future Work, References & Q&A | **3,0 phút** |
| | **Tổng cộng** | | **14 Slides** | **Đủ 9/9 mục bắt buộc + Demo + Q&A** | **13,5 phút** |

---

## 2. Kịch bản lời thuyết trình chi tiết (Slide-by-Slide Script)

### PHẦN 1 — NGUYỄN CÔNG TRỌNG (Slides 1–4 | 3,0 phút)

#### Slide 1 — Title Slide (~20 giây)
> "Em xin kính chào thầy và các anh chị trong lớp. Hôm nay nhóm chúng em gồm 4 thành viên: Nguyễn Công Trọng, Nguyễn Văn Vũ, Phạm Ngọc Hoà và Dương Long Sơn xin trình bày bài báo nghiên cứu đăng tại hội nghị **IEEE ICMCS 2018** của nhóm tác giả **Sidi Mohamed Snineh và cộng sự** (Đại học Hassan II, Morocco) với tiêu đề: **'Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)'**. Em là Trọng, xin phép mở đầu với phần Vấn đề, Nghiên cứu liên quan và Cơ sở lý thuyết."

#### Slide 2 — Problem & Motivation (~55 giây)
> "Trong kỷ nguyên IoT, điện thoại thông minh và điện toán đám mây, theo trích dẫn [3], **90% dữ liệu toàn cầu được tạo ra chỉ trong 2 năm gần nhất**. Nhưng thách thức không chỉ nằm ở khối lượng hay tốc độ, mà còn là **lỗi dữ liệu** phát sinh trong quá trình trích xuất, biến đổi và tích hợp.
> Theo nghiên cứu của Sharma & Attar [4], dữ liệu thiếu tin cậy gây thiệt hại trung bình **14,2 triệu USD** cho các tổ chức. Các công cụ thương mại hiện nay có profiling, parsing, cleansing hay monitoring, nhưng **thiếu cơ chế xác thực dữ liệu (data validation)** phục vụ trực tiếp cho Data Warehouse và Data Mart — nơi ra quyết định.
> Đặc biệt, mỗi ngành nghề có các lỗi thường gặp đặc thù và dòng dữ liệu thay đổi rất nhanh. Đó là động lực để bài báo tập trung vào chữ V thứ tư — **Veracity (Độ tin cậy)** — bằng mô hình kho làm sạch tự động **ACR**."

#### Slide 3 — Related Works (Ref) (~55 giây)
> "Trước ACR, các nhóm nghiên cứu đã tiếp cận bài toán chất lượng Big Data theo nhiều hướng rời rạc:
> - **Cai & Zhu [5]** đề xuất khung đánh giá chất lượng phân cấp; **Immonen et al. [6]** đánh giá chất lượng dữ liệu mạng xã hội theo thời gian thực.
> - **Ahmad et al. [7]** dùng mạng **HTM** phát hiện bất thường streaming không giám sát; **Hasani [16]** so sánh các thuật toán nhanh như MAD, RunMAD, Boxplot, DBSCAN.
> - **Liu et al. [8]** dùng kỹ thuật Data Association & Repairing có tương tác; còn **Oliveira [13]**, **Ezeife [14]**, **Basha [15]** giải quyết phân loại lỗi và khử trùng lặp bằng Smart Tokens trong Data Warehouse tĩnh.
>
> **Khoảng trống nghiên cứu** là chưa có một kho quản trị thống nhất vừa chạy được cả **Real-Time lẫn Batch**, vừa cho phép **thêm/đổi thuật toán động không cần sửa mã nguồn**, lại vừa **tự học cách chọn thuật toán tối ưu**."

#### Slide 4 — Related Theory (~50 giây)
> "Để thiết kế ACR, bài báo đặt nền tảng trên hai trụ cột lý thuyết gắn liền với môn học của chúng ta:
> Thứ nhất là **4Vs của Big Data** [2] với trọng tâm **Veracity**.
> Thứ hai là **3 loại Framework xử lý dòng dữ liệu**: **Batch-only** như Apache Hadoop (HDFS + MapReduce), **Stream-only** như Apache Storm và Samza, và **Hybrid** như Apache Spark, Flink hay **kiến trúc Lambda** [10] gồm 3 lớp Batch, Speed và Serving.
> Điểm hay của ACR là **không phụ thuộc cố định vào một framework** — nó có thể tích hợp vào cả nhánh Real-Time lẫn nhánh Batch. Tiếp theo, em xin nhường lời cho anh **Vũ** trình bày về Dữ liệu và Kiến trúc hệ thống ACR."

---

### PHẦN 2 — NGUYỄN VĂN VŨ (Slides 5–7 | 3,0 phút)

#### Slide 5 — Data & Metadata Taxonomy (~55 giây)
> "Cảm ơn anh Trọng. Em là Vũ, xin trình bày phần Dữ liệu và Kiến trúc hệ thống.
> Để quản trị lỗi có hệ thống, ACR dựa vào **Metadata** — gồm 3 loại theo chuẩn NISO [11]: *Descriptive* (mô tả nghiệp vụ), *Structural* (cấu trúc) và *Administrative* (quản trị).
> Dữ liệu đầu vào bao trùm cả 3 dạng: **Structured (S)** như kiểu Date, cảm biến số; **Semi-Structured (SS)** như Email, log; và **Unstructured (US)** như ảnh, video.
> Từ đó, bài báo xây dựng **Taxonomy phân loại lỗi (Fig. 7)**: mỗi lỗi được gắn chặt với nguồn dữ liệu (S/SS/US), kiểu dữ liệu và mức độ ảnh hưởng đến quyết định kinh doanh. Điều này giúp hệ thống không xử lý dàn trải mà tập trung đúng vào các **lỗi thường xuyên (frequent errors)** có tần suất vượt ngưỡng do chuyên gia quy định."

#### Slide 6 — System Architecture: Automatic Clean Repository (ACR) (~65 giây)
> "Về kiến trúc tổng thể, điểm sáng của ACR là **cơ chế xử lý 2 bước (Two-Step Error Management — Fig. 4)**:
> - **Bước 1 — Real-Time:** Chặn dòng dữ liệu ngay đầu vào — trong hệ sinh thái Hadoop, ACR được đặt **giữa Data Flow và pha Map** (trước khi dữ liệu bị phân mảnh và nhân bản vào HDFS) để xử lý ngay các lỗi mức luồng như giá trị thiếu, sai định dạng ngày, nhiễu.
> - **Bước 2 — Batch:** Xử lý các lỗi mức bản ghi (record-level) đã lưu trong **Data Warehouse** theo quy trình **Big ETL [17]**, ví dụ khử bản ghi trùng lặp.
>
> Kho ACR cung cấp 8 khả năng cốt lõi cho lập trình viên và quản trị viên: tự động chọn thuật toán, cập nhật động, dùng chung cho Real-Time & Batch, chạy song song nhiều thuật toán để so sánh, và đặc biệt là có thể **xuất khẩu (export)** kho tri thức sang doanh nghiệp khác cùng ngành."

#### Slide 7 — 4 Core Repository Tables & 2-Stage Autonomy (~60 giây)
> "Trái tim của ACR gồm **4 bảng dữ liệu quan hệ (Tables I–IV)**:
> - **Table I** lưu danh mục kiểu dữ liệu đặc thù doanh nghiệp (S/SS/US).
> - **Table II** lưu các loại lỗi, tần suất `Err_Frequency` để lọc lỗi thường xuyên vượt ngưỡng, và `Scope-Error` (Real-Time hay Batch).
> - **Table III** liên kết lỗi với `Impact_Error (+/-)` lên quyết định kinh doanh nhằm tăng tốc xử lý thời gian thực.
> - **Table IV** lưu lịch sử chạy thuật toán kèm trường `Impact_Algo (+/-)`.
>
> Quy trình vận hành gồm **2 giai đoạn**: Giai đoạn 1 có **Advisor** giám sát, gán thử thuật toán và đánh giá `+/-` vào Table IV; sang Giai đoạn 2, **Learning Module** đọc lịch sử Table IV để **tự động chọn thuật toán tối ưu** mà không cần con người can thiệp. Tiếp theo, xin mời anh **Hoà** trình bày sâu về Phương pháp luận, Thực nghiệm và chạy Demo trực tiếp."

---

### PHẦN 3 — PHẠM NGỌC HOÀ (Slides 8–10 | 4,5 phút gồm 2 phút Live Demo)

#### Slide 8 — Methodology: Strategy Design Pattern & Cleaning Algorithms (~75 giây)
> "Cảm ơn anh Vũ. Em là Hoà, xin trình bày phần Phương pháp luận kỹ thuật và Demo.
> Câu hỏi đặt ra là: *Làm sao ACR có thể nạp thêm và hoán đổi hàng chục thuật toán làm sạch cho từng ngành mà không phải sửa code lõi?* Câu trả lời của bài báo là **Strategy Design Pattern (Fig. 8 & Fig. 9)**.
> Trong sơ đồ lớp UML, lớp **Context** chỉ giao tiếp với giao diện trừu tượng **Strategy** (liên kết lỏng — *weak coupling*). Mỗi biến thể thuật toán (như xử lý thiếu dữ liệu cho kiểu Date hay kiểu Text, hay các thuật toán bắt nhiễu như **MAD, RunMAD, Boxplot, Moving Average** từ [16]) được đóng gói thành một class độc lập. Ở **runtime**, khi dữ liệu đi vào, Context tự động nạp đúng Strategy tương ứng.
> Bài báo cũng minh họa mã giả điền giá trị thiếu ở **Section III.E [18]**: duyệt cột tìm `Min(c)`, `Max(c)` rồi thay giá trị thiếu bằng một số ngẫu nhiên trong khoảng `[Min, Max]`. Lát nữa trong demo, chúng ta sẽ kiểm chứng xem mã giả này hoạt động ra sao so với các chiến lược khác."

#### Slide 9 — Experimental Setup (~65 giây)
> "Một điểm rất quan trọng cần trình bày trung thực về mặt học thuật: **bài báo gốc (Snineh et al., 2018) là bài báo kiến trúc khái niệm nên chưa có thực nghiệm định lượng**. Ở phần Conclusion, tác giả nêu kế hoạch tương lai sẽ cài đặt ACR trên **bộ sinh sự kiện giao thông cho cao tốc thông minh (Smart Highways [19])**.
> Vì vậy, nhóm em đã **tự hiện thực hóa (Proof-of-Concept)** đúng theo kịch bản Smart Highway đó bằng Python và SQLite:
> - Sinh **5.000 sự kiện cảm biến tốc độ cao tốc** (kèm 300 bản ghi trùng lặp batch = 5.300 bản ghi) có đầy đủ Ground Truth.
> - Tiêm 5 loại lỗi như biểu đồ **Table II** trên slide: Missing value (**13,40%**), Unknown date format (**18,10%**), Noise/sensor spike (**8,02%**), Duplicate records Batch (**5,66%**), và một lỗi hiếm ở ghi chú (**1,06%**). Với ngưỡng Advisor = **5%**, ACR tự động ưu tiên 4 lỗi thường xuyên và bỏ qua lỗi hiếm.
> - Bây giờ em xin chuyển sang màn hình terminal để chạy **Live Demo** cho thầy và lớp xem trực tiếp."

#### Slide 10 — Live Demo: ACR Prototype in Action (~120 giây = 2,0 phút)
> **[Thao tác: Mở terminal tại thư mục `demo/`, gõ `python demo_main.py`]**
> - *(0:00–0:30)* "Chương trình chạy hoàn toàn offline trong khoảng 2 giây. Ở phần **[1]**, hệ thống vừa sinh 5.000 sự kiện cao tốc, nạp vào 4 bảng SQLite của ACR và lọc tự động 4 lỗi thường xuyên >= 5%."
> - *(0:30–1:05)* "Nhìn vào phần **[2] Benchmark Missing Value**: mã giả **RandomRangeImputation** trong Section III.E của bài báo có **RMSE = 23,79 km/h** vì điền ngẫu nhiên không giữ được xu hướng giao thông. Trong khi đó, chỉ cần đổi Strategy sang **RollingMedianImputation** qua `CleaningContext.set_strategy()` — không sửa một dòng code pipeline nào — RMSE giảm hơn **5 lần** xuống còn **4,62 km/h**!"
> - *(1:05–1:35)* "Ở phần **[3] Benchmark Anomaly Detection**, **MAD** và **Boxplot_IQR** đạt **F1 = 100%**, **RunMAD** đạt **98,28%**, còn **MovingAverage** chỉ đạt **58,45%** do bị hiệu ứng che lấp bởi chính các spike lớn."
> - *(1:35–2:00)* "Cuối cùng ở phần **[4]**, trên 20 micro-batch streaming: dữ liệu thô chỉ sạch **64,02%**; qua Stage 1 Advisor thử nghiệm đạt **90,72%**; sang Stage 2 Learning Module tự chọn chiến lược từ Table IV đẩy chất lượng lên **99,97%** với thông lượng trên **43.000 sự kiện/giây**, và bước Batch DW khử chính xác **300/300** bản ghi trùng lặp. Em xin mời anh **Sơn** phân tích sâu kết quả và tổng kết bài báo."

---

### PHẦN 4 — DƯƠNG LONG SƠN (Slides 11–14 | 3,0 phút)

#### Slide 11 — Result Analysis (1/2): Strategy & Anomaly Benchmarks (~55 giây)
> "Cảm ơn anh Hoà. Em là Sơn, xin phân tích kỹ hai biểu đồ kết quả thực nghiệm vừa sinh ra:
> Ở biểu đồ bên trái (**Missing Value**), các chấm đỏ là giá trị do mã giả **Section III.E** điền vào — chúng nhảy loạn xa khỏi đường tốc độ thực giờ cao điểm (RMSE **23,79 km/h**). Còn các chấm xanh của **Rolling Median** bám sát quỹ đạo thực (RMSE **4,62 km/h**). Điều này chứng minh một thuật toán cố định không thể tốt cho mọi loại dữ liệu — và **Strategy Pattern** chính là giải pháp kỹ thuật đắt giá nhất của ACR.
> Ở biểu đồ bên phải (**Anomaly Detection**), **MAD** và **Boxplot_IQR** đạt cân bằng hoàn hảo: **F1 = 100%** với độ trễ chỉ **2,4–2,7 ms** cho 5.000 sự kiện — hoàn toàn đáp ứng yêu cầu thời gian thực."

#### Slide 12 — Result Analysis (2/2): Two-Stage Convergence & Throughput (~55 giây)
> "Biểu đồ đường cong học tập này minh họa trực quan cơ chế **2 giai đoạn** của ACR qua 20 micro-batch:
> - Đường chấm đỏ ở dưới là chất lượng dữ liệu thô dao động quanh **64%**.
> - Trong vùng màu vàng (**Stage 1 — Batch 1 đến 5**), Advisor thử nghiệm cả chiến lược tốt lẫn chưa tối ưu để lấp đầy bảng lịch sử **Table IV**, nên đường chất lượng có nhịp lên xuống (trung bình **90,72%**).
> - Ngay từ **Batch 6 trở đi (vùng xanh lá — Stage 2)**, Learning Module tự động khai thác Table IV và duy trì chất lượng ổn định ở mức **99,97%**, tốc độ đạt **~43.500 sự kiện/giây** (~0,023 ms/sự kiện), cộng thêm Step 2 Batch DW loại sạch **100% bản ghi trùng lặp (300/300)**."

#### Slide 13 — Conclusion, Critical Evaluation & Future Work (~50 giây)
> "Tổng kết lại, bài báo của Snineh et al. (2018) đóng góp một **kiến trúc kho quản trị lỗi thống nhất (ACR)** kết hợp Metadata 4 bảng, Strategy Design Pattern và lộ trình tự trị 2 giai đoạn cho cả Real-Time lẫn Batch.
> Tuy nhiên, đứng ở góc độ phản biện khoa học, bài báo gốc còn **3 hạn chế lớn**: (1) thiếu thực nghiệm định lượng, (2) Learning Module chưa được hình thức hóa toán học để chống *Concept Drift*, và (3) mã giả Section III.E còn sơ khai với dữ liệu chuỗi thời gian.
> Hướng phát triển tương lai của bài báo và của nhóm gồm: triển khai phân tán trên **Apache Kafka + PySpark Structured Streaming** (nối tiếp kiến thức môn học), nâng cấp Learning Module bằng **Multi-Armed Bandit / Reinforcement Learning**, và mở rộng chiến lược làm sạch cho dữ liệu phi cấu trúc (ảnh/video)."

#### Slide 14 — References & Q&A (~20 giây)
> "Trên đây là danh mục các tài liệu tham khảo chính từ [1] đến [19] của bài báo và toàn bộ phần trình bày kèm demo của nhóm chúng em. Em xin chân thành cảm ơn thầy và các anh chị đã lắng nghe. Nhóm chúng em rất mong nhận được câu hỏi và góp ý phản biện từ thầy và cả lớp ạ!"

---

## 3. Lưu ý kỹ thuật trước khi lên thuyết trình
- **Chạy thử demo trước 10 phút** trên máy trình chiếu: mở sẵn 1 cửa sổ Terminal tại thư mục `demo/` (font chữ phóng to 16–18pt cho cả lớp nhìn rõ) và mở sẵn thư mục `demo/outputs/` để click xem nhanh biểu đồ nếu thầy muốn xem kỹ.
- **Giữ nhịp chuyển người mượt mà:** Người nói trước chủ động giới thiệu tên người nói tiếp theo như trong kịch bản.
- **Phân công trả lời Q&A:**
  - Câu hỏi về bối cảnh, 4Vs, Related Works → **Trọng**
  - Câu hỏi về Metadata, 4 bảng Tables I–IV, kiến trúc 2 bước → **Vũ**
  - Câu hỏi về Strategy Pattern, code demo, PySpark/Kafka mở rộng → **Hoà**
  - Câu hỏi về phân tích kết quả, phản biện bài báo, Concept Drift → **Sơn**
