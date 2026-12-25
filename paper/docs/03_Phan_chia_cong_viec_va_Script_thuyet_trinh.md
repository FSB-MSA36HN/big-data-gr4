# 03. Phân chia công việc & Kịch bản thuyết trình nhóm

**Cập nhật:** Đã bỏ 2 slide trình diễn code/demo trực tiếp (Setup & Live Demo, Demo Overview), và sau đó **bỏ luôn toàn bộ PoC/code của nhóm** (slide Result Analysis cũ dựa trên số liệu tự chạy đã được thay bằng Experimental + Result Analysis thuần phân tích bài báo, không số liệu tự tạo). Thư mục `demo/` đã được xoá khỏi gói tài liệu. **Phân công lại theo nhóm chủ đề** (thay vì chia đều theo cụm slide liên tiếp) để mỗi người phụ trách trọn vẹn 2-3 mục nội dung logic. Tổng số slide giữ nguyên **13**.

## 1. Bảng phân chia công việc & thời lượng thuyết trình (4 thành viên — FSB)

Tổng thời lượng mục tiêu: **~11,5 phút** (nằm trong khung yêu cầu 10–15 phút, không còn phần demo).

| STT | Thành viên & Email FSB | Slide phụ trách | Nội dung thuyết trình | Thời lượng |
|---|---|---|---|---|
| 1 | **Phạm Ngọc Hoà** (`hoa25MS13299@fsb.edu.vn`) | **Slide 1–5** | Cover, Problem & Motivation (gồm ví dụ dữ liệu bẩn), Related Works, Related Theory | 4,0 phút |
| 2 | **Nguyễn Văn Vũ** (`vu25MS13298@fsb.edu.vn`) | **Slide 6–8** | Data & Metadata, System Architecture, System Detail (Tables I–IV) | 3,0 phút |
| 3 | **Nguyễn Công Trọng** (`trong25MS13297@fsb.edu.vn`) | **Slide 9–10** | Methodology (Strategy Pattern), Experimental | 2,5 phút |
| 4 | **Dương Long Sơn** (`son25MS13300@fsb.edu.vn`) | **Slide 11–13** | Result Analysis, Conclusion/Future Work, References & Q&A | 2,5 phút |
| | **Tổng cộng** | **13 Slides** | Đủ 9 mục yêu cầu của thầy, không có phần demo code | **~11,5 phút** |

---

## 2. Kịch bản lời thuyết trình chi tiết (Slide-by-Slide Script)

### PHẦN 1 — PHẠM NGỌC HOÀ (Slides 1–5 | 4,0 phút)
*Phụ trách: Problem & Motivation, Related Works, Related Theory*

#### Slide 1 — Title Slide (~20 giây)
> "Em xin kính chào thầy và các anh chị trong lớp. Hôm nay nhóm chúng em gồm 4 thành viên: Nguyễn Công Trọng, Nguyễn Văn Vũ, Phạm Ngọc Hoà và Dương Long Sơn xin trình bày bài báo nghiên cứu đăng tại hội nghị **IEEE ICMCS 2018** của nhóm tác giả **Sidi Mohamed Snineh và cộng sự** (Đại học Hassan II, Morocco) với tiêu đề: **'Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)'**. Em là Hoà, xin phép mở đầu với phần Vấn đề và Động lực nghiên cứu."

#### Slide 2 — Problem & Motivation (~55 giây)
> "Trong kỷ nguyên IoT, điện thoại thông minh và điện toán đám mây, theo trích dẫn [3], **90% dữ liệu toàn cầu được tạo ra chỉ trong 2 năm gần nhất**. Nhưng thách thức không chỉ nằm ở khối lượng hay tốc độ, mà còn là **lỗi dữ liệu** phát sinh trong quá trình trích xuất, biến đổi và tích hợp.
> Theo nghiên cứu của Sharma & Attar [4], dữ liệu thiếu tin cậy gây thiệt hại trung bình **14,2 triệu USD** cho các tổ chức. Các công cụ thương mại hiện nay có profiling, parsing, cleansing hay monitoring, nhưng **thiếu cơ chế xác thực dữ liệu (data validation)** phục vụ trực tiếp cho Data Warehouse và Data Mart — nơi ra quyết định.
> Đặc biệt, mỗi ngành nghề có các lỗi thường gặp đặc thù và dòng dữ liệu thay đổi rất nhanh. Đó là động lực để bài báo tập trung vào chữ V thứ tư — **Veracity (Độ tin cậy)** — bằng mô hình kho làm sạch tự động **ACR**."

#### Slide 3 — Ví dụ dữ liệu bẩn: ngày tháng không thống nhất (~60 giây)
> "Một ví dụ quen thuộc của dữ liệu bẩn là ngày tháng không thống nhất khi gộp nhiều nguồn. Giả sử hệ thống đích yêu cầu năm, tháng, ngày nhưng một nguồn gửi 31/12/2026 theo ngày, tháng, năm. Nếu biết định dạng nguồn, ta chuyển thành 2026-12-31 mà không thay đổi ngày thực tế. Khó hơn là chuỗi 03/04/2026: theo ngày, tháng thì đó là ngày 3 tháng 4; theo tháng, ngày thì lại là ngày 4 tháng 3. Cả hai đều hợp lệ, nên chỉ kiểm tra chuỗi có chuyển được thành ngày hay không vẫn chưa đủ. Nếu hiểu sai, giao dịch tháng 4 có thể bị tính vào tháng 3, làm sai báo cáo doanh thu. Liên hệ với ACR, ta cần metadata về nguồn để chọn quy tắc chuẩn hóa phù hợp và ghi lại cách xử lý. Nếu chưa đủ thông tin thì đánh dấu để kiểm tra, không tự đoán. Đây là ví dụ minh họa của nhóm, không phải ví dụ trong bài báo gốc."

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
> Điểm hay của ACR là **không phụ thuộc cố định vào một framework** — nó có thể tích hợp vào cả nhánh Real-Time lẫn nhánh Batch. Tiếp theo, xin mời anh Vũ trình bày phần Dữ liệu & Metadata, Kiến trúc hệ thống và Chi tiết hệ thống."

---

### PHẦN 2 — NGUYỄN VĂN VŨ (Slides 6–8 | 3,0 phút)
*Phụ trách: Data & Metadata, System Architecture, System Detail*

#### Slide 6 — Data & Metadata Taxonomy (~55 giây)
> "Cảm ơn Hoà. Em là Vũ. Để quản trị lỗi có hệ thống, ACR dựa vào **Metadata** — gồm 3 loại theo chuẩn NISO [11]: *Descriptive* (mô tả nghiệp vụ), *Structural* (cấu trúc) và *Administrative* (quản trị).
> Dữ liệu đầu vào bao trùm cả 3 dạng: **Structured (S)** như kiểu Date, cảm biến số; **Semi-Structured (SS)** như Email, log; và **Unstructured (US)** như ảnh, video.
> Từ đó, bài báo xây dựng **Taxonomy phân loại lỗi**: mỗi lỗi được gắn chặt với nguồn dữ liệu (S/SS/US), kiểu dữ liệu và mức độ ảnh hưởng đến quyết định kinh doanh. Điều này giúp hệ thống không xử lý dàn trải mà tập trung đúng vào các **lỗi thường xuyên (frequent errors)** có tần suất vượt ngưỡng do chuyên gia quy định."

#### Slide 7 — System Architecture (~65 giây)
> "Về kiến trúc tổng thể, điểm sáng của ACR là **cơ chế xử lý 2 bước (Two-Step Error Management)**:
> - **Bước 1 — Real-Time:** Chặn dòng dữ liệu ngay đầu vào — trong hệ sinh thái Hadoop, ACR được đặt **giữa Data Flow và pha Map** (trước khi dữ liệu bị phân mảnh và nhân bản vào HDFS) để xử lý ngay các lỗi mức luồng như giá trị thiếu, sai định dạng ngày, nhiễu.
> - **Bước 2 — Batch:** Xử lý các lỗi mức bản ghi (record-level) đã lưu trong **Data Warehouse** theo quy trình **Big ETL [17]**, ví dụ khử bản ghi trùng lặp.
>
> Kho ACR cung cấp 8 khả năng cốt lõi cho lập trình viên và quản trị viên: tự động chọn thuật toán, cập nhật động, dùng chung cho Real-Time & Batch, chạy song song nhiều thuật toán để so sánh, và đặc biệt là có thể **xuất khẩu (export)** kho tri thức sang doanh nghiệp khác cùng ngành."

#### Slide 8 — System Detail: 4 Core Tables & 2-Stage Autonomy (~60 giây)
> "Trái tim của ACR gồm **4 bảng dữ liệu quan hệ (Tables I–IV)**:
> - **Table I** lưu danh mục kiểu dữ liệu đặc thù doanh nghiệp (S/SS/US).
> - **Table II** lưu các loại lỗi, tần suất `Err_Frequency` để lọc lỗi thường xuyên vượt ngưỡng, và `Scope-Error` (Real-Time hay Batch).
> - **Table III** liên kết lỗi với `Impact_Error (+/-)` lên quyết định kinh doanh nhằm tăng tốc xử lý thời gian thực.
> - **Table IV** lưu lịch sử chạy thuật toán kèm trường `Impact_Algo (+/-)`.
>
> Quy trình vận hành gồm **2 giai đoạn**: Giai đoạn 1 có **Advisor** giám sát, gán thử thuật toán và đánh giá `+/-` vào Table IV; sang Giai đoạn 2, **Learning Module** đọc lịch sử Table IV để **tự động chọn thuật toán tối ưu** mà không cần con người can thiệp. Lưu ý: đây là cơ chế bài báo *đề xuất*, bài báo chưa công bố đã triển khai và đo đạc được Learning Module này. Tiếp theo, xin mời anh Trọng trình bày phần Phương pháp luận và Thực nghiệm."

---

### PHẦN 3 — NGUYỄN CÔNG TRỌNG (Slides 9–10 | 2,5 phút)
*Phụ trách: Methodology, Experimental*

#### Slide 9 — Methodology: Strategy Design Pattern (~75 giây)
> "Cảm ơn Vũ. Em là Trọng. Câu hỏi đặt ra là: *Làm sao ACR có thể nạp thêm và hoán đổi nhiều thuật toán làm sạch cho từng ngành mà không phải sửa code lõi?* Câu trả lời của bài báo là **Strategy Design Pattern**. Lớp **Context** chỉ giao tiếp với interface **Strategy**; mỗi thuật toán được đóng gói thành một biến thể độc lập (ví dụ: một biến thể xử lý cho kiểu dữ liệu Date, một biến thể khác cho kiểu Text) và được chọn ở runtime mà không cần sửa mã nguồn hệ thống. Bài báo cũng minh họa mã giả điền giá trị thiếu ở mục III.E: tìm giá trị nhỏ nhất và lớn nhất của cột, rồi thay ô thiếu bằng một giá trị ngẫu nhiên trong khoảng đó — đây là ví dụ tham khảo từ một nghiên cứu khác [18], không phải thực nghiệm của ACR."

#### Slide 10 — Experimental: thiết kế thực nghiệm mà bài báo đề xuất (~55 giây)
> "Bài báo gốc **không công bố đã triển khai hay đo đạc thực nghiệm nào**. Phần này trình bày đúng những gì tác giả đề xuất sẽ làm, không thêm số liệu nhóm tự tạo. Cụ thể, mục III.E có một đoạn mã giả: tìm giá trị nhỏ nhất và lớn nhất của mỗi cột, rồi điền giá trị thiếu bằng một số ngẫu nhiên trong khoảng đó — đây chỉ là thiết kế trên giấy, chưa có kết quả đo. Các Bảng II đến IV với số % ví dụ (35% thiếu giá trị, 40% sai định dạng ngày, 20% nhiễu) chỉ minh họa cách tổ chức tri thức lỗi, không phải số liệu đo được. Ở phần Kết luận, tác giả nêu kế hoạch tương lai là thử nghiệm với một bộ sinh sự kiện giao thông cao tốc thông minh [19] — nhưng tại thời điểm công bố, việc này **chưa được thực hiện**. Tiếp theo, xin mời anh Sơn trình bày phần Phân tích kết quả, Kết luận và Hướng phát triển."

---

### PHẦN 4 — DƯƠNG LONG SƠN (Slides 11–13 | 2,5 phút)
*Phụ trách: Result Analysis, Conclusion & Future Work, References & Q&A*

#### Slide 11 — Result Analysis: phân tích phản biện bài báo thiếu gì (~60 giây)
> "Cảm ơn Trọng. Em là Sơn. Vì không có số đo thực nghiệm, phần phân tích kết quả của nhóm tập trung phản biện khoa học dựa trên chính bài báo. Về điểm mạnh: Strategy Pattern tách biệt tốt thuật toán khỏi pipeline xử lý, kho ACR dùng chung được cho cả Real-Time và Batch, và có khả năng xuất khẩu tri thức cho doanh nghiệp cùng ngành. Nhưng bài báo còn 3 hạn chế rõ: một, không có số đo accuracy, latency hay throughput nào được công bố; hai, Learning Module chưa được hình thức hóa — chưa nêu thuật toán học cụ thể, chưa bàn cách xử lý khi phân bố lỗi thay đổi theo thời gian (Concept Drift); ba, mã giả mục III.E điền ngẫu nhiên trong [Min, Max] bỏ qua tính liên tục của dữ liệu chuỗi thời gian, dễ gây sai lệch lớn. Để có thêm góc nhìn định lượng thực tế, nhóm dẫn thêm kết quả thật của **Hasani [16]** — một nghiên cứu khác mà chính ACR trích dẫn — đã so sánh các thuật toán MAD, RunMAD, Boxplot, DBSCAN; đây là kết quả của nghiên cứu [16], không phải của ACR."

#### Slide 12 — Conclusion, Critical Evaluation & Future Work (~50 giây)
> "Tổng kết lại, bài báo đóng góp kiến trúc ACR kết hợp Metadata, Strategy Pattern và lộ trình tự trị hai giai đoạn cho cả Real-Time lẫn Batch. Tuy nhiên, bài báo gốc thiếu thực nghiệm định lượng, Learning Module chưa được hình thức hóa và mã giả xử lý giá trị thiếu còn sơ khai. Hướng phát triển là triển khai phân tán với Kafka và PySpark Structured Streaming, đồng thời nâng cấp cơ chế tự học."

#### Slide 13 — References & Q&A (~20 giây)
> "Trên đây là danh mục tài liệu tham khảo chính và toàn bộ phần trình bày của nhóm. Em xin chân thành cảm ơn thầy và các anh chị đã lắng nghe. Nhóm chúng em xin tiếp nhận câu hỏi và góp ý phản biện."

## 3. Lưu ý trước khi lên thuyết trình

- **Không trình diễn code, không demo, không dùng số liệu PoC tự tạo trong buổi thuyết trình bài báo này** — toàn bộ nội dung chỉ dựa trên chính bài báo gốc. Phần code/demo (nếu thầy yêu cầu riêng) thuộc `final-project/`, tách biệt khỏi bài thuyết trình phân tích bài báo.
- **Giữ nhịp chuyển người mượt mà:** người nói trước chủ động giới thiệu tên người nói tiếp theo như trong kịch bản.
- **Phân công trả lời Q&A (theo đúng mảng mỗi người phụ trách):**
  - Câu hỏi về bối cảnh, 4Vs, ví dụ dữ liệu bẩn, Related Works, Related Theory → **Hoà**
  - Câu hỏi về Metadata/Taxonomy, kiến trúc 2 bước, 4 bảng Table I–IV → **Vũ**
  - Câu hỏi về Strategy Pattern, mã giả Imputation, thiết kế thực nghiệm đề xuất → **Trọng**
  - Câu hỏi về phản biện bài báo, kết luận, hướng phát triển → **Sơn**
