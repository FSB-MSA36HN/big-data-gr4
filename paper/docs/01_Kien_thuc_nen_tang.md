# 01. Kiến thức nền tảng để hiểu bài báo ACR (Snineh et al., IEEE ICMCS 2018)

Tài liệu này cung cấp đầy đủ nền tảng lý thuyết, thuật toán và mẫu thiết kế phần mềm cần thiết để cả 4 thành viên trong nhóm hiểu sâu bài báo **"Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)"** (IEEE ICMCS 2018), đồng thời kết nối trực tiếp với các học phần **Hadoop, HDFS, MapReduce, PySpark và MLlib** đã học trên lớp.

---

## 1. Big Data và đặc trưng 4Vs — Trọng tâm là Veracity (Độ tin cậy)

Trong bài giảng môn học (slide *BigData1.key* & *Big Data Fundamentals with PySpark*), chúng ta đã làm quen với **3Vs** cơ bản của Big Data:
- **Volume (Khối lượng):** Hàng petabyte dữ liệu sinh ra mỗi phút (trong 2 năm gần đây theo trích dẫn [3] của bài báo, thế giới đã tạo ra 90% tổng lượng dữ liệu lịch sử).
- **Velocity (Tốc độ):** Dòng dữ liệu liên tục từ IoT (cảm biến, Raspberry Pi, Arduino), smartphone, mạng xã hội, giao thông thông minh.
- **Variety (Đa dạng):** Dữ liệu đến từ nhiều nguồn không đồng nhất gồm 3 nhóm:
  - **Structured (Có cấu trúc — S):** Bảng SQL, cảm biến định dạng chuẩn (nhiệt độ, tốc độ, ngày tháng chuẩn).
  - **Semi-Structured (Bán cấu trúc — SS):** JSON, XML, Email, file log hệ thống.
  - **Unstructured (Phi cấu trúc — US):** Hình ảnh, video, âm thanh, văn bản tự do.

Bài báo mở rộng sang **4Vs** (theo Ernst & Young [2], Fig. 1) bằng việc nhấn mạnh chữ V thứ tư:
- **Veracity (Tính xác thực / Độ tin cậy của dữ liệu):** Mức độ chính xác, sạch sẽ và đáng tin cậy của dữ liệu. Dữ liệu lớn nhưng "bẩn" (thiếu giá trị, sai định dạng, nhiễu cảm biến, trùng lặp) sẽ dẫn đến quyết định sai lầm (**Garbage In → Garbage Out**). Theo trích dẫn [4] trong bài báo, dữ liệu thiếu tin cậy gây thiệt hại trung bình **14,2 triệu USD** cho các tổ chức.

> **Điểm mấu chốt:** Bài báo ACR tập trung giải quyết trực tiếp chữ **V thứ 4 — Veracity** trong cả luồng thời gian thực lẫn xử lý theo lô.

---

## 2. Ba loại Framework xử lý dòng dữ liệu Big Data (Kết nối trực tiếp với môn học)

Phần II.C của bài báo phân loại các nền tảng xử lý Big Data thành 3 nhóm — đây chính là các hệ thống chúng ta đã học trong môn Big Data:

| Loại Framework | Cơ chế hoạt động | Đại diện tiêu biểu | Liên hệ môn học |
|---|---|---|---|
| **1. Batch-only (Xử lý theo lô)** | Xử lý trên tập dữ liệu lớn, tĩnh đã lưu trữ sẵn; trả kết quả sau khi tính toán xong toàn bộ. | **Apache Hadoop** (HDFS lưu trữ phân tán + YARN quản lý tài nguyên + **MapReduce** xử lý phân tán + hệ sinh thái HBase, Pig, Hive). | Khối kiến thức Hadoop, HDFS, YARN, MapReduce, `mrjob` (bài thực hành lương nhân viên Baltimore). |
| **2. Stream-only (Xử lý luồng)** | Tính toán ngay trên từng phần tử dữ liệu khi nó vừa đi vào hệ thống (độ trễ mili-giây). | **Apache Storm**, **Apache Samza**. | Cần cho cảnh báo IoT, gian lận, giao thông thời gian thực. |
| **3. Hybrid (Lai: Batch + Stream)** | Xử lý đồng thời cả dữ liệu lịch sử (batch) và dữ liệu mới nhất (real-time) trên cùng API hoặc kiến trúc phối hợp. | **Apache Spark**, **Apache Flink**, và **Lambda Architecture** (Nathan Marz & James Warren [10]). | Khối kiến thức **PySpark** (RDD, DataFrames, Spark SQL, MLlib, Pipeline). |

### Kiến trúc Lambda (Lambda Architecture — Fig. 3 trong bài báo)
Kiến trúc Lambda gồm **3 lớp (layers)**:
1. **Batch Layer:** Lưu trữ toàn bộ dữ liệu gốc bất biến (master dataset, ví dụ HDFS) và tính toán các góc nhìn tổng hợp chính xác (batch views) theo chu kỳ.
2. **Speed Layer:** Xử lý dữ liệu mới nhất theo thời gian thực để bù đắp độ trễ của Batch Layer.
3. **Serving Layer:** Gộp kết quả từ Batch Layer và Speed Layer để phục vụ truy vấn của người dùng cuối.

**Liên hệ với ACR:** Nhóm tác giả thiết kế kho **ACR** để dùng được **ở cả hai nơi**: (1) chắn ngay trên dòng dữ liệu thời gian thực (trước pha **Map** trong Hadoop / Speed Layer) để xử lý lỗi mức luồng; và (2) trong pha **Batch / Data Warehouse** (Big ETL [17]) để xử lý lỗi mức bản ghi.

---

## 3. Metadata (Siêu dữ liệu) và vai trò trong quản trị chất lượng dữ liệu

**Metadata** được định nghĩa là *"data about data"* (dữ liệu mô tả về dữ liệu). Theo chuẩn NISO [11] được trích dẫn trong bài báo (Section III.A), Metadata gồm 3 loại:
1. **Descriptive Metadata (Mô tả):** Nhận diện tài nguyên và mô tả nội dung tri thức (ví dụ: tên cột, miền nghiệp vụ, ý nghĩa kinh doanh của dữ liệu).
2. **Structural Metadata (Cấu trúc):** Chỉ ra cách các đối tượng phức hợp được lắp ghép (ví dụ: kiểu dữ liệu Structured/Semi-Structured/Unstructured, kích thước, schema).
3. **Administrative Metadata (Quản trị):** Thông tin giúp kho quản lý vòng đời tài nguyên (khi nào tạo, ai tạo, quyền truy cập, lịch sử xử lý).

Trong ACR, Metadata giúp hệ thống biết **kiểu dữ liệu nào thuộc nguồn nào** (Table I), từ đó ánh xạ đúng **lỗi thường gặp** (Table II) và **thuật toán làm sạch tương ứng** mà không phải quét mù toàn bộ Big Data.

---

## 4. Kiến thức nền về Lỗi dữ liệu, Thuật toán phát hiện bất thường & Điền khuyết

### 4.1. Phân loại lỗi thường gặp trong Big Data
- **Missing Value (Giá trị thiếu):** Cảm biến mất kết nối, trường dữ liệu bỏ trống (`NaN`/`NULL`).
- **Unknown Date Format (Định dạng ngày giờ không đồng nhất):** Nguồn A gửi `2026-12-20`, nguồn B gửi `20/12/2026`, nguồn C gửi `Dec-20-2026` — làm hỏng các phép tổng hợp theo cửa sổ thời gian.
- **Noise / Outlier (Nhiễu / Ngoại lai):** Cảm biến tốc độ cao tốc báo đột biến `350 km/h` hoặc `-20 km/h` do lỗi phần cứng.
- **Duplicate Records (Bản ghi trùng lặp):** Một gói tin IoT gửi lại 2 lần hoặc đồng bộ trùng trong Data Warehouse. Bài báo nhắc đến kỹ thuật **"Smart Tokens"** [14, 15] — tạo mã khóa chuẩn hóa từ nhiều trường để phát hiện bản ghi trùng.

### 4.2. Các thuật toán phát hiện bất thường (Anomaly Detection — Section III.B, Ref [16])
Bài báo liệt kê một họ thuật toán nhanh đã được kiểm chứng bởi Hasani [16]:
- **MAD (Median Absolute Deviation — Độ lệch tuyệt đối trung vị):**
  - Tính trung vị $M = \text{median}(X)$ và $\text{MAD} = \text{median}(|X_i - M|)$.
  - Điểm Z cải biên: $M_i = \frac{0.6745 \cdot |X_i - M|}{\text{MAD}}$. Nếu $M_i > 3.5$ → đánh dấu là bất thường.
  - *Ví dụ trực quan:* Dãy tốc độ `[80, 82, 79, 81, 350]`. Trung vị = `81`, MAD = `1`. Điểm `350` có $M_i = 0.6745 \times 269 / 1 \approx 181.4 \gg 3.5$ → bị bắt ngay lập tức, trong khi Mean/Std bị chính số `350` kéo lệch mạnh!
- **RunMAD (Running MAD):** Tính MAD trên một **cửa sổ trượt (sliding window)** để thích nghi khi dữ liệu thay đổi theo thời gian (ví dụ: tốc độ cao tốc giờ cao điểm khác ban đêm).
- **Boxplot (IQR — Khoảng tứ phân vị):** Tính $Q_1$ (phân vị 25%), $Q_3$ (phân vị 75%), $\text{IQR} = Q_3 - Q_1$. Mọi điểm nằm ngoài $[Q_1 - 1.5 \cdot \text{IQR},\ Q_3 + 1.5 \cdot \text{IQR}]$ là ngoại lai.
- **Moving Average (Trung bình trượt):** So sánh giá trị hiện tại với trung bình trượt $\pm k \cdot \sigma$ trên cửa sổ gần nhất. (Nhược điểm: nhạy với chính các spike lớn trong cửa sổ, nên Recall thường thấp hơn MAD).
- **Ngoài ra bài báo còn nhắc đến:** Twitter ADVec, DBSCAN (gom cụm theo mật độ), Moving Range, Statistical Control Chart, ARIMA.

### 4.3. Thuật toán điền khuyết (Imputation — Section III.E, Ref [18])
Bài báo minh họa một mã giả đơn giản từ Somasundaram & Nedunchezhian [18]:
- Với mỗi cột $c$, tìm giá trị nhỏ nhất $\text{Min}(c)$ và lớn nhất $\text{Max}(c)$ (và tính trung bình $A_m$).
- Nếu ô $D(r, c)$ bị thiếu, thay bằng một **giá trị ngẫu nhiên nằm trong $[\text{Min}(c),\ \text{Max}(c)]$**.
- *Lưu ý phản biện:* Phương pháp này rất nhanh ($O(1)$ mỗi ô) nhưng **không giữ được cấu trúc chuỗi thời gian** (ví dụ: giờ cao điểm xe chạy 55 km/h nhưng bị điền ngẫu nhiên thành 115 km/h). Đây chính là lý do ACR cần **Strategy Pattern** để dễ dàng thay bằng các chiến lược tốt hơn (như Mean hoặc Rolling Median) tùy ngữ cảnh dữ liệu!

---

## 5. Mẫu thiết kế phần mềm Strategy Design Pattern (Nền tảng cốt lõi của ACR)

**Strategy Pattern** là một mẫu thiết kế hành vi (Behavioral Design Pattern) thuộc nhóm Gang of Four (GoF), được nhóm tác giả chọn làm xương sống kỹ thuật cho ACR (Fig. 8 & Fig. 9):
- **Ý tưởng cốt lõi:** Định nghĩa một **họ các thuật toán** (ví dụ: các thuật toán xử lý Missing Value cho kiểu Date, Text, Numeric), **đóng gói từng thuật toán vào một lớp độc lập** cùng triển khai chung một giao diện (`Strategy Interface`), giúp chúng có thể **hoán đổi cho nhau tại thời điểm chạy (runtime)**.
- **3 thành phần chính:**
  1. **Strategy Interface:** Khai báo phương thức chung (ví dụ: `clean(data)`).
  2. **Concrete Strategies:** Các lớp cài đặt thuật toán cụ thể (ví dụ: `TYPE_DATE_STRATEGY_IMPL_1`, `TYPE_TEXT_STRATEGY_IMPL_2`, `MAD`, `RunMAD`).
  3. **Context:** Lớp trung gian nắm giữ tham chiếu tới `Strategy Interface` (tạo **liên kết lỏng — weak coupling**). Khi client hoặc Learning Module yêu cầu, `Context` chọn đúng `Concrete Strategy` để thực thi mà **không cần sửa mã nguồn** mỗi khi thêm thuật toán mới (tuân thủ nguyên lý Open/Closed trong OOP).

---

## 6. Bảng thuật ngữ song ngữ Anh – Việt (Glossary)

| Thuật ngữ tiếng Anh | Giải thích tiếng Việt |
|---|---|
| **ACR (Automatic Clean Repository)** | Kho làm sạch tự động cho Big Data — mô hình đề xuất của bài báo |
| **Veracity** | Tính xác thực / độ tin cậy của dữ liệu (chữ V thứ 4 trong 4Vs) |
| **Frequent Errors** | Lỗi thường xuyên (có tần suất xuất hiện vượt ngưỡng do Advisor định nghĩa) |
| **Advisor** | Chuyên gia nghiệp vụ / cố vấn dữ liệu giám sát hệ thống ở Giai đoạn 1 |
| **Learning Module** | Mô-đun học tự động chọn thuật toán tối ưu ở Giai đoạn 2 dựa trên lịch sử Table IV |
| **Strategy Design Pattern** | Mẫu thiết kế Chiến lược — cho phép đóng gói và hoán đổi thuật toán ở runtime |
| **Weak Coupling** | Liên kết lỏng giữa lớp Context và các lớp thuật toán cụ thể |
| **Metadata** | Siêu dữ liệu (Descriptive, Structural, Administrative) |
| **Error Taxonomy** | Hệ thống phân loại lỗi theo nguồn dữ liệu (S/SS/US), kiểu dữ liệu và tác động ra quyết định |
| **Big ETL** | Quy trình Extract–Transform–Load ở quy mô Big Data (kết hợp real-time & batch) |
| **Data Warehouse (DW) / Data Mart** | Kho dữ liệu tổng hợp / kho dữ liệu chuyên biệt phục vụ ra quyết định |
| **Imputation** | Điền khuyết (thay thế giá trị bị thiếu bằng giá trị ước lượng) |
| **MAD / RunMAD** | Độ lệch tuyệt đối trung vị / MAD trượt theo cửa sổ để phát hiện ngoại lai |
