# 02. Giải thích chi tiết toàn bộ bài báo (Snineh et al., IEEE ICMCS 2018)

Tài liệu này phân tích trọn vẹn từng phần, từng bảng (Table I–IV), từng hình vẽ (Fig. 1–9), mã giả (Section III.E) và các công trình tham khảo ([1]–[19]) của bài báo để cả 4 thành viên nắm chắc nội dung như chính tác giả, đồng thời kèm bộ **12 câu hỏi phản biện & gợi ý trả lời** cho phần Q&A.

---

## 1. Thông tin định danh bài báo (Paper Metadata)

- **Tên bài báo:** *Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)*
- **Nhóm tác giả:** Sidi Mohamed Snineh, Mohamed YOUSSFI, Omar BOUATTANE, Abdelaziz Daaif, Oum El Kheir ABRA
- **Đơn vị:** Laboratory SSDIA, ENSET Mohammedia, University Hassan II of Casablanca, Mohammedia, Morocco
- **Hội nghị & Nhà xuất bản:** *2018 6th International Conference on Multimedia Computing and Systems (ICMCS)*, tháng 5/2018, IEEE, trang 1–6
- **DOI / ISBN:** `10.1109/icmcs.2018.8525920` | `978-1-5386-6220-5/18/$31.00 ©2018 IEEE`
- **Loại bài báo:** Bài báo đề xuất **mô hình kiến trúc (Conceptual / Architectural Model Paper)** — chưa bao gồm thực nghiệm định lượng trên dữ liệu thực, đặt việc cài đặt trên bộ sinh sự kiện giao thông cao tốc thông minh **[19]** ở phần hướng phát triển tương lai.

---

## 2. Problem & Motivation (Vấn đề & Động lực nghiên cứu — Section I)

1. **Bùng nổ dữ liệu đa nguồn & thời gian thực:** Web 3.0, Cloud Computing, điện thoại thông minh định vị, và hệ thống nhúng/IoT (Raspberry Pi, Arduino [1]) tạo ra lượng Big Data khổng lồ (90% dữ liệu thế giới được tạo ra trong 2 năm gần nhất [3]).
2. **Lỗi dữ liệu đe dọa trực tiếp việc ra quyết định:** Lỗi phát sinh trong suốt quá trình **trích xuất (extraction), biến đổi (transformation), tích hợp (integration)**. Nếu phân tích thời gian thực (mô tả, dự đoán, đề xuất — descriptive, predictive, prescriptive) chạy trên dữ liệu bẩn, doanh nghiệp sẽ ra quyết định sai.
3. **Thiệt hại tài chính khổng lồ:** Theo Sharma & Attar [4], dữ liệu thiếu tin cậy gây thiệt hại trung bình **14,2 triệu USD** cho các tổ chức.
4. **Khoảng trống của công cụ thương mại:** Các công cụ thị trường hiện có hỗ trợ *profiling, parsing, cleansing, masking, matching, monitoring*, nhưng **thiếu tính năng xác thực dữ liệu (data validation)** hướng tới Data Warehouse và Data Mart — nơi xuất phát mọi quyết định kinh doanh.
5. **Thách thức về tính linh hoạt:** Dòng dữ liệu Big Data thay đổi nhanh và mỗi ngành nghề có các lỗi đặc thù khác nhau → không thể dùng một bộ luật hay một thuật toán cứng nhắc cho mọi doanh nghiệp.

---

## 3. Related Works & Research Gap (Nghiên cứu liên quan — Section I & III)

Nhóm tác giả khảo sát các hướng tiếp cận hiện có về làm sạch và phát hiện bất thường trên Big Data:

| Công trình | Tác giả / Năm | Phương pháp chính | Điểm mạnh | Hạn chế / Khoảng trống so với ACR |
|---|---|---|---|---|
| **[5]** | Cai & Zhu (2015) | Khung đánh giá chất lượng dữ liệu phân cấp (dimensions, characteristics, quality indicators) | Đánh giá động chất lượng dòng Big Data | Tập trung vào *đánh giá (assessment)*, chưa có kho quản trị và tự động chọn thuật toán sửa lỗi. |
| **[6]** | Immonen et al. (2015) | Đánh giá chất lượng dữ liệu mạng xã hội qua từng pha kiến trúc Big Data | Cung cấp dữ liệu đã xác thực theo thời gian thực | Chuyên biệt cho dữ liệu mạng xã hội, thiếu cơ chế mở rộng đa lĩnh vực. |
| **[7]** | Ahmad et al. (2017) | Thuật toán phát hiện bất thường thời gian thực không giám sát dựa trên **HTM (Hierarchical Temporal Memory)** | Mạnh về chuỗi thời gian streaming không cần nhãn | Chỉ giải quyết *phát hiện bất thường (anomaly detection)*, chưa quản lý danh mục lỗi & chọn chiến lược sửa lỗi. |
| **[8]** | Liu et al. (2016) | Khung làm sạch tương tác dựa trên **Data Association** (trích tập con liên quan nhất) & **Repairing** | Giảm khối lượng cần xử lý bằng cách liên kết đối tượng liên quan | Phụ thuộc tương tác thủ công, thiếu cơ chế học tự động hóa chọn thuật toán. |
| **[13]** | Oliveira et al. (2005) | Phân loại lỗi chất lượng dữ liệu bằng cây nhị phân (binary trees) | Hệ thống hóa taxonomy lỗi rõ ràng | Thiết kế cho CSDL truyền thống, chưa xử lý Big Data streaming. |
| **[14, 15]** | Ezeife & Ohanekwu (2005); Basha (2005) | Sử dụng **"tokens"** để phát hiện bản ghi trùng lặp trong Data Warehouse | Chính xác cho khử trùng lặp mức bản ghi (batch) | Chỉ giải quyết bài toán trùng lặp ở kho dữ liệu tĩnh. |
| **[16]** | Hasani (2017) | So sánh thực nghiệm các thuật toán phát hiện bất thường thời gian thực (MAD, RunMAD, Boxplot, Twitter ADVec, DBSCAN, ARIMA, MA...) | Cung cấp danh mục thuật toán nhanh cho streaming | Chỉ đánh giá từng thuật toán riêng lẻ, không có kiến trúc kho tích hợp và tự động lựa chọn theo ngữ cảnh. |

**Research Gap (Khoảng trống nghiên cứu):** Chưa có một **kho quản trị thống nhất, mở rộng động** vừa dùng được cho cả **Real-Time** lẫn **Batch**, vừa lưu trữ tri thức lỗi đặc thù từng doanh nghiệp, vừa cho phép **thêm/hoán đổi thuật toán làm sạch không cần sửa code** và **tự động học cách chọn thuật toán tốt nhất**.

---

## 4. Related Theory (Cơ sở lý thuyết — Section II)

- **4Vs của Big Data (Fig. 1, Ernst & Young [2]):** Volume, Velocity, Variety, **Veracity** (trọng tâm đóng góp của bài báo).
- **3 nhóm Framework xử lý dòng Big Data:**
  1. **Batch-only:** Apache Hadoop (HDFS, YARN/MapReduce, HBase, Pig, Hive — Fig. 2 [9]).
  2. **Stream-only:** Apache Storm, Apache Samza (xử lý từng item ngay khi đi vào).
  3. **Hybrid:** Apache Spark, Apache Flink, **Lambda Architecture** (Fig. 3 [10]: Batch Layer + Speed Layer + Serving Layer) đảm bảo khả năng mở rộng (scalability) và chịu lỗi (fault tolerance).
- **Metadata (Section III.A):** 3 loại Descriptive, Structural, Administrative [8, 11]; giúp cấu trúc hóa dòng dữ liệu IoT/Smart City và tăng tốc ra quyết định [12].

---

## 5. System Architecture — Automatic Clean Repository (ACR) (Section III)

### 5.1. Cơ chế xử lý 2 bước (Two-Step Error Management — Fig. 4)
Nhóm tác giả chia lỗi Big Data thành **2 loại** để xử lý theo **2 bước**:
- **Bước 1 — Xử lý Real-Time (mức kiểu dữ liệu / luồng):** Chặn và làm sạch lỗi trên từng dòng dữ liệu **trước khi** nó được phân mảnh (partitioned), nhân bản (replicated) hoặc đi vào pha **Map** trong hệ thống phân tán (Hadoop / Big ETL [17]). Ví dụ: *Missing value, Unknown date format, Noise*.
- **Bước 2 — Xử lý Batch (mức bản ghi / kho dữ liệu):** Làm sạch các lỗi ở cấp độ bản ghi (record-level) đã lưu trong **Data Warehouse**. Ví dụ: *Duplicate records*, chuẩn hóa lịch sử.

### 5.2. 8 khả năng cốt lõi của ACR (Section III, Fig. 5 & Fig. 6)
Kho ACR (phục vụ developer, designer và administrator) cho phép:
1. Tự động hóa việc chọn thuật toán sửa các lỗi thường xuyên đặc thù từng ngành.
2. Cập nhật động (dynamic update) các thuật toán làm sạch.
3. Dùng **cùng một kho** cho cả quản lý lỗi thời gian thực (real-time) và theo lô (batch).
4. Phát hiện thêm các lỗi đặc thù mới của từng lĩnh vực hoạt động.
5. **Xuất khẩu (export)** kho tri thức ACR sang doanh nghiệp khác cùng ngành.
6. Tùy biến việc sử dụng thuật toán tùy tính đa dạng của dữ liệu và nghiệp vụ.
7. Áp dụng **nhiều thuật toán lên cùng một lỗi** để so sánh, đánh giá hiệu quả [6].
8. Hỗ trợ sửa lỗi từ gốc ở thiết kế khái niệm của một số nguồn dữ liệu.

### 5.3. Thiết kế 4 Bảng cốt lõi của Kho ACR (Tables I–IV)

#### Table I — `TYPES OF BUSINESS-SPECIFIC DATA` (Lưu siêu dữ liệu & kiểu dữ liệu)
| Id_type_data | Name_Type | Size | Data_Target_Type |
|---|---|---|---|
| ID-TD1 | Images Data | *(kích thước)* | Unstructured |
| ID-TD2 | E-mails Data | *(kích thước)* | Semi Structured |
| ... | ... | ... | ... |
| ID-TDn | Date Data | *(kích thước)* | Structured |

*Vai trò:* Lưu các kiểu dữ liệu do Advisor xác định từ nguồn đa dạng để gắn lỗi đặc thù vào đúng kiểu dữ liệu.

#### Table II — `TYPES OF FLOW ERRORS AND THEIR FREQUENCIES` (Theo dõi lỗi & lọc lỗi thường xuyên)
| Id-Error | Name-Error | Err_Frequency | Id-Type-Data | Scope-Error |
|---|---|---|---|---|
| ID-ER1 | Missing value | 35% | ID-TDn | Real-Time |
| ID-ER2 | unknown date format | 40% | ID-TD1 | Batch |
| ... | ... | ... | ... | ... |
| ID-ERn | noise suppression | 20% | ID_IDn | Real-Time |

*Vai trò:* Lưu tần suất xuất hiện của từng lỗi. **Quy tắc lọc:** Một lỗi được xem là *thường xuyên (frequent)* nếu `Err_Frequency` vượt quá **ngưỡng (threshold)** nội bộ do Advisor định nghĩa. Trường `Scope-Error` phân tách lỗi xử lý ở **Real-Time** hay **Batch**.

#### Table III — `ERRORS THAT MISTAKES DECISION-MAKING` (Taxonomy lỗi ảnh hưởng ra quyết định — Fig. 7)
| Id-Error | Data_Target_Type | Id_type_data | Impact_Error (+/-) |
|---|---|---|---|
| ID-ER1 | US | ID-TD1 | + |
| ID-ER2 | SS | ID-TD1 | - |
| ID-ER3 | US | ID-TD2 | - |
| ID-ER | S | ID-TDn | + |

*Vai trò:* Gắn mỗi lỗi với nguồn dữ liệu (`S`: Structured, `SS`: Semi-Structured, `US`: Unstructured), kiểu dữ liệu và mức độ ảnh hưởng lên quyết định kinh doanh (`+` / `-`). Nhờ liên kết này, hệ thống tăng tốc xử lý thời gian thực vì chỉ giữ và xử lý các lỗi thực sự tác động tới miền nghiệp vụ.

#### Table IV — `HISTORY OF PROGRAM EXECUTION` (Lịch sử chạy thuật toán & nền tảng cho Learning Module)
| Id_Algo | Name_Algo | Impact_Algo (+/-) | Id-Error | Date_Exe |
|---|---|---|---|---|
| Id-Alg1 | MAD | + | ID-ER1 | *(ngày chạy)* |
| Id-Alg2 | RunMAD | + | ID-ER1 | *(ngày chạy)* |
| Id-Alg3 | Twitter ADVec | - | ID-ER2 | *(ngày chạy)* |
| Id-Algn | DBSCAN | + | ID-ERn | *(ngày chạy)* |

*Vai trò:* Ghi nhật ký thực thi của từng thuật toán và kết quả đánh giá tác động `Impact_Algo` (`+` là hiệu quả, `-` là không phù hợp). **Trường `Impact_Algo` chính là đầu vào giúp Learning Module tự động chọn thuật toán ở Giai đoạn 2.**

---

## 6. Methodology (Phương pháp luận — Section III.C, III.D, III.E)

### 6.1. Quy trình 2 Giai đoạn tiến hóa (Two-Stage Autonomy)
- **Giai đoạn 1 — Giám sát bởi Advisor (Supervised):** Chuyên gia nghiệp vụ (Advisor) cấu hình kiểu dữ liệu (Table I), định nghĩa ngưỡng lỗi thường xuyên (Table II), gán một hoặc nhiều thuật toán thử nghiệm cho mỗi loại lỗi, đánh giá kết quả và cập nhật `Impact_Algo (+/-)` vào Table IV.
- **Giai đoạn 2 — Tự trị nhờ Learning Module (Autonomous):** Khi lịch sử Table IV đã đủ dày, Learning Module tự động truy vấn và chọn thuật toán có tác động tích cực nhất cho từng loại lỗi & kiểu dữ liệu mà không cần Advisor can thiệp thủ công.

### 6.2. Thiết kế OOP theo Strategy Design Pattern (Fig. 8 & Fig. 9)
- Lớp `CONTEXT` liên kết lỏng (**weak coupling**) với giao diện `STRATEGY` (ví dụ: giao diện xử lý Missing Values).
- Các lớp cài đặt cụ thể như `TYPE_DATE_STRATEGY_IMPL_1`, `TYPE_TEXT_STRATEGY_IMPL_2` đóng gói từng biến thể thuật toán riêng biệt (phụ thuộc kiểu dữ liệu, ngôn ngữ lưu trữ, nghiệp vụ công ty).
- Tại thời điểm chạy (**runtime**, Fig. 9), khi dòng dữ liệu kiểu `Date` đi vào, mô hình tự động cấp phát đúng chiến lược xử lý `Date` mà **không phải sửa đổi mã nguồn của `CONTEXT` hay pipeline**.

### 6.3. Ví dụ mã giả điền giá trị thiếu (Section III.E, theo [18])
Với tập dữ liệu $D$ gồm $N$ bản ghi và $M$ thuộc tính ($M \times N$ ô):
1. Với mỗi cột $c = 1 \dots M$: tìm trung bình $A_m$, giá trị nhỏ nhất $\text{Min}(c)$ và lớn nhất $\text{Max}(c)$.
2. Duyệt từng ô $D(r, c)$ ($r = 1 \dots N$, $c = 1 \dots M$): nếu $D(r, c)$ không phải số (thiếu giá trị) → thay bằng một số ngẫu nhiên nằm trong khoảng $[\text{Min}(c),\ \text{Max}(c)]$.

*(Ghi chú học thuật nhỏ cho nhóm: Trong bản in gốc của bài báo, dòng điều kiện viết nhầm chỉ số `D(N,M)` thay vì `D(r,c)` và tính biến `Am` nhưng chưa dùng trong phép thay thế — đây là một lỗi đánh máy nhỏ trong bài báo gốc, rất hay để nhóm tinh ý nhận ra nếu được hỏi!)*

---

## 7. Đánh giá phản biện khoa học (Critical Review: Ưu điểm & Hạn chế)

### Ưu điểm của bài báo
- **Ý tưởng kiến trúc thực tế và dễ mở rộng:** Kết hợp Strategy Design Pattern + kho Metadata 4 bảng giúp tách biệt hoàn toàn logic pipeline Big Data với từng thuật toán làm sạch.
- **Thống nhất Real-Time & Batch:** Giải quyết bài toán "hai hệ thống rời rạc" bằng một kho tri thức chung gắn được vào Hadoop/Lambda/Big ETL.
- **Tính tái sử dụng theo ngành:** Khả năng *export* ACR sang doanh nghiệp cùng ngành giảm mạnh chi phí triển khai ban đầu.

### Hạn chế của bài báo gốc (điểm nhóm cần nói thẳng một cách khách quan)
1. **Chưa có thực nghiệm định lượng (No Empirical Evaluation):** Bài báo dừng ở mức mô hình khái niệm và mã giả; không có số liệu về độ chính xác (F1, RMSE), độ trễ (latency), thông lượng (throughput) hay kiểm thử phân tán thực tế.
2. **Learning Module chưa được hình thức hóa về mặt toán học:** Bài báo nêu ý tưởng dùng `Impact_Algo (+/-)` để tự động chọn thuật toán, nhưng chưa chỉ rõ thuật toán học cụ thể (ví dụ: Multi-Armed Bandit, Reinforcement Learning hay rule-based scoring) và chưa bàn cách xử lý **Concept Drift** (khi phân bố lỗi thay đổi theo thời gian).
3. **Độ tin cậy của bảng dữ liệu minh họa:** Một số ví dụ trong Table II/IV mang tính minh họa khái niệm (ví dụ gán `MAD` cho `ID-ER1 Missing value` trong Table IV dù MAD thực chất là thuật toán phát hiện ngoại lai).
4. **Hạn chế của mã giả Section III.E:** Điền giá trị ngẫu nhiên trong `[Min, Max]` bỏ qua tính liên tục của dữ liệu chuỗi thời gian — về mặt lý thuyết thống kê, cách làm này không giữ được xu hướng cục bộ (ví dụ giờ cao điểm khác ban đêm), nên dễ tạo ra giá trị điền lệch xa bối cảnh thực tế xung quanh.

> **Lưu ý minh bạch:** Nhóm không chạy PoC hay demo nào để đo các con số trên. Toàn bộ phần Experimental & Result Analysis trong gói tài liệu này là **phân tích phản biện dựa trên chính bài báo**, không có số liệu thực nghiệm tự tạo.

---

## 8. Bộ 12 câu hỏi phản biện & gợi ý trả lời (Q&A cho buổi thuyết trình)

1. **Hỏi:** *Bài báo gốc có chạy thực nghiệm không? Phần Experimental/Result Analysis của nhóm lấy nội dung từ đâu?*
   - **Đáp:** Bài báo gốc (Snineh et al., 2018) là bài báo đề xuất mô hình kiến trúc nên **chưa có thực nghiệm định lượng**; ở phần Conclusion tác giả nêu kế hoạch cài đặt trên bộ sinh sự kiện giao thông cao tốc thông minh **[19]** nhưng chưa thực hiện. Nhóm **không tự chạy PoC hay demo nào**; phần Experimental trình bày đúng mã giả và kế hoạch tác giả đề xuất, còn Result Analysis là phân tích phản biện dựa trên chính bài báo, có đối chiếu với kết quả thật của một nghiên cứu khác mà ACR trích dẫn (Hasani [16]).
2. **Hỏi:** *Tại sao tác giả lại chọn Strategy Design Pattern mà không viết lệnh `if-else` cho đơn giản?*
   - **Đáp:** Trong Big Data doanh nghiệp, số lượng kiểu dữ liệu và thuật toán làm sạch tăng liên tục theo ngành. Nếu dùng `if-else`, mỗi lần thêm thuật toán mới phải sửa code lõi của pipeline (vi phạm nguyên lý Open/Closed, dễ gây lỗi dây chuyền). Strategy Pattern tạo **weak coupling**: thêm chiến lược mới chỉ cần thêm 1 class mới triển khai interface `CleaningStrategy`, không đụng code cũ và hoán đổi được ngay ở runtime.
3. **Hỏi:** *Tại sao ACR lại chèn giữa Data Flow và pha Map của Hadoop?*
   - **Đáp:** Theo bài báo (Section III.D), làm sạch các lỗi mức luồng (missing value, sai định dạng ngày, nhiễu) **trước khi dữ liệu bị phân mảnh (partitioned) và nhân bản (replicated)** vào HDFS/Map giúp ngăn dữ liệu bẩn lan rộng trên toàn cụm, tiết kiệm băng thông lưu trữ và tránh làm sai lệch kết quả MapReduce phía sau.
4. **Hỏi:** *Sự khác nhau giữa Step 1 (Real-Time) và Step 2 (Batch) trong ACR là gì?*
   - **Đáp:** Step 1 xử lý lỗi ở **mức kiểu dữ liệu / từng phần tử luồng** (missing value, unknown date format, noise) với yêu cầu độ trễ cực thấp. Step 2 xử lý lỗi ở **mức bản ghi toàn cục** trong Data Warehouse (như khử bản ghi trùng lặp giữa nhiều nguồn bằng Smart Tokens [14, 15]), vốn cần nhìn toàn bộ tập dữ liệu lịch sử.
5. **Hỏi:** *Ngưỡng lỗi thường xuyên (Frequent Error Threshold) được chọn thế nào?*
   - **Đáp:** Bài báo quy định ngưỡng này do **Advisor** định nghĩa nội bộ tùy đặc thù ngành và năng lực tính toán; bài báo không nêu một con số cụ thể hay cách tính ngưỡng tối ưu. Nhóm không tự đặt hay đo ngưỡng này qua PoC nào.
6. **Hỏi:** *Nếu dữ liệu thay đổi quy luật (Concept Drift) ở Giai đoạn 2 thì Learning Module có bị chọn sai thuật toán cũ không?*
   - **Đáp:** Đây chính là hạn chế bài báo chưa đề cập sâu. Để khắc phục trong thực tế, cần dùng cửa sổ trượt trên lịch sử Table IV (chỉ tính trọng số cho $K$ batch gần nhất) hoặc dùng thuật toán **Multi-Armed Bandit (epsilon-greedy / UCB)** để hệ thống luôn dành một tỷ lệ nhỏ khám phá lại các chiến lược khác.
7. **Hỏi:** *`RandomRangeImputation` (mã giả Section III.E) có vấn đề gì so với các cách điền khuyết khác như Rolling Median?*
   - **Đáp:** Đây là phân tích lý thuyết, không phải kết quả đo của nhóm. Tốc độ giao thông cao tốc có tính chuỗi thời gian (giờ cao điểm thấp, ban đêm cao). Chọn ngẫu nhiên đều trong `[Min, Max]` bỏ qua ngữ cảnh lân cận nên có thể tạo sai số lớn. Rolling Median bám theo xu hướng cục bộ của dữ liệu gần nhất nên về mặt lý thuyết sẽ ổn định hơn — đây chính là lý do Strategy Pattern của ACR có giá trị: cho phép hoán đổi sang chiến lược phù hợp hơn mà không cần sửa code lõi.
8. **Hỏi:** *Tại sao `MovingAverage` thường có Recall thấp hơn `MAD` trong bài toán phát hiện nhiễu, xét về mặt lý thuyết thống kê?*
   - **Đáp:** Vì trung bình (Mean) và độ lệch chuẩn (Std) rất nhạy với ngoại lai (**masking effect**): khi trong cùng một cửa sổ có nhiều spike lớn, chúng kéo Mean và Std tăng vọt, khiến các spike nhỏ hơn không vượt qua ngưỡng $3\sigma$. Ngược lại, **MAD** dùng trung vị nên có điểm phá vỡ (breakdown point) tới 50%, miễn nhiễm hơn với nhiễu cực trị. Đây là kiến thức thống kê nền tảng, không phải số đo PoC của nhóm.
9. **Hỏi:** *Làm sao triển khai ACR ở quy mô Big Data thật (hàng triệu sự kiện/giây) với kiến thức đã học trong môn?*
   - **Đáp:** Có thể đưa dòng sự kiện qua **Apache Kafka**, chạy **PySpark Structured Streaming** làm Speed Layer (nhúng các Strategy thành UDF/Pandas UDF xử lý phân tán theo partition), lưu kho bảng ACR Tables I–IV trên **PostgreSQL/Redis** (cache nhanh) và **HDFS/Delta Lake** cho Batch Layer.
10. **Hỏi:** *Dữ liệu phi cấu trúc (Unstructured — ảnh, video) thì ACR xử lý thế nào?*
    - **Đáp:** Trong Table I, bài báo có khai báo `ID-TD1: Images Data (Unstructured)`, nhưng không nêu cụ thể thuật toán làm sạch ảnh. Với kiến trúc Strategy Pattern, doanh nghiệp có thể đóng gói các bộ lọc chất lượng ảnh/video (ví dụ: kiểm tra ảnh mờ, hỏng frame, mất metadata EXIF) thành các `Concrete Strategy` riêng cho kiểu `US`.
11. **Hỏi:** *Vai trò của Table III (`Impact_Error`) khác gì với Table IV (`Impact_Algo`)?*
    - **Đáp:** **Table III** đánh giá **lỗi nào có ảnh hưởng tới quyết định kinh doanh hay không** (để lọc bớt lỗi vô hại, tăng tốc real-time). **Table IV** đánh giá **thuật toán nào sửa lỗi đó có hiệu quả hay không** (để Learning Module tự động chọn thuật toán tối ưu).
12. **Hỏi:** *Nếu xuất khẩu (export) kho ACR sang doanh nghiệp khác cùng ngành, có rủi ro gì không?*
    - **Đáp:** Có 2 rủi ro: (1) **Schema & ngữ cảnh khác biệt** dù cùng ngành (cần pha hiệu chỉnh lại bởi Advisor của công ty nhận — warm-start thay vì plug-and-play hoàn toàn); và (2) **Bảo mật / quyền riêng tư** — chỉ được export Metadata, Taxonomy lỗi và Strategy code, tuyệt đối không kèm dữ liệu thô nhạy cảm của khách hàng.
