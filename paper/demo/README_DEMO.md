# Hướng dẫn chạy Demo Live — Automatic Clean Repository (ACR)

Demo này hiện thực hóa hoàn chỉnh mô hình **ACR (Automatic Clean Repository for Big Data)** từ bài báo:
> S. M. Snineh, M. Youssfi, O. Bouattane, A. Daaif, and O. E. K. Abra, *"Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR),"* IEEE ICMCS 2018, pp. 1–6. DOI: `10.1109/icmcs.2018.8525920`.

Đặc biệt, kịch bản dữ liệu **Smart Highway IoT Traffic Event Stream** (5.000 sự kiện giao thông cao tốc + 300 bản ghi trùng lặp batch) được xây dựng theo đúng hướng triển khai tương lai mà nhóm tác giả nêu ở **Section IV (Conclusion)** trích dẫn công trình **[19] (Daaif et al., 2017)**.

---

## 1. Cấu trúc thư mục `demo/`

- `acr_engine.py`: Lõi kiến trúc ACR gồm:
  - `ACRRepository` (SQLite): 4 bảng dữ liệu quản trị đúng theo **Table I, II, III, IV** của bài báo.
  - `CleaningStrategy` & `CleaningContext`: **Strategy Design Pattern** đúng theo **Fig. 8 & Fig. 9** (liên kết lỏng — weak coupling, thay đổi thuật toán ở runtime không sửa mã nguồn).
  - Các chiến lược làm sạch cụ thể:
    - **Missing Values (`ID-ER1`):** `RandomRangeImputationStrategy` (cài đặt nguyên bản mã giả **Section III.E**, Ref [18]), `MeanImputationStrategy`, `RollingMedianImputationStrategy`.
    - **Noise / Anomaly Detection (`ID-ER3`, Ref [16]):** `MADAnomalyStrategy`, `RunMADAnomalyStrategy`, `BoxplotIQRStrategy`, `MovingAverageAnomalyStrategy`.
    - **Unknown Date Format (`ID-ER2`, Fig. 9):** `StrictISODateStrategy`, `MultiFormatDateStrategy`.
    - **Batch Duplicate Records (`ID-ER4`, Refs [14, 15]):** `TokenDeduplicationStrategy`.
- `demo_main.py`: Kịch bản chạy end-to-end (sinh dữ liệu, thực nghiệm so sánh, mô phỏng 20 micro-batch Stage 1 → Stage 2, làm sạch Batch DW, xuất 4 biểu đồ 300 DPI).
- `data/`: Chứa 2 file CSV dữ liệu sinh ra (`smart_highway_events.csv`, `smart_highway_ground_truth.csv`).
- `outputs/`: Chứa SQLite DB (`acr_repository.db`), 4 bảng CSV (`table_*.csv`), `experiment_summary.json`, và 4 biểu đồ PNG độ phân giải cao.
- `requirements.txt`: Thư viện cần thiết (`numpy`, `pandas`, `matplotlib`).

---

## 2. Cách cài đặt & chạy (Chạy offline trong ~2 giây)

```bash
# Bước 1: Tạo môi trường ảo và cài thư viện (chỉ cần làm 1 lần trước buổi thuyết trình)
python3 -m venv .venv
source .venv/bin/activate        # Trên Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Bước 2: Chạy demo live trên lớp
python demo_main.py
```

---

## 3. Kịch bản thuyết minh Live Demo (2 phút — Người thực hiện: Phạm Ngọc Hoà)

1. **Mở đầu (20 giây):** Giới thiệu rằng bài báo gốc là mô hình kiến trúc chưa có thực nghiệm, chỉ nêu kế hoạch cài đặt trên bộ sinh sự kiện giao thông cao tốc thông minh **[19]**. Nhóm đã hiện thực hóa đúng kịch bản đó bằng Python + SQLite.
2. **Chạy `python demo_main.py` trên terminal (30 giây):**
   - Chỉ vào **Mục [1]**: 5.000 sự kiện IoT với 5 loại lỗi; ACR tự động phân loại theo **Table II** (ngưỡng 5% của Advisor) → giữ 4 lỗi thường xuyên (`ID-ER1`.. `ID-ER4`) và bỏ qua lỗi hiếm `ID-ER5` (1,06%).
   - Chỉ vào **Mục [2] (Benchmark Missing Values)**: So sánh mã giả **Section III.E** (`RandomRangeImputation`, RMSE = **23,79 km/h**) với `MeanImputation` (**13,19 km/h**) và `RollingMedianImputation` (**4,62 km/h**). Nhấn mạnh: *nhờ Strategy Pattern, ACR cho phép thay thế thuật toán ở runtime mà không sửa code pipeline!*
   - Chỉ vào **Mục [3] (Benchmark Anomaly Detection)**: `MAD` và `Boxplot_IQR` đạt F1 = **100%**, `RunMAD` đạt **98,3%**, vượt xa `MovingAverage` (**58,5%**).
3. **Mục [4] — Chuyển giao Stage 1 → Stage 2 & Batch DW (40 giây):**
   - Chỉ vào sự nhảy vọt chất lượng dữ liệu: từ **64,02%** (dữ liệu thô) → **90,72%** (Stage 1: Advisor thử nghiệm các chiến lược và ghi nhật ký `+/-` vào Table IV) → **99,97%** (Stage 2: Learning Module tự động chọn chiến lược tối ưu ở runtime, không cần can thiệp thủ công).
   - Tốc độ xử lý Real-Time đạt **~41.000+ sự kiện/giây** (~0,024 ms/sự kiện), cộng thêm Step 2 Batch DW loại chính xác **300/300** bản ghi trùng lặp trong **~8 ms**.
4. **Mở nhanh 1–2 biểu đồ trong `outputs/` (30 giây):**
   - Mở `fig2_missing_value_strategies_comparison.png` và `fig4_autonomous_learning_curve.png` để thầy và lớp thấy trực quan giá trị của Strategy Pattern và Learning Module.

---

## 4. Ý nghĩa 4 biểu đồ trong `outputs/`

| File biểu đồ | Nội dung trực quan | Gắn vào Slide |
|---|---|---|
| `fig1_error_profile_and_frequency.png` | Tần suất 5 loại lỗi trong Table II so với ngưỡng 5% của Advisor & phân tách Scope Real-Time / Batch | Slide Data / Experimental |
| `fig2_missing_value_strategies_comparison.png` | So sánh RMSE/MAE & đường tái tạo chuỗi thời gian giữa Random Range (Sec III.E) vs Mean vs Rolling Median | Slide Result Analysis |
| `fig3_anomaly_detection_benchmark.png` | So sánh Precision / Recall / F1-Score và độ trễ (ms) của 4 thuật toán phát hiện nhiễu (MAD, RunMAD, Boxplot, MA) | Slide Result Analysis |
| `fig4_autonomous_learning_curve.png` | Đường cong tiến hóa chất lượng dữ liệu qua 20 micro-batch từ Stage 1 (Advisor) sang Stage 2 (Autonomous) | Slide Result Analysis / Demo |
