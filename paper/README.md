# Gói tài liệu thuyết trình & Code Demo — Môn học Big Data (FSB)

## 1. Thông tin bài báo nghiên cứu
- **Tên bài báo:** *Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)*
- **Nhóm tác giả:** Sidi Mohamed Snineh, Mohamed YOUSSFI, Omar BOUATTANE, Abdelaziz Daaif, Oum El Kheir ABRA (Laboratory SSDIA, ENSET Mohammedia, University Hassan II of Casablanca, Morocco)
- **Hội nghị:** *2018 6th International Conference on Multimedia Computing and Systems (ICMCS)*, May 2018, IEEE, pp. 1–6
- **DOI:** `10.1109/icmcs.2018.8525920`

## 2. Thành viên nhóm & Phân công (Tổng thời lượng: 13,5 phút / 14 Slides)
| Thành viên | Email FSB | Phụ trách | Thời lượng |
|---|---|---|---|
| **Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Slide 1–4: Title, Problem & Motivation, Related Works, Related Theory | 3,0 phút |
| **Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Slide 5–7: Data/Metadata Taxonomy, System Architecture ACR, 4 Core Tables & 2-Stage Autonomy | 3,0 phút |
| **Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Slide 8–10: Methodology (Strategy Pattern), Experimental Setup & **Live Demo** | 4,5 phút |
| **Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | Slide 11–14: Result Analysis (1/2 & 2/2), Conclusion/Future Work, References & Q&A | 3,0 phút |

## 3. Cấu trúc thư mục gói tài liệu
```
big-data-paper-package/
├── README.md                                              # Tổng quan gói tài liệu & hướng dẫn nhanh
├── slide-blueprint.md                                     # Dàn ý chi tiết 14 slides (đủ 9/9 mục yêu cầu)
├── docs/
│   ├── 01_Kien_thuc_nen_tang.md                           # Kiến thức nền tảng (4Vs, Hadoop/Spark/Lambda, Metadata, MAD, Strategy Pattern, Glossary)
│   ├── 02_Giai_thich_chi_tiet_bai_bao.md                  # Phân tích chi tiết từng phần bài báo, Tables I-IV, phản biện & 12 câu Q&A
│   └── 03_Phan_chia_cong_viec_va_Script_thuyet_trinh.md   # Phân công chi tiết & kịch bản lời nói cho 4 thành viên (13,5 phút)
└── demo/
    ├── README_DEMO.md                                     # Hướng dẫn cài đặt, chạy và thuyết minh Live Demo (2 phút)
    ├── requirements.txt                                   # Thư viện Python (numpy, pandas, matplotlib)
    ├── acr_engine.py                                      # Lõi ACR (SQLite 4 bảng Tables I-IV + Strategy Design Pattern + 10 thuật toán)
    ├── demo_main.py                                       # Script chạy end-to-end kịch bản Smart Highway IoT Stream (Ref [19])
    ├── data/                                              # Dữ liệu mẫu sinh ra (5.000 sự kiện + Ground Truth)
    └── outputs/                                           # SQLite DB, 4 bảng CSV, experiment_summary.json & 4 biểu đồ PNG 300 DPI
```

## 4. Chạy nhanh Code Demo (Offline ~2 giây)
```bash
cd demo
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python demo_main.py
```
