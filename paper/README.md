# Gói tài liệu thuyết trình bài báo — Môn học Big Data (FSB)

**Bài thuyết trình này không dùng code, không demo, không có PoC riêng của nhóm.** Toàn bộ nội dung — kể cả Experimental và Result Analysis — chỉ dựa trên chính bài báo gốc: trình bày đúng những gì tác giả đề xuất, và phản biện thẳng vào những gì bài báo còn thiếu (không có thực nghiệm định lượng). Không có thư mục `demo/` hay bất kỳ file code nào trong gói này.

## 1. Thông tin bài báo nghiên cứu
- **Tên bài báo:** *Real-time management model for frequent Big Data errors — Automatic Clean Repository For Big Data (ACR)*
- **Nhóm tác giả:** Sidi Mohamed Snineh, Mohamed YOUSSFI, Omar BOUATTANE, Abdelaziz Daaif, Oum El Kheir ABRA (Laboratory SSDIA, ENSET Mohammedia, University Hassan II of Casablanca, Morocco)
- **Hội nghị:** *2018 6th International Conference on Multimedia Computing and Systems (ICMCS)*, May 2018, IEEE, pp. 1–6
- **DOI:** `10.1109/icmcs.2018.8525920`

## 2. Thành viên nhóm & Phân công (13 Slides)

Kịch bản chi tiết (`docs/03`) viết theo giọng chia sẻ kiến thức, dài hơn bản tóm tắt gạch đầu dòng. Nếu đọc nguyên văn mất **~37 phút**, vượt khung 20–25 phút — xem lưu ý trong `docs/03` về cách nói ngắn lại thay vì đọc nguyên văn (thời lượng "nói thật" ước tính bên dưới).

| Thành viên | Email FSB | Phụ trách | Thời lượng khi nói thật |
|---|---|---|---|
| **Phạm Ngọc Hoà** | `hoa25MS13299@fsb.edu.vn` | Slide 1–5: Cover, Problem & Motivation, Related Works, Related Theory | ~4,0 phút |
| **Nguyễn Văn Vũ** | `vu25MS13298@fsb.edu.vn` | Slide 6–8: Data & Metadata, System Architecture, System Detail | ~3,0 phút |
| **Nguyễn Công Trọng** | `trong25MS13297@fsb.edu.vn` | Slide 9–10: Methodology, Experimental | ~2,5 phút |
| **Dương Long Sơn** | `son25MS13300@fsb.edu.vn` | Slide 11–13: Result Analysis, Conclusion/Future Work, References & Q&A | ~2,5 phút |

Chi tiết kịch bản lời nói từng slide: xem `docs/03_Phan_chia_cong_viec_va_Script_thuyet_trinh.md`.

## 3. Cấu trúc thư mục gói tài liệu
```
paper/
├── README.md                                              # Tổng quan gói tài liệu & hướng dẫn nhanh
├── slides/
│   ├── acr-bigdata-presentation-v1.pptx                   # 13 slide, đủ 9 mục yêu cầu, không code/demo
│   └── acr-bigdata-presentation-v1.pdf                    # Bản xuất PDF để xem nhanh / in
└── docs/
    ├── 01_Kien_thuc_nen_tang.md                           # Kiến thức nền tảng (4Vs, Hadoop/Spark/Lambda, Metadata, MAD, Strategy Pattern, Glossary)
    ├── 02_Giai_thich_chi_tiet_bai_bao.md                  # Phân tích chi tiết từng phần bài báo, Tables I-IV, phản biện & Q&A
    └── 03_Phan_chia_cong_viec_va_Script_thuyet_trinh.md   # Phân công chi tiết & kịch bản lời nói cho 4 thành viên
```

## 4. Nội dung 13 slide (thuần phân tích bài báo, không có PoC)

| # | Nội dung | Mục yêu cầu của thầy |
|---|---|---|
| 1 | Cover + phân công | — |
| 2 | Problem & Motivation | Problem & Motivation |
| 3 | Ví dụ dữ liệu bẩn (minh họa của nhóm, không phải dữ liệu bài báo) | Problem & Motivation |
| 4 | Related Works | Related Works (Ref) |
| 5 | Related Theory | Related theory |
| 6 | Data & Metadata | Data |
| 7 | System Architecture | System |
| 8 | System Detail (Tables I–IV) | System |
| 9 | Methodology (Strategy Pattern) | Methodology |
| 10 | Experimental — thiết kế thực nghiệm mà bài báo *đề xuất* (mã giả III.E, bảng minh họa, kế hoạch [19]), chưa triển khai | Experimental |
| 11 | Result Analysis — phân tích phản biện: điểm mạnh + 4 hạn chế bài báo chưa giải quyết | Result analysis |
| 12 | Conclusion & Future Work | Conclusion & Future work |
| 13 | References & Q&A | — |

**Lưu ý minh bạch:** bài báo gốc không công bố thực nghiệm số liệu nào. Slide 10 trình bày đúng những gì tác giả *đề xuất sẽ làm* (chưa triển khai); slide 11 là phân tích phản biện dựa trên chính bài báo, có đối chiếu với một kết quả thật của nghiên cứu khác mà ACR trích dẫn (Hasani [16]) — ghi rõ đó là kết quả của [16], không phải của ACR.
