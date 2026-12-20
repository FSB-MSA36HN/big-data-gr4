# -*- coding: utf-8 -*-
"""Sinh bộ slide 15 trang: python3 slides/build_slides.py  (chạy từ thư mục gốc dự án)"""
import os
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "slides", "sentiment-analysis-spark-final-v1.pptx")
FONT = "Arial"
INK, AMB, SUB, WHITE = "292A3C", "FC9F1F", "4A5568", "FFFFFF"
LIGHT, LINE, RED, GRN = "F4F5F9", "DDE0EA", "D64545", "2F9E6E"
AMBL = "FFF3DF"

MEM = {
 "trong": ("Nguyễn Công Trọng", "trong25MS13297@fsb.edu.vn", "Slides 1–3"),
 "vu": ("Nguyễn Văn Vũ", "vu25MS13298@fsb.edu.vn", "Slides 4–6"),
 "hoa": ("Phạm Ngọc Hoà", "hoa25MS13299@fsb.edu.vn", "Slides 7–8, 13 (Live Demo)"),
 "son": ("Dương Long Sơn", "son25MS13300@fsb.edu.vn", "Slides 9–12, 14–15"),
}
def rgb(h): return RGBColor.from_string(h)

prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
BLANK = prs.slide_layouts[6]

def rect(s, x, y, w, h, fill=None, line=None, shape=MSO_SHAPE.RECTANGLE, lw=0.75, radius=None):
    sh = s.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if fill: sh.fill.solid(); sh.fill.fore_color.rgb = rgb(fill)
    else: sh.fill.background()
    if line: sh.line.color.rgb = rgb(line); sh.line.width = Pt(lw)
    else: sh.line.fill.background()
    sh.shadow.inherit = False
    if radius is not None and shape == MSO_SHAPE.ROUNDED_RECTANGLE:
        sh.adjustments[0] = radius
    return sh

def text(s, x, y, w, h, paras, size=14, color=INK, bold=False, align=PP_ALIGN.LEFT,
         anchor=MSO_ANCHOR.TOP, shape=None, spacing=None):
    """paras: str | list of (str | list of runs). run = (text, {size,color,bold})"""
    if shape is None:
        shape = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = shape.text_frame; tf.word_wrap = True
    tf.margin_left = tf.margin_right = Inches(0.08); tf.margin_top = tf.margin_bottom = Inches(0.04)
    tf.vertical_anchor = anchor
    if isinstance(paras, str): paras = [paras]
    for i, p in enumerate(paras):
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        para.alignment = align
        if spacing: para.space_after = Pt(spacing)
        runs = p if isinstance(p, list) else [(p, {})]
        for t, o in runs:
            r = para.add_run(); r.text = t
            r.font.name = FONT; r.font.size = Pt(o.get("size", size))
            r.font.bold = o.get("bold", bold); r.font.color.rgb = rgb(o.get("color", color))
    return shape

def card(s, x, y, w, h, title, body, tcolor=INK, fill=LIGHT, accent=AMB, tsize=14, bsize=12, line=None):
    rect(s, x, y, w, h, fill, line)
    rect(s, x, y, 0.07, h, accent)
    text(s, x + 0.15, y + 0.06, w - 0.25, 0.4, title, tsize, tcolor, True)
    if body:
        text(s, x + 0.15, y + 0.46, w - 0.25, h - 0.5, body, bsize, SUB)

def kpi(s, x, y, w, h, val, lab, fill=LIGHT, vcol=INK, vsize=26, lsize=11, lcol=SUB):
    rect(s, x, y, w, h, fill)
    rect(s, x, y, w, 0.06, AMB)
    text(s, x, y + 0.12, w, h * 0.55, val, vsize, vcol, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)
    text(s, x, y + h * 0.58, w, h * 0.4, lab, lsize, lcol, False, PP_ALIGN.CENTER)

def pic(s, name, x, y, bw, bh, align="center"):
    path = os.path.join(ROOT, "outputs", name)
    iw, ih = Image.open(path).size
    r = min(bw / iw, bh / ih); w, h = iw * r, ih * r
    px = x + (bw - w) / 2 if align == "center" else x
    py = y + (bh - h) / 2
    rect(s, px - 0.04, py - 0.04, w + 0.08, h + 0.08, WHITE, LINE)
    s.shapes.add_picture(path, Inches(px), Inches(py), Inches(w), Inches(h))
    return px, py, w, h

def table(s, x, y, w, colw, rows, rh=0.36, size=11, head=INK, hl=None, aligns=None):
    n, m = len(rows), len(rows[0])
    gt = s.shapes.add_table(n, m, Inches(x), Inches(y), Inches(w), Inches(rh * n))
    tb = gt.table
    tblPr = gt._element.graphic.graphicData.tbl.tblPr
    tblPr.set("firstRow", "0"); tblPr.set("bandRow", "0")
    sid = tblPr.find("{http://schemas.openxmlformats.org/drawingml/2006/main}tableStyleId")
    if sid is not None: sid.text = "{2D5ABB26-0587-4C30-8999-92F81FD0307C}"  # No Style, No Grid
    tot = sum(colw)
    for j, cw in enumerate(colw): tb.columns[j].width = Inches(w * cw / tot)
    for i in range(n):
        tb.rows[i].height = Inches(rh)
        for j in range(m):
            c = tb.cell(i, j); c.margin_left = c.margin_right = Inches(0.08)
            c.margin_top = c.margin_bottom = Inches(0.03)
            c.vertical_anchor = MSO_ANCHOR.MIDDLE
            c.fill.solid()
            if i == 0: c.fill.fore_color.rgb = rgb(head)
            elif hl and i in hl: c.fill.fore_color.rgb = rgb(AMBL)
            else: c.fill.fore_color.rgb = rgb(LIGHT if i % 2 == 0 else WHITE)
            tf = c.text_frame; tf.word_wrap = True
            p = tf.paragraphs[0]
            if aligns: p.alignment = aligns[j]
            r = p.add_run(); r.text = str(rows[i][j]); r.font.name = FONT; r.font.size = Pt(size)
            r.font.bold = (i == 0) or (hl and i in hl and j == 0)
            r.font.color.rgb = rgb(WHITE if i == 0 else INK)
    return tb

def base(n, title, who, kicker=None):
    s = prs.slides.add_slide(BLANK)
    rect(s, 0, 0, 13.333, 0.12, INK)
    rect(s, 0, 0, 1.2, 0.12, AMB)
    if kicker:
        text(s, 0.45, 0.25, 8, 0.3, kicker.upper(), 11, AMB, True)
    text(s, 0.45, 0.5, 10.2, 0.8, title, 24, INK, True, anchor=MSO_ANCHOR.TOP)
    pill(s, who)
    # footer
    rect(s, 0.5, 7.0, 12.33, 0.01, LINE)
    text(s, 0.45, 7.05, 6, 0.3, "Big Data Final Project · FSB", 10, SUB)
    text(s, 11.4, 7.05, 1.5, 0.3, f"{n} / 15", 10, SUB, True, PP_ALIGN.RIGHT)
    return s

def pill(s, who, dark=False):
    name = MEM[who][0]
    sh = rect(s, 10.55, 0.3, 2.33, 0.5, AMBL if not dark else "3A3B52", shape=MSO_SHAPE.ROUNDED_RECTANGLE, radius=0.5)
    text(s, 0, 0, 0, 0, [[("TRÌNH BÀY\n", {"size": 8, "color": AMB, "bold": True}),
                           (name, {"size": 11, "color": INK if not dark else WHITE, "bold": True})]],
         shape=sh, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)

def notes(s, t): s.notes_slide.notes_text_frame.text = t

# ---------------- 1. COVER ----------------
s = prs.slides.add_slide(BLANK)
rect(s, 0, 0, 13.333, 7.5, INK)
rect(s, 0, 0, 0.35, 7.5, AMB)
text(s, 0.9, 0.55, 8, 0.4, "ĐỒ ÁN CUỐI KHÓA · MÔN BIG DATA · FSB", 13, AMB, True)
text(s, 0.9, 1.15, 11.2, 2.1, "PHÂN TÍCH CẢM XÚC KHÁCH HÀNG THƯƠNG MẠI ĐIỆN TỬ PHÂN TÁN VỚI APACHE SPARK",
     36, WHITE, True)
text(s, 0.9, 3.2, 11, 0.5, "Sentiment Analysis with PySpark MLlib — từ RDD & Spark SQL đến Pipeline, Cross-Validation và Live Demo",
     16, "C9CCE0")
for i, b in enumerate(["PySpark RDD", "Spark SQL", "MLlib Pipeline", "Cross-Validation"]):
    sh = rect(s, 0.9 + i * 2.1, 4.0, 1.9, 0.45, None, AMB, MSO_SHAPE.ROUNDED_RECTANGLE, 1.25, 0.5)
    text(s, 0, 0, 0, 0, b, 12, AMB, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
for i, k in enumerate(["trong", "vu", "hoa", "son"]):
    nm, em, sl = MEM[k]
    x = 0.9 + i * 3.0
    rect(s, x, 5.0, 2.85, 1.2, "34354C")
    rect(s, x, 5.0, 2.85, 0.05, AMB)
    text(s, x + 0.05, 5.1, 2.75, 0.4, nm, 14, WHITE, True)
    text(s, x + 0.05, 5.5, 2.75, 0.3, em, 9.5, "C9CCE0")
    text(s, x + 0.05, 5.8, 2.75, 0.3, sl, 10, AMB, True)
text(s, 0.9, 6.7, 9, 0.35, "Apache Spark 3.5.5 • PySpark • 12/2026", 12, "C9CCE0")
text(s, 8.5, 6.7, 4.4, 0.35, "Big Data Final Project · FSB     1 / 15", 11, "C9CCE0", align=PP_ALIGN.RIGHT)
pill(s, "trong", dark=True)
notes(s, "Nguyễn Công Trọng — mở đầu (0:00–0:30).")

# ---------------- 2. PROBLEM ----------------
s = base(2, "Phân tích cảm xúc đánh giá TMĐT ở quy mô Big Data", "trong", "Bài toán & động lực")
vs = [("Volume", "Hàng triệu bình luận tích lũy"), ("Variety", "Văn bản phi cấu trúc + metadata có cấu trúc"),
      ("Velocity", "Đỉnh mùa vụ Q4 gấp 2,3×"), ("Veracity", "Phủ định, tương phản, mỉa mai, ~4% nhiễu nhãn")]
for i, (a, b) in enumerate(vs):
    x, y = 0.5 + (i % 2) * 3.55, 1.55 + (i // 2) * 2.7
    rect(s, x, y, 3.4, 2.5, LIGHT)
    text(s, x, y + 0.3, 3.4, 0.7, a[0], 48, AMB, True, PP_ALIGN.CENTER)
    text(s, x, y + 1.1, 3.4, 0.4, a, 18, INK, True, PP_ALIGN.CENTER)
    text(s, x + 0.15, y + 1.55, 3.1, 0.8, b, 13, SUB, align=PP_ALIGN.CENTER)
text(s, 0.5, 1.15, 7, 0.35, "Big Data 4Vs trong đánh giá sản phẩm", 13, SUB, True)
text(s, 7.9, 1.15, 5, 0.35, "Vì sao cần Spark?", 13, SUB, True)
card(s, 7.9, 1.55, 4.95, 1.35, "Giới hạn hệ thống đơn máy",
     "pandas / scikit-learn dễ tràn RAM khi dữ liệu tăng; cần cảnh báo sớm chất lượng sản phẩm.", bsize=12)
text(s, 7.9, 3.05, 5, 0.35, "4 mục tiêu của đồ án", 13, SUB, True)
for i, g in enumerate(["EDA phân tán bằng RDD & Spark SQL", "Pipeline MLlib chống rò rỉ dữ liệu",
                       "So sánh 4 mô hình + Cross-Validation", "Live Demo & cảnh báo đột biến tiêu cực"]):
    y = 3.45 + i * 0.8
    c = rect(s, 7.9, y, 0.55, 0.55, AMB, shape=MSO_SHAPE.OVAL)
    text(s, 0, 0, 0, 0, str(i + 1), 16, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=c)
    text(s, 8.6, y, 4.3, 0.55, g, 14, INK, True, anchor=MSO_ANCHOR.MIDDLE)

# ---------------- 3. SPARK vs MR ----------------
s = base(3, "Vì sao Spark? So sánh với MapReduce & bản đồ giáo trình", "trong", "Nền tảng Big Data")
rows = [["Tiêu chí", "Hadoop MapReduce", "Apache Spark"],
        ["Lưu trữ trung gian", "Ghi đĩa (HDFS) sau mỗi pha Map/Reduce", "In-Memory, đồ thị DAG"],
        ["ML lặp (LR, CV)", "Chậm: Disk I/O mỗi vòng lặp", "Nhanh hơn 10–100×"],
        ["Mô hình thực thi", "Eager, từng job rời rạc", "Lazy Evaluation, tối ưu cả kế hoạch"],
        ["Hệ sinh thái", "Chủ yếu Batch", "Thống nhất Batch / SQL / ML / Streaming"]]
table(s, 0.5, 1.45, 12.33, [2.2, 4.8, 5.3], rows, rh=0.5, size=13)
text(s, 0.5, 4.15, 12, 0.35, "Ánh xạ 4 khối giáo trình vào đồ án", 13, SUB, True)
blk = [("1", "Big Data / Spark Core", "4Vs, kiến trúc, DAG"), ("2", "PySpark RDD", "WordCount phân tán"),
       ("3", "DataFrame & Spark SQL", "Schema, EDA, truy vấn"),
       ("4", "pyspark.ml", "TF-IDF, OHE, Bucketizer, Regularization, Pipeline, CV, Ensembles")]
for i, (n_, a, b) in enumerate(blk):
    x = 0.5 + i * 3.1
    rect(s, x, 4.55, 2.85, 2.15, INK if i == 3 else LIGHT)
    text(s, x + 0.1, 4.6, 0.8, 0.6, n_, 30, AMB, True)
    text(s, x + 0.1, 5.2, 2.65, 0.4, a, 14, WHITE if i == 3 else INK, True)
    text(s, x + 0.1, 5.65, 2.65, 1.0, b, 12, "C9CCE0" if i == 3 else SUB)
    if i < 3:
        text(s, x + 2.85, 5.3, 0.25, 0.4, "›", 24, AMB, True, PP_ALIGN.CENTER)

# ---------------- 4. DATASET ----------------
s = base(4, "Bộ dữ liệu benchmark & nguyên tắc chống rò rỉ", "vu", "Thiết kế dữ liệu")
ks = [("25.000", "đánh giá"), ("6,14 MB", "dung lượng"), ("6", "danh mục"), ("24 tháng", "2024–2025"), ("100%", "offline, tái lập")]
for i, (a, b) in enumerate(ks):
    kpi(s, 0.5 + i * 2.5, 1.4, 2.33, 1.15, a, b, vsize=24)
rows = [["Cột (StructType)", "Vai trò"],
        ["review_id", "Định danh"], ["product_category", "Feature · OHE"],
        ["verified_purchase", "Feature · OHE"], ["review_date", "Phân tích mùa vụ"],
        ["helpful_votes", "Feature số"], ["review_text", "Feature · TF-IDF"],
        ["sentiment_label", "Nhãn (0/1)"], ["rating (1–5 sao)", "LOẠI BỎ — chống Target Leakage"]]
tb = table(s, 0.5, 2.85, 6.3, [2.6, 3.7], rows, rh=0.42, size=11.5, hl=[8])
for j in range(2):
    for r in tb.cell(8, j).text_frame.paragraphs[0].runs: r.font.color.rgb = rgb(RED); r.font.bold = True
text(s, 7.2, 2.85, 5.6, 0.35, "Độ khó NLP được mô phỏng", 13, SUB, True)
bars = [("Rõ ràng", 66, INK), ("Tương phản", 18, AMB), ("Phủ định", 9.5, AMB), ("Mỉa mai / tinh tế", 5.5, AMB), ("Nhiễu nhãn", 4, RED)]
labs = ["66%", "18%", "9–10%", "5–6%", "~4%"]
for i, (a, v, c) in enumerate(bars):
    y = 3.35 + i * 0.68
    text(s, 7.2, y, 1.9, 0.45, a, 12, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    rect(s, 9.1, y + 0.08, 3.1, 0.3, LIGHT)
    rect(s, 9.1, y + 0.08, max(3.1 * v / 66, 0.12), 0.3, c)
    text(s, 12.2, y, 0.8, 0.45, labs[i], 12, INK, True, anchor=MSO_ANCHOR.MIDDLE)

# ---------------- 5. EDA ----------------
s = base(5, "Khám phá dữ liệu phân tán với Spark SQL", "vu", "EDA Dashboard")
pic(s, "fig1_eda_sentiment_and_categories.png", 0.5, 1.3, 8.2, 5.55)
cs = [("Lớp nhãn", "58,72% Positive (14.679) vs 41,28% Negative (10.321). Review tiêu cực nhận nhiều helpful_votes hơn (4,45 vs 3,85)."),
      ("Danh mục rủi ro", "Fashion & Apparel (53,6% Pos) và Electronics (56,2%) thấp nhất; Books & Media cao nhất (67,3%)."),
      ("Xác minh & mùa vụ", "Verified Purchase tích cực hơn +7,05% (60,0% vs 53,0%). Đỉnh 1.951 review tháng 12/2025.")]
for i, (a, b) in enumerate(cs):
    card(s, 9.0, 1.3 + i * 1.88, 3.85, 1.75, a, b, bsize=12.5)

# ---------------- 6. RDD ----------------
s = base(6, "Đếm từ phân tán bằng PySpark RDD", "vu", "RDD WordCount")
ch = ["filter", "flatMap", "map(w, 1)", "reduceByKey", "sortBy"]
for i, c in enumerate(ch):
    x = 0.5 + i * 1.95
    sh = rect(s, x, 1.45, 1.75, 0.5, INK, shape=MSO_SHAPE.ROUNDED_RECTANGLE, radius=0.3)
    text(s, 0, 0, 0, 0, c, 12, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
    if i < 4: text(s, x + 1.72, 1.45, 0.25, 0.5, "›", 20, AMB, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)
text(s, 10.3, 1.4, 2.6, 0.6, [[("1,62 s", {"size": 22, "bold": True, "color": AMB}), ("  · 25.000 văn bản", {"size": 11, "color": SUB})]], anchor=MSO_ANCHOR.MIDDLE)
pic(s, "fig2_top_words_rdd_comparison.png", 0.5, 2.2, 8.9, 4.65)
card(s, 9.7, 2.2, 3.15, 2.3, "Phát hiện then chốt",
     "Từ “good” xuất hiện 1.574 lần trong đánh giá TIÊU CỰC (vd. “not good”).", bsize=14)
card(s, 9.7, 4.65, 3.15, 2.2, "Quyết định kỹ thuật",
     "Giữ lại 26 từ phủ định trong StopWordsRemover tùy biến.", accent=RED, bsize=14)

# ---------------- 7. ARCHITECTURE ----------------
s = base(7, "Kiến trúc end-to-end trên Apache Spark 3.5.5", "hoa", "Kiến trúc hệ thống")
tiers = [("1", "Ingestion", "SparkSession + StructType tường minh; loại bỏ cột rating"),
         ("2", "Dual EDA", "PySpark RDD (WordCount) + Spark SQL (4 truy vấn)"),
         ("3", "Anti-Leakage Split", "Chia 80/20: 20.125 Train / 4.875 Test"),
         ("4", "Pipeline 11 stage", "pyspark.ml.Pipeline + 3-fold CrossValidator"),
         ("5", "Serving", "PipelineModel đã lưu + giám sát micro-batch")]
for i, (n_, a, b) in enumerate(tiers):
    y = 1.4 + i * 0.98
    hi = i == 3
    rect(s, 0.5, y, 8.3, 0.85, INK if hi else LIGHT)
    c = rect(s, 0.65, y + 0.15, 0.55, 0.55, AMB, shape=MSO_SHAPE.OVAL)
    text(s, 0, 0, 0, 0, n_, 16, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=c)
    text(s, 1.35, y + 0.05, 3.0, 0.75, a, 15, WHITE if hi else INK, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 4.2, y + 0.05, 4.5, 0.75, b, 12, "C9CCE0" if hi else SUB, anchor=MSO_ANCHOR.MIDDLE)
    if i < 4: text(s, 4.4, y + 0.76, 0.5, 0.25, "▼", 10, AMB, True, PP_ALIGN.CENTER)
kpi(s, 9.2, 1.4, 3.65, 1.5, "1 mã nguồn", "chạy nguyên bản từ local[*] đến YARN / Kubernetes", vsize=22)
kpi(s, 9.2, 3.1, 1.75, 1.5, "20.125", "dòng Train", vsize=22)
kpi(s, 11.1, 3.1, 1.75, 1.5, "4.875", "dòng Test", vsize=22)
card(s, 9.2, 4.8, 3.65, 1.95, "Tái lập 100%", "Dữ liệu offline, schema cố định, model lưu thành PipelineModel dùng lại cho suy luận.", bsize=13.5)

# ---------------- 8. PIPELINE ----------------
s = base(8, "Watertight Pipeline 11 giai đoạn", "hoa", "Kỹ thuật đặc trưng")
def chips(y, label, items, col):
    text(s, 0.5, y, 2.0, 0.9, label, 14, col, True, anchor=MSO_ANCHOR.MIDDLE)
    w = 1.62
    for i, t in enumerate(items):
        x = 2.4 + i * (w + 0.1)
        sh = rect(s, x, y + 0.05, w, 0.8, LIGHT, col, MSO_SHAPE.ROUNDED_RECTANGLE, 1.25, 0.15)
        text(s, 0, 0, 0, 0, t, 9.5, INK, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
chips(1.45, "Luồng NLP", ["regexp_replace", "Tokenizer", "StopWordsRemover\n(giữ 26 từ phủ định)", "HashingTF\n(1024)", "IDF\n(minDocFreq=5)"], AMB)
chips(2.6, "Luồng Metadata", ["StringIndexer", "OneHotEncoder\n(category, verified)", "Bucketizer\n(word_count 0–20–35–50–∞)", "helpful_votes", "exclamation_count"], "5B6EE1")
sh = rect(s, 2.4, 3.85, 8.3, 0.65, INK, shape=MSO_SHAPE.ROUNDED_RECTANGLE, radius=0.2)
text(s, 0, 0, 0, 0, "VectorAssembler  →  Classifier (LR / DT / RF / GBT)", 15, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
text(s, 6.2, 3.5, 0.6, 0.35, "▼", 12, AMB, True, PP_ALIGN.CENTER)
sh = rect(s, 0.5, 4.95, 12.33, 1.8, AMBL, AMB, lw=1.5)
text(s, 0.7, 5.0, 11.9, 0.5, "ANTI-LEAKAGE GUARANTEE", 14, AMB, True)
text(s, 0.7, 5.45, 11.9, 1.2, ["Toàn bộ 11 stage chỉ .fit() trên tập Train (20.125 dòng) — không bao giờ nhìn thấy tập Test (4.875 dòng).",
                             "Cột rating bị loại khỏi feature; từ phủ định (not, no, never, didn't…) được giữ lại để bắt đúng ngữ nghĩa."], 16, INK, spacing=4)

# ---------------- 9. MODELS ----------------
s = base(9, "Đối chứng 4 mô hình PySpark MLlib", "son", "Benchmark (Test = 4.875)")
pic(s, "fig3_model_comparison_metrics.png", 0.5, 1.3, 8.6, 3.45)
card(s, 9.4, 1.3, 3.45, 3.45, "Thông điệp chính",
     ["• LR thắng trên TF-IDF thưa, nhiều chiều — cả độ chính xác lẫn tốc độ.", "• Ensemble (RF/GBT) vượt rõ Decision Tree đơn lẻ."], bsize=14.5)
rows = [["Mô hình", "ROC-AUC", "Accuracy", "F1", "Thời gian"],
        ["Tuned LR (CV Lasso)", "0,9609", "96,02%", "96,03%", "3,41 s (full pipeline)"],
        ["LR (L2 baseline)", "0,9608", "96,02%", "96,03%", "2,73 s"],
        ["GBT (25 iter)", "0,9580", "95,88%", "95,88%", "7,30 s"],
        ["Random Forest (30 cây)", "0,9556", "91,86%", "91,78%", "1,82 s"],
        ["Decision Tree (depth=8)", "0,9006", "91,53%", "91,44%", "1,27 s"]]
C = PP_ALIGN.CENTER
table(s, 0.5, 4.95, 12.33, [3.2, 1.6, 1.6, 1.6, 2.6], rows, rh=0.33, size=11.5, hl=[1], aligns=[PP_ALIGN.LEFT, C, C, C, C])

# ---------------- 10. ROC / CM ----------------
s = base(10, "Đường cong ROC & ma trận nhầm lẫn của Tuned LR", "son", "Đánh giá mô hình")
pic(s, "fig4_roc_curves_and_confusion_matrix.png", 0.5, 1.3, 8.6, 3.75)
kpi(s, 9.4, 1.3, 3.45, 1.15, "4.681 / 4.875", "dự đoán đúng (96,02%)", vsize=22)
kpi(s, 9.4, 2.6, 3.45, 1.15, "96,05% · 96,02%", "Weighted Precision · Recall", vsize=19)
kpi(s, 9.4, 3.9, 3.45, 1.15, "0,9633 ≈ 0,9609", "CV AUC ≈ Test AUC → không overfit", vsize=19)
cm = [("TP", "2.764", "56,7%", GRN), ("TN", "1.917", "39,3%", GRN), ("FP", "76", "1,6%", RED), ("FN", "118", "2,4%", RED)]
for i, (a, v, p, c) in enumerate(cm):
    x = 0.5 + i * 3.1
    rect(s, x, 5.3, 2.95, 1.45, LIGHT); rect(s, x, 5.3, 0.08, 1.45, c)
    text(s, x + 0.2, 5.35, 1.0, 0.5, a, 16, c, True)
    text(s, x + 0.2, 5.8, 2.6, 0.6, [[(v, {"size": 26, "bold": True}), ("   " + p, {"size": 14, "color": SUB})]])
    text(s, x + 0.2, 6.35, 2.6, 0.35, "mẫu test", 10, SUB)

# ---------------- 11. ERROR ANALYSIS ----------------
s = base(11, "Phân tích lỗi & giá trị nghiệp vụ", "son", "Error Analysis")
text(s, 0.5, 1.2, 7, 0.3, "194 ca sai / 4.875 (3,98%) — khớp trần nhiễu nhãn ~4%", 13, SUB, True)
errs = [("REV-18238 · False Positive · Electronics", RED,
         "“Honestly surprised by how well-made this wireless earbuds feels… No regrets at all with this purchase.”",
         "Nhãn gốc = 0 · dự đoán Positive 98,9% → nhiễu nhãn"),
        ("REV-12345 · False Negative · Electronics", RED,
         "“Very disappointed with this smartwatch; it did not live up to the listing… Look for a more reputable brand instead.”",
         "Nhãn gốc = 1 · dự đoán Negative 98,1% → nhiễu nhãn")]
for i, (h, c, q, f) in enumerate(errs):
    y = 1.6 + i * 1.95
    rect(s, 0.5, y, 7.2, 1.8, LIGHT); rect(s, 0.5, y, 0.07, 1.8, c)
    text(s, 0.7, y + 0.05, 6.9, 0.35, h, 12, c, True)
    text(s, 0.7, y + 0.4, 6.9, 0.85, q, 12, INK)
    text(s, 0.7, y + 1.35, 6.9, 0.35, f, 11.5, SUB, True)
card(s, 0.5, 5.55, 7.2, 1.2, "Giới hạn trung thực",
     "DEMO-02: HashingTF(1024) va chạm băm + từ chưa gặp (“leaked”) → chỉ 55,5% Positive (sai).", accent="5B6EE1", bsize=12)
text(s, 8.1, 1.2, 4.7, 0.3, "3 ứng dụng nghiệp vụ", 13, SUB, True)
for i, (a, b) in enumerate([("Cảnh báo sớm lô hàng lỗi", "Theo dõi đột biến tiêu cực ở Electronics / Fashion."),
                            ("Phân luồng CSKH", "Ưu tiên phản hồi các đánh giá tiêu cực."),
                            ("Sức khỏe thương hiệu", "Đo cảm xúc theo mùa vụ và danh mục.")]):
    card(s, 8.1, 1.6 + i * 1.75, 4.75, 1.6, a, b, bsize=14)

# ---------------- 12. CV & SCALABILITY ----------------
s = base(12, "Cross-Validation (Ridge vs Lasso) & Scalability", "son", "Tối ưu & khả năng mở rộng")
pic(s, "fig5_cv_hyperparameter_and_scalability.png", 0.5, 1.3, 12.33, 4.2)
k3 = [("0,9633", "3-Fold CV · 27 fits / 28,27 s", "Lasso (λ=0.001, α=1.0) tốt nhất; λ=0.1 làm Lasso tụt 0,9352, Ridge giữ 0,9627"),
      ("2,11×", "Partition Scaling (25k dòng)", "4 partitions: 1,61 s vs 3,39 s (1 partition); 8 partitions 2,13 s do overhead"),
      ("30.799", "dòng/giây · Volume Scaling", "Dữ liệu 10× (10k→100k) nhưng thời gian chỉ 1,75× (1,86 s → 3,25 s)")]
for i, (v, l, d) in enumerate(k3):
    x = 0.5 + i * 4.15
    rect(s, x, 5.65, 4.0, 1.25, LIGHT); rect(s, x, 5.65, 4.0, 0.06, AMB)
    text(s, x + 0.1, 5.72, 1.5, 0.55, v, 22, AMB, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 1.65, 5.72, 2.3, 0.55, l, 10.5, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 0.1, 6.28, 3.85, 0.6, d, 9.5, SUB)

# ---------------- 13. LIVE DEMO ----------------
s = base(13, "Live Demo: suy luận thời gian thực & giám sát micro-batch", "hoa", "python code/03_predict_live_demo.py")
for i, (v, l) in enumerate([("5,44 s", "nạp PipelineModel 11 stage"), ("988,9 ms", "8 review tùy chỉnh"), ("280–641 ms", "mỗi micro-batch (200 review)")]):
    kpi(s, 0.5 + i * 4.15, 1.3, 4.0, 1.0, v, l, vsize=20, lsize=10.5)
text(s, 0.5, 2.45, 6, 0.3, "Demo 1 — 8 ca khó: đúng 7/8", 13, SUB, True)
cu = [("DEMO-01", "Positive (Clear)", "POS", 86.6, True), ("DEMO-02", "Negative (Clear)", "POS", 55.5, False),
      ("DEMO-03", "Positive (Negation)", "POS", 90.3, True), ("DEMO-04", "Negative (Negation)", "NEG", 95.3, True),
      ("DEMO-05", "Positive (Contrast)", "POS", 84.5, True), ("DEMO-06", "Negative (Contrast)", "NEG", 90.2, True),
      ("DEMO-07", "Negative (Sarcasm)", "NEG", 90.5, True), ("DEMO-08", "Positive (Subtle)", "POS", 95.9, True)]
rows = [["ID", "Loại ca", "Dự đoán", "Tin cậy", ""]] + [[a, b, c, f"{d:.1f}%".replace(".", ","), "✓" if ok else "✗"] for a, b, c, d, ok in cu]
tb = table(s, 0.5, 2.8, 6.6, [1.1, 2.4, 1.1, 1.1, 0.6], rows, rh=0.435, size=11, aligns=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, C, C, C])
for i, (_, _, _, _, ok) in enumerate(cu, 1):
    r = tb.cell(i, 4).text_frame.paragraphs[0].runs[0]; r.font.bold = True; r.font.color.rgb = rgb(GRN if ok else RED)
    if not ok:
        for j in range(4): tb.cell(i, j).fill.fore_color.rgb = rgb("FDECEC")
text(s, 7.5, 2.45, 5.4, 0.3, "Demo 2 — 5 micro-batch × 200 review", 13, SUB, True)
mb = [("Electronics", 52.0, 641.2, True), ("Home & Kitchen", 43.5, 334.6, False), ("Fashion & Apparel", 47.0, 296.5, True),
      ("Books & Media", 36.5, 298.9, False), ("Beauty & Personal Care", 44.0, 280.6, False)]
for i, (nm, ng, ms, al) in enumerate(mb):
    y = 2.85 + i * 0.8
    rect(s, 7.5, y, 5.35, 0.7, "FDECEC" if al else LIGHT)
    rect(s, 7.5, y, 0.07, 0.7, RED if al else GRN)
    text(s, 7.65, y, 2.2, 0.7, nm, 11.5, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    rect(s, 9.85, y + 0.25, 1.5, 0.2, WHITE, LINE)
    rect(s, 9.85, y + 0.25, 1.5 * ng / 60, 0.2, RED if al else GRN)
    text(s, 11.35, y, 0.75, 0.7, f"{ng:.1f}%".replace(".", ","), 11, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 12.0, y, 0.85, 0.7, "ALERT" if al else "OK", 10, RED if al else GRN, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)
text(s, 7.5, 6.85 - 0.05, 5.3, 0.2, "", 8)
text(s, 7.5, 6.5 + 0.0, 5.35, 0.0, "", 8)

# ---------------- 14. LIMITS / FUTURE ----------------
s = base(14, "Hạn chế hiện tại & hướng phát triển", "son", "Nhìn thẳng & đi tiếp")
rect(s, 0.5, 1.4, 5.9, 5.35, LIGHT); rect(s, 0.5, 1.4, 5.9, 0.08, RED)
text(s, 0.7, 1.6, 5.5, 0.4, "HẠN CHẾ HIỆN TẠI", 15, RED, True)
lim = [("Unigram HashingTF(1024)", "Va chạm băm và từ ngoài từ điển (OOV) làm sai các ca như DEMO-02."),
       ("Phân loại nhị phân", "Chưa tách khía cạnh (ABSA): giao hàng, chất lượng, giá…"),
       ("Chạy cục bộ local[*]", "Chưa kiểm chứng trên cụm YARN / Kubernetes thật.")]
for i, (a, b) in enumerate(lim):
    y = 2.2 + i * 1.5
    text(s, 0.7, y, 5.5, 0.4, a, 14, INK, True)
    text(s, 0.7, y + 0.42, 5.5, 0.9, b, 14, SUB)
text(s, 6.55, 3.7, 0.4, 0.6, "›", 32, AMB, True, PP_ALIGN.CENTER)
rect(s, 6.95, 1.4, 5.9, 5.35, INK); rect(s, 6.95, 1.4, 5.9, 0.08, AMB)
text(s, 7.15, 1.6, 5.5, 0.4, "LỘ TRÌNH NÂNG CẤP", 15, AMB, True)
fut = [("CountVectorizer + NGram(2)", "Bắt cụm “not good”, “not worth” bằng bigram."),
       ("Kafka → Structured Streaming → Delta Lake → Dashboard", "Pipeline streaming sản xuất."),
       ("Spark NLP / DistilBERT / PhoBERT", "Qua Pandas UDF cho tiếng Việt và ABSA.")]
for i, (a, b) in enumerate(fut):
    y = 2.2 + i * 1.5
    text(s, 7.15, y, 5.5, 0.4, a, 14, WHITE, True)
    text(s, 7.15, y + (0.8 if i == 1 else 0.42), 5.5, 0.7, b, 14, "C9CCE0")

# ---------------- 15. SUMMARY ----------------
s = base(15, "Tổng kết, đóng góp nhóm & Q&A", "son", "Kết luận")
for i, (v, l) in enumerate([("100%", "bám sát giáo trình"), ("0,9609 / 96,03%", "ROC-AUC / F1"),
                            ("30.799", "dòng/giây"), ("Live Demo", "chạy thực trên Spark")]):
    kpi(s, 0.5 + i * 3.1, 1.3, 2.95, 1.2, v, l, vsize=22 if i != 1 else 19)
rows = [["Thành viên", "Phụ trách", "Slide"]] + \
       [[MEM[k][0], r, MEM[k][2].replace("Slides ", "")] for k, r in
        [("trong", "Bối cảnh, 4Vs, Spark vs MapReduce"), ("vu", "Dữ liệu, EDA (RDD + Spark SQL)"),
         ("hoa", "Kiến trúc, Pipeline, Live Demo"), ("son", "Mô hình, CV, lỗi, scalability, kết luận")]]
table(s, 0.5, 2.8, 7.6, [2.2, 3.6, 1.8], rows, rh=0.5, size=11.5)
text(s, 8.4, 2.75, 4.4, 0.3, "Tài liệu tham khảo", 13, SUB, True)
text(s, 8.4, 3.1, 4.45, 1.9, ["Zaharia et al. (2016)", "Meng et al. (2016)", "Devisetty (2024)", "Collier (2024)"], 12.5, INK, spacing=5)
sh = rect(s, 0.5, 5.5, 12.33, 1.3, INK)
text(s, 0.8, 5.55, 8, 0.6, "Xin cảm ơn thầy và lớp đã lắng nghe!", 22, WHITE, True, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.8, 6.15, 8, 0.5, "Nhóm rất mong nhận được câu hỏi và góp ý — cả 4 thành viên cùng trả lời Q&A.", 12.5, "C9CCE0")
text(s, 9.5, 5.55, 3.2, 1.2, "Q&A", 44, AMB, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)

prs.save(OUT)
print("saved", OUT)
