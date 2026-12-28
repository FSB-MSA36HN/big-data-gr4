# -*- coding: utf-8 -*-
"""Sinh bộ slide 14 trang: python slides/build_slides.py

Mọi số liệu thực nghiệm được đọc từ outputs/*.json, không gõ tay, để slide luôn khớp kết quả chạy.
"""
import json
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
 "trong": ("Nguyễn Công Trọng", "trong25MS13297@fsb.edu.vn", "Slides 7–8, demo"),
 "vu": ("Nguyễn Văn Vũ", "vu25MS13298@fsb.edu.vn", "Slides 4–6"),
 "hoa": ("Phạm Ngọc Hoà", "hoa25MS13299@fsb.edu.vn", "Slides 1–3"),
 "son": ("Dương Long Sơn", "son25MS13300@fsb.edu.vn", "Slides 9–14"),
}
def load(name):
    with open(os.path.join(ROOT, "outputs", name), encoding="utf-8") as f: return json.load(f)
EDA, MET, ERR, BENCH, DEMO = (load(n + ".json") for n in (
    "eda_summary", "model_metrics", "error_analysis", "scalability_benchmark", "live_demo_results"))
YARN = load("eda_summary_yarn.json")
def vi(x, d=0):  # 1234.5 -> 1.234,5
    return f"{x:,.{d}f}".replace(",", "_").replace(".", ",").replace("_", ".")
def pct(x, d=1): return vi(x * 100, d) + "%"
BEST = MET["model_results"][0]; CM = BEST["confusion_matrix"]
N_TEST, N_TRAIN, STAGES = MET["test_rows"], MET["train_rows"], MET["pipeline_stages"]
POS, NEG = EDA["overall"][0], EDA["overall"][1]
LANG = {r["sentiment_label"]: r for r in EDA["negation_by_class"]}
DEPT = sorted((d for d in EDA["by_department"] if d["total_reviews"] >= 50), key=lambda d: d["pos_rate_pct"])
PART, VOL = BENCH["partition_benchmark"], BENCH["volume_benchmark"]
FASTEST = min(PART, key=lambda r: r["median_sec"])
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
    # footer
    rect(s, 0.5, 7.0, 12.33, 0.01, LINE)
    text(s, 0.45, 7.05, 6, 0.3, "Big Data Final Project · FSB", 10, SUB)
    text(s, 11.4, 7.05, 1.5, 0.3, f"{n} / 14", 10, SUB, True, PP_ALIGN.RIGHT)
    return s

def notes(s, t): s.notes_slide.notes_text_frame.text = t

# ---------------- 1. COVER ----------------
s = prs.slides.add_slide(BLANK)
rect(s, 0, 0, 13.333, 7.5, INK)
rect(s, 0, 0, 0.35, 7.5, AMB)
text(s, 0.9, 1.15, 11.2, 2.1, "PHÂN TÍCH CẢM XÚC KHÁCH HÀNG THƯƠNG MẠI ĐIỆN TỬ PHÂN TÁN VỚI APACHE SPARK",
     36, WHITE, True)
text(s, 0.9, 3.2, 11, 0.5, "Sentiment Analysis with PySpark MLlib — từ RDD & Spark SQL đến Pipeline và Cross-Validation",
     16, "C9CCE0")
for i, b in enumerate(["PySpark RDD", "Spark SQL", "MLlib Pipeline", "Cross-Validation"]):
    sh = rect(s, 0.9 + i * 2.1, 4.0, 1.9, 0.45, None, AMB, MSO_SHAPE.ROUNDED_RECTANGLE, 1.25, 0.5)
    text(s, 0, 0, 0, 0, b, 12, AMB, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
for i, role in enumerate(["Bối cảnh & nền tảng", "Dữ liệu & EDA", "Kiến trúc & suy luận", "MLlib & đánh giá"]):
    x = 0.9 + i * 3.0
    rect(s, x, 5.0, 2.85, 1.2, "34354C")
    rect(s, x, 5.0, 2.85, 0.05, AMB)
    text(s, x + 0.05, 5.35, 2.75, 0.55, role, 13, WHITE, True, anchor=MSO_ANCHOR.MIDDLE)
text(s, 0.9, 6.7, 9, 0.35, "Apache Spark 3.5.5 • PySpark • 12/2026", 12, "C9CCE0")
text(s, 8.5, 6.7, 4.4, 0.35, "Big Data Final Project · FSB     1 / 14", 11, "C9CCE0", align=PP_ALIGN.RIGHT)
notes(s, "Phạm Ngọc Hoà — mở đầu (0:00–0:30).")

# ---------------- 2. PROBLEM ----------------
s = base(2, "Phân tích cảm xúc đánh giá TMĐT ở quy mô Big Data", "hoa", "Bài toán & động lực")
vs = [("Volume", "Hàng triệu bình luận tích lũy"), ("Variety", "Văn bản phi cấu trúc + metadata có cấu trúc"),
      ("Velocity", "Đánh giá mới đến liên tục, cần phát hiện sớm"), ("Veracity", "Phủ định, tương phản, số sao lệch với lời viết")]
for i, (a, b) in enumerate(vs):
    x, y = 0.5 + (i % 2) * 3.55, 1.55 + (i // 2) * 2.7
    rect(s, x, y, 3.4, 2.5, LIGHT)
    text(s, x, y + 0.3, 3.4, 0.7, a[0], 48, AMB, True, PP_ALIGN.CENTER)
    text(s, x, y + 1.1, 3.4, 0.4, a, 18, INK, True, PP_ALIGN.CENTER)
    text(s, x + 0.15, y + 1.55, 3.1, 0.8, b, 13, SUB, align=PP_ALIGN.CENTER)
text(s, 0.5, 1.15, 7, 0.35, "Big Data 4Vs trong đánh giá sản phẩm", 13, SUB, True)
text(s, 7.9, 1.15, 5, 0.35, "Vì sao cần Spark?", 13, SUB, True)
card(s, 7.9, 1.55, 4.95, 1.35, "Giới hạn hệ thống đơn máy",
     "pandas / scikit-learn bị giới hạn bởi RAM một máy. Dataset của nhóm còn nhỏ; mục tiêu là quy trình chạy được trên cụm.", bsize=12)
text(s, 7.9, 3.05, 5, 0.35, "4 mục tiêu của đồ án", 13, SUB, True)
for i, g in enumerate(["EDA phân tán bằng RDD & Spark SQL", "Pipeline MLlib chống rò rỉ dữ liệu",
                       "So sánh 4 mô hình + Cross-Validation", "Phát hiện review tiêu cực (12% dữ liệu)"]):
    y = 3.45 + i * 0.8
    c = rect(s, 7.9, y, 0.55, 0.55, AMB, shape=MSO_SHAPE.OVAL)
    text(s, 0, 0, 0, 0, str(i + 1), 16, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=c)
    text(s, 8.6, y, 4.3, 0.55, g, 14, INK, True, anchor=MSO_ANCHOR.MIDDLE)

# ---------------- 3. SPARK vs MR ----------------
s = base(3, "Vì sao Spark? So sánh với MapReduce & bản đồ giáo trình", "hoa", "Nền tảng Big Data")
rows = [["Tiêu chí", "Hadoop MapReduce", "Apache Spark"],
        ["Lưu trữ trung gian", "Ghi đĩa (HDFS) sau mỗi pha Map/Reduce", "In-Memory, đồ thị DAG"],
        ["ML lặp (LR, CV)", "Chậm: Disk I/O mỗi vòng lặp", "Giữ dữ liệu trong RAM (tới 100× theo sổ tay)"],
        ["Mô hình thực thi", "Từng job Map → Reduce rời rạc", "Lazy Evaluation, tối ưu cả kế hoạch"],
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
s = base(4, "Bộ dữ liệu Kaggle & nguyên tắc chống rò rỉ", "vu", "Thiết kế dữ liệu")
ks = [(vi(EDA["total_rows_raw"]), "review có text"), (vi(EDA["total_rows_binary"]), "review nhị phân"),
      (vi(N_TRAIN), "dòng Train"), (vi(N_TEST), "dòng Test"), ("CC0", "Kaggle public")]
for i, (a, b) in enumerate(ks):
    kpi(s, 0.5 + i * 2.5, 1.4, 2.33, 1.15, a, b, vsize=24)
rows = [["Cột (StructType)", "Vai trò"],
        ["review_id", "Định danh"], ["product_category", "Feature · OHE"],
        ["division_name", "Feature · OHE"], ["review_word_count", "Feature · Bucketizer"],
        ["helpful_votes", "Feature số"], ["review_text", "Feature · TF-IDF"],
        ["sentiment_label", "Nhãn (0/1)"], ["rating, recommended_ind", "LOẠI BỎ — chống Target Leakage"]]
tb = table(s, 0.5, 2.85, 6.3, [2.6, 3.7], rows, rh=0.42, size=11.5, hl=[8])
for j in range(2):
    for r in tb.cell(8, j).text_frame.paragraphs[0].runs: r.font.color.rgb = rgb(RED); r.font.bold = True
text(s, 7.2, 2.85, 5.6, 0.35, "Cách tạo nhãn từ số sao", 13, SUB, True)
groups = [("4–5 sao → Positive", POS["review_count"], GRN), ("1–2 sao → Negative", NEG["review_count"], RED),
          ("3 sao → loại khỏi train", EDA["neutral_rows_excluded"], AMB)]
for i, (a, v, c) in enumerate(groups):
    y = 3.35 + i * 0.68
    text(s, 7.2, y, 2.5, 0.45, a, 12, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    rect(s, 9.7, y + 0.08, 2.3, 0.3, LIGHT)
    rect(s, 9.7, y + 0.08, 2.3 * v / POS["review_count"], 0.3, c)
    text(s, 12.05, y, 0.85, 0.45, vi(v), 12, INK, True, anchor=MSO_ANCHOR.MIDDLE)
card(s, 7.2, 5.45, 5.65, 1.2, "Mất cân bằng lớp",
     f"Đoán tất cả là Positive đã đúng {pct(MET['majority_baseline_accuracy'])} trên tập test, nên không dùng Accuracy để chọn mô hình.", accent=RED, bsize=12.5)

# ---------------- 5. EDA ----------------
s = base(5, "Khám phá dữ liệu phân tán với Spark SQL", "vu", "EDA Dashboard")
pic(s, "fig1_eda_sentiment_and_categories.png", 0.5, 1.3, 8.2, 5.55)
cs = [("Lớp nhãn", f"{vi(POS['pct_share'], 2)}% Positive ({vi(POS['review_count'])}) và {vi(NEG['pct_share'], 2)}% Negative ({vi(NEG['review_count'])})."),
      ("Danh mục cần chú ý", f"{DEPT[0]['product_category']} có tỷ lệ tích cực thấp nhất ({vi(DEPT[0]['pos_rate_pct'], 2)}%) nhưng chỉ {DEPT[0]['total_reviews']} review; kế tiếp là {DEPT[1]['product_category']} ({vi(DEPT[1]['pos_rate_pct'], 2)}%)."),
      ("Review tiêu cực được chú ý hơn", f"Trung bình {vi(NEG['avg_helpful'], 2)} lượt hữu ích, so với {vi(POS['avg_helpful'], 2)} ở review tích cực.")]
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
text(s, 10.3, 1.4, 2.6, 0.6, [[(vi(EDA["rdd_elapsed_sec"], 1) + " s", {"size": 22, "bold": True, "color": AMB}), (f"  · {vi(EDA['total_rows_binary'])} văn bản", {"size": 11, "color": SUB})]], anchor=MSO_ANCHOR.MIDDLE)
pic(s, "fig2_top_words_rdd_comparison.png", 0.5, 2.2, 8.9, 4.65)
card(s, 9.7, 2.2, 3.15, 2.3, "Phát hiện then chốt",
     f"{vi(LANG[0]['pct_with_negation'], 1)}% review tiêu cực có từ phủ định, so với {vi(LANG[1]['pct_with_negation'], 1)}% ở review tích cực.", bsize=14)
card(s, 9.7, 4.65, 3.15, 2.2, "Quyết định kỹ thuật",
     f"Giữ lại {MET['negations_kept']} từ phủ định mà StopWordsRemover mặc định sẽ xóa, và thêm bigram để bắt cụm như “not worth”.", accent=RED, bsize=14)

# ---------------- 7. ARCHITECTURE ----------------
s = base(7, "Kiến trúc end-to-end trên Apache Spark 3.5.5", "trong", "Kiến trúc hệ thống")
tiers = [("1", "Ingestion", "Đọc CSV (cục bộ hoặc HDFS) với StructType tường minh"),
         ("2", "Dual EDA", "PySpark RDD (WordCount) + Spark SQL (5 truy vấn)"),
         ("3", "Anti-Leakage Split", "Chia 80/20 theo hash của review_id"),
         ("4", f"Pipeline {STAGES} stage", "3-fold CrossValidator bao toàn bộ Pipeline"),
         ("5", "Serving", "PipelineModel đã lưu + batch mô phỏng trên tập test")]
for i, (n_, a, b) in enumerate(tiers):
    y = 1.4 + i * 0.98
    hi = i == 3
    rect(s, 0.5, y, 8.3, 0.85, INK if hi else LIGHT)
    c = rect(s, 0.65, y + 0.15, 0.55, 0.55, AMB, shape=MSO_SHAPE.OVAL)
    text(s, 0, 0, 0, 0, n_, 16, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=c)
    text(s, 1.35, y + 0.05, 3.0, 0.75, a, 15, WHITE if hi else INK, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 4.2, y + 0.05, 4.5, 0.75, b, 12, "C9CCE0" if hi else SUB, anchor=MSO_ANCHOR.MIDDLE)
    if i < 4: text(s, 4.4, y + 0.76, 0.5, 0.25, "▼", 10, AMB, True, PP_ALIGN.CENTER)
kpi(s, 9.2, 1.4, 3.65, 1.5, "1 mã nguồn", "local[*] và HDFS + YARN (1 node), chỉ đổi biến môi trường", vsize=22)
kpi(s, 9.2, 3.1, 1.75, 1.5, vi(N_TRAIN), "dòng Train", vsize=22)
kpi(s, 11.1, 3.1, 1.75, 1.5, vi(N_TEST), "dòng Test", vsize=22)
card(s, 9.2, 4.8, 3.65, 1.95, "Đã chạy trên YARN", f"EDA đọc từ HDFS, cho cùng số liệu với bản cục bộ. Application {YARN['application_id']}.", bsize=13.5)

# ---------------- 8. PIPELINE ----------------
s = base(8, f"Watertight Pipeline {STAGES} giai đoạn", "trong", "Kỹ thuật đặc trưng")
def chips(y, label, items, col):
    text(s, 0.5, y, 2.0, 0.9, label, 14, col, True, anchor=MSO_ANCHOR.MIDDLE)
    w = 1.62
    for i, t in enumerate(items):
        x = 2.4 + i * (w + 0.1)
        sh = rect(s, x, y + 0.05, w, 0.8, LIGHT, col, MSO_SHAPE.ROUNDED_RECTANGLE, 1.25, 0.15)
        text(s, 0, 0, 0, 0, t, 9.5, INK, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
chips(1.45, "Luồng NLP", ["Tokenizer", f"StopWordsRemover\n(giữ {MET['negations_kept']} từ phủ định)", "NGram(2) + ghép\nunigram, bigram", "HashingTF\n(16.384)", "IDF\n(minDocFreq=5)"], AMB)
chips(2.6, "Luồng Metadata", ["StringIndexer", "OneHotEncoder\n(category, division)", "Bucketizer\n(word_count 0–20–35–50–∞)", "helpful_votes", "exclamation_count"], "5B6EE1")
sh = rect(s, 2.4, 3.85, 8.3, 0.65, INK, shape=MSO_SHAPE.ROUNDED_RECTANGLE, radius=0.2)
text(s, 0, 0, 0, 0, "VectorAssembler  →  Classifier (LR / DT / RF / GBT)", 15, WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE, shape=sh)
text(s, 6.2, 3.5, 0.6, 0.35, "▼", 12, AMB, True, PP_ALIGN.CENTER)
sh = rect(s, 0.5, 4.95, 12.33, 1.8, AMBL, AMB, lw=1.5)
text(s, 0.7, 5.0, 11.9, 0.5, "ANTI-LEAKAGE GUARANTEE", 14, AMB, True)
text(s, 0.7, 5.45, 11.9, 1.2, [f"Mọi stage chỉ .fit() trên tập Train ({vi(N_TRAIN)} dòng). Trong cross-validation, IDF và indexer được fit lại ở từng fold.",
                             "rating và recommended_ind bị loại khỏi feature. Trọng số lớp (class_weight) cũng chỉ tính từ Train."], 16, INK, spacing=4)

# ---------------- 9. MODELS ----------------
s = base(9, "Đối chứng 4 mô hình PySpark MLlib", "son", f"Kết quả trên tập test (N = {vi(N_TEST)})")
pic(s, "fig3_model_comparison_metrics.png", 0.5, 1.3, 8.6, 3.45)
card(s, 9.4, 1.3, 3.45, 3.45, "Thông điệp chính",
     [f"• Tuned LR bắt được {pct(BEST['negative_recall'])} review tiêu cực.",
      f"• Accuracy {pct(BEST['accuracy'])}, so với {pct(MET['majority_baseline_accuracy'])} nếu luôn đoán Positive.",
      "• Mô hình tuyến tính hợp với TF-IDF thưa hơn mô hình cây."], bsize=14, )
rows = [["Mô hình", "ROC-AUC", "Accuracy", "Precision Neg", "Recall Neg", "F1 Neg", "Thời gian fit"]] + [
    [r["model"], vi(r["auc"], 4), pct(r["accuracy"]), pct(r["negative_precision"]), pct(r["negative_recall"]),
     vi(r["negative_f1"], 3), vi(r["train_time_sec"], 1) + " s"] for r in MET["model_results"]]
C = PP_ALIGN.CENTER
table(s, 0.5, 4.95, 12.33, [3.6, 1.4, 1.4, 1.5, 1.4, 1.3, 1.6], rows, rh=0.33, size=11.5, hl=[1], aligns=[PP_ALIGN.LEFT] + [C] * 6)

# ---------------- 10. ROC / CM ----------------
s = base(10, "Đường cong ROC & ma trận nhầm lẫn của Tuned LR", "son", "Đánh giá mô hình")
pic(s, "fig4_roc_curves_and_confusion_matrix.png", 0.5, 1.3, 8.6, 3.75)
kpi(s, 9.4, 1.3, 3.45, 1.15, f"{CM['tn']} / {CM['tn'] + CM['fp']}", f"review tiêu cực bắt được ({pct(BEST['negative_recall'])})", vsize=22)
kpi(s, 9.4, 2.6, 3.45, 1.15, pct(BEST["negative_precision"]), "Precision của cảnh báo Negative", vsize=22)
kpi(s, 9.4, 3.9, 3.45, 1.15, f"{vi(MET['best_params']['cv_negative_f1'], 3)} · {vi(BEST['negative_f1'], 3)}", "F1 Negative: CV · Test", vsize=19)
cm = [("Bắt đúng Negative", vi(CM["tn"]), pct(CM["tn"] / N_TEST), GRN), ("Bỏ sót Negative", vi(CM["fp"]), pct(CM["fp"] / N_TEST), RED),
      ("Báo động nhầm", vi(CM["fn"]), pct(CM["fn"] / N_TEST), RED), ("Đúng Positive", vi(CM["tp"]), pct(CM["tp"] / N_TEST), GRN)]
for i, (a, v, p, c) in enumerate(cm):
    x = 0.5 + i * 3.1
    rect(s, x, 5.3, 2.95, 1.45, LIGHT); rect(s, x, 5.3, 0.08, 1.45, c)
    text(s, x + 0.2, 5.35, 2.7, 0.5, a, 14, c, True)
    text(s, x + 0.2, 5.8, 2.6, 0.6, [[(v, {"size": 26, "bold": True}), ("   " + p, {"size": 14, "color": SUB})]])
    text(s, x + 0.2, 6.35, 2.6, 0.35, "của tập test", 10, SUB)

# ---------------- 11. ERROR ANALYSIS ----------------
s = base(11, "Phân tích lỗi & giá trị nghiệp vụ", "son", "Error Analysis")
text(s, 0.5, 1.2, 7, 0.3, f"{ERR['total_errors']} ca sai / {vi(N_TEST)}: {ERR['missed_negative_count']} bỏ sót, {ERR['false_alarm_count']} báo động nhầm", 13, SUB, True)
def quote(e, start, n):  # trích nguyên văn, bắt đầu từ cụm `start`
    t = e["review_text"]; i = max(t.find(start), 0); return "“…" + t[i:i + n].rsplit(" ", 1)[0] + "…”"
def pick(samples, review_id, note):  # sau khi train lại, ví dụ đã chọn có thể không còn: lấy ca đầu tiên
    e = next((e for e in samples if e["review_id"] == review_id), None)
    if e: return e, note
    print(f"WARNING: {review_id} is no longer in error_analysis.json; slide 11 uses {samples[0]['review_id']}. Update the script and report.")
    return samples[0], "ca sai có độ tin cậy cao nhất"
miss, miss_note = pick(ERR["sample_missed_negatives"], "WCR-09208", "nhiều lời khen, chê gián tiếp về kích cỡ")
alarm, alarm_note = pick(ERR["sample_false_alarms"], "WCR-07848", "khách kể lỗi thật nhưng vẫn cho 4–5 sao")
errs = [(f"{miss['review_id']} · Bỏ sót Negative · {miss['category']}", RED, quote(miss, "This is a great top", 150),
         f"Đoán Positive {pct(miss['confidence'])}: {miss_note}"),
        (f"{alarm['review_id']} · Báo động nhầm · {alarm['category']}", RED, quote(alarm, "the first time i wore it", 150),
         f"Đoán Negative {pct(alarm['confidence'])}: {alarm_note}")]
for i, (h, c, q, f) in enumerate(errs):
    y = 1.6 + i * 1.95
    rect(s, 0.5, y, 7.2, 1.8, LIGHT); rect(s, 0.5, y, 0.07, 1.8, c)
    text(s, 0.7, y + 0.05, 6.9, 0.35, h, 12, c, True)
    text(s, 0.7, y + 0.4, 6.9, 0.85, q, 12, INK)
    text(s, 0.7, y + 1.35, 6.9, 0.35, f, 11.5, SUB, True)
card(s, 0.5, 5.55, 7.2, 1.2, "Giới hạn trung thực",
     f"Cứ 10 cảnh báo thì khoảng {round((1 - BEST['negative_precision']) * 10)} là nhầm. Đây là cái giá để bỏ sót ít hơn; nhân viên cần đọc lại trước khi xử lý.", accent="5B6EE1", bsize=12)
text(s, 8.1, 1.2, 4.7, 0.3, "3 ứng dụng nghiệp vụ", 13, SUB, True)
for i, (a, b) in enumerate([("Cảnh báo sớm lô hàng lỗi", "Theo dõi tỷ lệ tiêu cực theo danh mục như Dresses, Tops."),
                            ("Phân luồng CSKH", "Ưu tiên phản hồi các đánh giá tiêu cực."),
                            ("Sức khỏe thương hiệu", "Đo cảm xúc theo danh mục và nhóm tuổi.")]):
    card(s, 8.1, 1.6 + i * 1.75, 4.75, 1.6, a, b, bsize=14)

# ---------------- 12. CV & SCALABILITY ----------------
s = base(12, "Cross-Validation (Ridge vs ElasticNet) & Scalability", "son", "Tối ưu & khả năng mở rộng")
pic(s, "fig5_cv_hyperparameter_and_scalability.png", 0.5, 1.3, 12.33, 4.2)
BP, AB = MET["best_params"], MET["ablation"]
k3 = [(vi(BP["cv_negative_f1"], 3), "F1 Negative · 3-fold CV, 8 cấu hình", f"Tốt nhất: λ={BP['regParam']}, α={BP['elasticNetParam']}. Trước đó, trọng số lớp nâng F1 từ {vi(AB[0]['cv_negative_f1'], 3)} lên {vi(AB[1]['cv_negative_f1'], 3)}."),
      (vi(FASTEST["speedup"], 2) + "×", f"Speedup ở {FASTEST['partitions']} partition", f"{vi(PART[0]['median_sec'], 1)} s → {vi(FASTEST['median_sec'], 1)} s, trung vị 3 lần đo trên {BENCH['cores']} luồng của một máy."),
      (vi(VOL[-1]["median_sec"] / VOL[0]["median_sec"], 1) + "×", f"Thời gian khi dữ liệu tăng {VOL[-1]['copies']}×", f"{vi(VOL[0]['median_sec'], 1)} s → {vi(VOL[-1]['median_sec'], 1)} s. Dữ liệu được nhân bản nên chỉ đo chi phí tính toán.")]
for i, (v, l, d) in enumerate(k3):
    x = 0.5 + i * 4.15
    rect(s, x, 5.65, 4.0, 1.25, LIGHT); rect(s, x, 5.65, 4.0, 0.06, AMB)
    text(s, x + 0.1, 5.72, 1.5, 0.55, v, 22, AMB, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 1.65, 5.72, 2.3, 0.55, l, 10.5, INK, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 0.1, 6.28, 3.85, 0.6, d, 9.5, SUB)

# ---------------- 13. LIMITS / FUTURE ----------------
s = base(13, "Hạn chế hiện tại & hướng phát triển", "son", "Nhìn thẳng & đi tiếp")
rect(s, 0.5, 1.4, 5.9, 5.35, LIGHT); rect(s, 0.5, 1.4, 5.9, 0.08, RED)
text(s, 0.7, 1.6, 5.5, 0.4, "HẠN CHẾ HIỆN TẠI", 15, RED, True)
lim = [("TF-IDF không hiểu ngữ cảnh dài", "Bigram bắt được “not worth” nhưng bỏ lỡ lời chê gián tiếp; 16.384 ô băm vẫn có va chạm."),
       ("Phân loại nhị phân", "Loại review 3 sao và chưa tách khía cạnh: kích cỡ, chất vải, giá…"),
       ("Một máy, dữ liệu nhỏ", "YARN mới chạy 1 node; chưa đo trên cụm nhiều máy.")]
for i, (a, b) in enumerate(lim):
    y = 2.2 + i * 1.5
    text(s, 0.7, y, 5.5, 0.4, a, 14, INK, True)
    text(s, 0.7, y + 0.42, 5.5, 0.9, b, 14, SUB)
text(s, 6.55, 3.7, 0.4, 0.6, "›", 32, AMB, True, PP_ALIGN.CENTER)
rect(s, 6.95, 1.4, 5.9, 5.35, INK); rect(s, 6.95, 1.4, 5.9, 0.08, AMB)
text(s, 7.15, 1.6, 5.5, 0.4, "LỘ TRÌNH NÂNG CẤP", 15, AMB, True)
fut = [("Cụm nhiều node", "Đo lại scalability với dữ liệu thật lớn hơn trên YARN."),
       ("Kafka → Structured Streaming → Delta Lake → Dashboard", "Pipeline streaming sản xuất."),
       ("Spark NLP / DistilBERT / PhoBERT", "Qua Pandas UDF cho tiếng Việt và ABSA.")]
for i, (a, b) in enumerate(fut):
    y = 2.2 + i * 1.5
    text(s, 7.15, y, 5.5, 0.4, a, 14, WHITE, True)
    text(s, 7.15, y + (0.8 if i == 1 else 0.42), 5.5, 0.7, b, 14, "C9CCE0")

# ---------------- 14. SUMMARY ----------------
s = base(14, "Tổng kết, đóng góp nhóm & Q&A", "son", "Kết luận")
for i, (v, l) in enumerate([(pct(BEST["negative_recall"]), "review tiêu cực bắt được"), (vi(BEST["auc"], 4), "ROC-AUC trên tập test"),
                            (vi(BEST["negative_f1"], 3), "F1 lớp Negative"), ("HDFS + YARN", "đã chạy thử (1 node)")]):
    kpi(s, 0.5 + i * 3.1, 1.3, 2.95, 1.2, v, l, vsize=22 if i != 1 else 19)
rows = [["Hạng mục", "Nội dung phụ trách"]] + [
    [a, b] for a, b in [
        ("Bối cảnh & nền tảng", "4Vs, Spark vs MapReduce, liên kết giáo trình"),
        ("Dữ liệu & EDA", "Dataset Kaggle, RDD WordCount, Spark SQL"),
        ("Kiến trúc & suy luận", "Pipeline chống leakage, suy luận theo batch"),
        ("MLlib & đánh giá", "Mô hình, CV, lỗi, scalability, kết luận")]]
table(s, 0.5, 2.8, 7.6, [2.5, 5.1], rows, rh=0.5, size=11.5)
text(s, 8.4, 2.75, 4.4, 0.3, "Tài liệu tham khảo", 13, SUB, True)
text(s, 8.4, 3.1, 4.45, 1.9, ["Zaharia et al. (2016)", "Meng et al. (2016)", "Devisetty (2024)", "Collier (2024)"], 12.5, INK, spacing=5)
sh = rect(s, 0.5, 5.5, 12.33, 1.3, INK)
text(s, 0.8, 5.55, 8, 0.6, "Xin cảm ơn thầy và lớp đã lắng nghe!", 22, WHITE, True, anchor=MSO_ANCHOR.MIDDLE)
text(s, 9.5, 5.55, 3.2, 1.2, "Q&A", 44, AMB, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)

prs.save(OUT)
print("saved", OUT)
