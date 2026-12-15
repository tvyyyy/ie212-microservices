"""Build the UIT defence deck, export with desktop PowerPoint, then audit."""
from pathlib import Path
from io import BytesIO
import subprocess
import sys

from docx import Document
from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, MSO_AUTO_SIZE, PP_ALIGN
from pptx.util import Inches as I, Pt

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs'
ASSET = DOC / 'assets'
OUT = DOC / 'IE212_Slide_Trinh_Bay.pptx'
W = 13.333
N, T, A, INK, BG, WHITE = '1B365D', '0E7490', 'B45309', '253B52', 'F8FAFC', 'FFFFFF'
rgb = RGBColor.from_string
deck = Presentation()
deck.slide_width, deck.slide_height = I(W), I(7.5)


def box(x, y, w, h, color, rounded=False):
    kind = MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE
    shape = slide.shapes.add_shape(kind, I(x), I(y), I(w), I(h))
    if rounded:
        shape.adjustments[0] = .09
    shape.fill.solid()
    shape.fill.fore_color.rgb = rgb(color)
    shape.line.fill.background()
    shape.shadow.inherit = False
    return shape


def typeset(frame, value, size, color, bold=False, center=False):
    frame.auto_size = MSO_AUTO_SIZE.NONE
    frame.word_wrap = True
    frame.vertical_anchor = MSO_ANCHOR.MIDDLE
    frame.margin_left = frame.margin_right = frame.margin_top = frame.margin_bottom = 0
    p = frame.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER if center else PP_ALIGN.LEFT
    p.space_before = p.space_after = Pt(0)
    p.line_spacing = 1.0
    r = p.add_run()
    r.text = value
    r.font.name, r.font.size, r.font.bold = 'Segoe UI', Pt(size), bold
    r.font.color.rgb = rgb(color)


def txt(x, y, w, h, value, size=14, color=INK, bold=False, center=False):
    obj = slide.shapes.add_textbox(I(x), I(y), I(w), I(h))
    typeset(obj.text_frame, value, size, color, bold, center)


def page(section='', title=''):
    global slide
    slide = deck.slides.add_slide(deck.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = rgb(BG)
    i = len(deck.slides)
    if title:
        box(0, 0, W, .67, N)
        box(0, 0, 1.86, .67, T)
        txt(.02, 0, 1.82, .65, section, 12, WHITE, True, True)
        txt(2.1, 0, 11.12, .64, title, 23, WHITE, True)
    box(.32, 7.14, 12.69, .016, 'CBD9E6')
    box(.32, 7.14, 12.69*i/23, .024, T)
    txt(.36, 7.17, 12.6, .28, f'IE212.R12 · Đồ án Cuối kỳ | Trang {i} / 23', 10, N, True)


def card(x, y, w, h, title, body, accent=T, size=14):
    box(x, y, w, h, 'E8F3F6' if accent == T else ('FFF2E3' if accent == A else 'E9EFF7'), True)
    split = min(.68, h*.43)
    txt(x+.16, y+.03, w-.32, split, title, size, accent, True)
    txt(x+.16, y+split, w-.32, h-split-.05, body, 13 if h > 1.3 else 12)


def row(y, h, *items):
    step = 12.84/len(items)
    for j, item in enumerate(items):
        card(.32+step*j, y, step-.15, h, *item, (T, N, A, N, T)[j])


def grid(y, h, widths, rows, x=.32):
    tab = slide.shapes.add_table(len(rows), len(widths), I(x), I(y), I(sum(widths)), I(h)).table
    for j, w in enumerate(widths):
        tab.columns[j].width = I(w)
    for i, values in enumerate(rows):
        for j, val in enumerate(values):
            cell = tab.cell(i, j)
            cell.fill.solid()
            cell.fill.fore_color.rgb = rgb(N if not i else ('E8F3F6' if i%2 else 'EFF3F8'))
            cell.margin_left = cell.margin_right = I(.1)
            cell.margin_top = cell.margin_bottom = 0
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            typeset(cell.text_frame, val, 11, WHITE if not i else INK, not i or not j)


def pic(name, x, y, w, h):
    file = next(p/name for p in (ASSET, ASSET/'figures_vi', ROOT/'reports/figures') if (p/name).exists())
    source = str(file)
    with Image.open(file) as img:
        if name.startswith('streamlit'):
            img = img.crop((380, 105, img.width, img.height))
            source = BytesIO()
            img.save(source, format='PNG')
        a, b = img.size
    scale = min(w/a, h/b)
    dw, dh = a*scale, b*scale
    slide.shapes.add_picture(source, I(x+(w-dw)/2), I(y+(h-dh)/2), I(dw), I(dh))


def chart(name):
    pic(name+'.png', .28, .77, 12.77, 5.13)


def strip(*items):
    row(5.97, 1.08, *items)


def build():
    page()
    pic('uit_logo.png', .57, .26, 1.32, 1.08)
    txt(2.16, .28, 10.6, .5, 'ĐHQG TP.HCM · Trường Đại học Công nghệ Thông tin', 19, N, True)
    txt(2.16, .82, 10, .36, 'Khoa Khoa học và Kỹ thuật Thông tin', 15, T, True)
    box(0, 1.57, W, 3.1, N)
    box(.62, 2.02, .065, 2.1, '58CCCE')
    txt(.94, 1.94, 12, .38, 'BÁO CÁO ĐỒ ÁN CUỐI KỲ · MÔN CÔNG NGHỆ DỮ LIỆU LỚN (IE212.R12)', 14, '9EE4ED', True)
    txt(.93, 2.4, 11.88, 1.84, 'Phân tích đồ thị lời gọi, nhận diện dịch vụ trọng yếu và dự báo độ trễ microservices trên dữ liệu Alibaba bằng kiến trúc Data Lakehouse', 24, WHITE, True)
    row(5.04, 1.42, ('Giảng viên hướng dẫn', 'TS. Hà Minh Tân'), ('Nhóm thực hiện', 'Trần Ngọc Gia Huy (24520703)   &   Nguyễn Thúy Vy (24522071)'))
    txt(.38, 6.59, 12, .39, 'Tp. Hồ Chí Minh, 12/2026', 13, N)

    page('LỘ TRÌNH', 'Nội dung trình bày và phân công')
    row(1, 1.6, ('Chương 1  /  Vấn đề', 'Động lực và câu hỏi nghiên cứu'), ('Chương 2–3  /  Nền tảng', 'Công trình liên quan và công cụ'), ('Chương 4  /  Thiết kế', 'Dữ liệu, kiến trúc và phương pháp'))
    row(2.78, 1.6, ('Chương 5  /  Thực nghiệm', 'Kết quả và demo Dashboard'), ('Chương 6  /  Đối chiếu', 'So sánh với nghiên cứu trước'), ('Chương 7  /  Kết luận', 'Giới hạn và hướng phát triển'))
    row(4.75, 2, ('Trần Ngọc Gia Huy  ·  Hoàn thành tốt (100%)', 'Kiểm soát rò rỉ, đặc trưng đồng trú, Ridge, kiểm định, P95, PySpark và Dashboard RQ2–RQ3.'), ('Nguyễn Thúy Vy  ·  Hoàn thành tốt (100%)', 'Thu thập dữ liệu, Silver, NetworKit, LightGBM, DuckDB/Pandas, chạy thực nghiệm và Dashboard RQ1.'))

    page('CHƯƠNG 1', 'Dịch vụ nhận nhiều lời gọi có luôn phản hồi chậm?')
    txt(.53, 1, 12.2, .87, 'Một yêu cầu có thể đi qua nhiều dịch vụ trước khi trả kết quả.', 21, N, True)
    row(2.16, 2.68, ('Phụ thuộc nhiều tầng', 'Trace ghi lại đường đi của yêu cầu. Khi thiếu nút cha, độ sâu quan sát có thể sai lệch.'), ('Tải và độ trễ', 'Dịch vụ có nhiều bên gọi có thể đã được cấp thêm tài nguyên. Cần đối chiếu với số đo vận hành.'), ('Chi phí xử lý', 'Trên máy đơn, phép ghép lớn có thể dùng hết RAM hoặc phải ghi dữ liệu tạm xuống đĩa.'))
    card(.32, 5.2, 12.69, 1.47, 'Ứng dụng trong vận hành', 'Dùng cấu trúc để ưu tiên giám sát, kiểm tra giá trị dự báo bằng dữ liệu quá khứ và đo chi phí xử lý trước khi chọn công cụ.')

    page('CHƯƠNG 1', 'Ba câu hỏi nghiên cứu và phạm vi kiểm chứng')
    txt(.38, .83, 12.5, .53, 'Alibaba v2021   /   12 giờ quan sát   /   Máy đơn có 15,39 GiB RAM', 16, T, True)
    for i, (head, question) in enumerate([
        ('RQ1   /   Cấu trúc phụ thuộc', 'Lời gọi tập trung ở đâu và vị trí trung tâm của dịch vụ liên hệ thế nào với tải và độ trễ?'),
        ('RQ2   /   Dự báo phút kế tiếp', 'Sau khi kiểm soát lịch sử và định danh, thông tin đồ thị và đồng trú có làm giảm sai số dự báo độ trễ?'),
        ('RQ3   /   Hiệu năng xử lý', 'Với cùng đầu ra, PySpark, DuckDB và Pandas đánh đổi thời gian, bộ nhớ và đĩa tạm ra sao?')]):
        card(.32, 1.6+i*1.82, 12.69, 1.58, head, question, (T,N,A)[i], 16)

    page('CHƯƠNG 2', 'Các nghiên cứu về hệ thống microservices')
    grid(1, 3.88, [3,4.75,4.94], [
        ('Công trình', 'Bằng chứng đã có', 'Câu hỏi còn mở trong đồ án'),
        ('[1] Luo · SoCC 2021', 'Kích thước, độ sâu, bậc và giao thức trên Alibaba', 'Các phân bố có ổn định ở cửa sổ ngắn hơn?'),
        ('[2] Huye · ICPE 2024', 'Bất nhất cấu trúc và dữ liệu CASPER', 'Độ sâu thay đổi thế nào khi lọc trace hoàn chỉnh?'),
        ('[3] Winchester · arXiv 2025', 'Độ phức tạp của mạng dịch vụ Alibaba', 'Mức tập trung tải có bền khi đổi tập đỉnh?'),
        ('[4] Bakhtin · ICSA 2025', 'Vai trò của độ trung tâm trong kiến trúc', 'Độ trung tâm có giúp dự báo sau khi biết định danh?')])
    row(5.13, 1.6, ('Độ nhạy của cấu trúc', 'Thay đổi điều kiện lọc trace.'), ('Giá trị dự báo tăng thêm', 'Cố định tập mẫu khi thêm biến.'), ('Chi phí trên máy đơn', 'Đối soát đầu ra trước khi so tốc độ.'))

    page('CHƯƠNG 3', 'Nền tảng lưu trữ, phân tích và đánh giá')
    row(1.05, 2.58, ('Hybrid Data Lakehouse  [5]', 'MinIO lưu đối tượng. Parquet tổ chức dữ liệu theo cột. Iceberg quản lý phiên bản và lược đồ của các bảng telemetry.'), ('Phân tích mạng  [6, 7]', 'NetworKit tính bậc, PageRank, betweenness và k-core. Phân phối Burr XII mô tả kích thước trace có đuôi dài.'))
    row(3.94, 2.58, ('Dự báo và suy luận  [8–11]', 'LightGBM học quan hệ phi tuyến, Ridge làm đối chứng tuyến tính. Wilcoxon–Holm xét từng dịch vụ, bootstrap theo khối xét sai số gộp.'), ('Công cụ xử lý  [12, 13]', 'PySpark chia tác vụ theo phân vùng. DuckDB thực thi SQL trong tiến trình. Pandas thao tác trực tiếp trên DataFrame trong RAM.'))

    page('CHƯƠNG 4.1', 'Kiến trúc Hybrid Data Lakehouse trên máy đơn')
    chart('pipeline')
    strip(('Bronze  /  238 tệp', 'Xác minh dữ liệu gốc bằng SHA-256.'), ('Silver  /  Iceberg REST + Parquet', 'Catalog quản lý telemetry, Parquet lưu lời gọi.'), ('Gold và benchmark', 'Đọc snapshot Parquet nén ZSTD.'))

    page('CHƯƠNG 4.2', 'Alibaba v2021 gồm những dữ liệu nào?')
    row(1, 1.53, ('38 tệp telemetry', '35,89 GiB nén'), ('200/1.999 phân vùng CASPER', 'Lấy mẫu với seed = 1217'), ('12 giờ quan sát', '43.200 giây · 721 mốc phút'))
    grid(2.84, 3.85, [2.45,3.42,3.61,3.21], [
        ('Bảng', 'Đơn vị quan sát', 'Trường chính', 'Vai trò'),
        ('Node', 'Máy chủ mỗi 30 giây', 'Máy chủ, CPU, bộ nhớ', 'Tải máy chủ'),
        ('MSResource', 'Container mỗi 30 giây', 'Dịch vụ, container, máy chủ', 'Đồng trú và tài nguyên'),
        ('MSRTQps', 'Một metric của container mỗi 60 giây', 'msname, msinstanceid, timestamp, metric', 'Tổng hợp theo dịch vụ–phút'),
        ('MSCallGraph', 'Sự kiện lời gọi', 'traceid, rpcid, hai đầu mút', 'Cây gọi và cạnh dịch vụ')])

    page('CHƯƠNG 4–5', 'Kiểm toán dữ liệu trước khi dựng đồ thị')
    row(.95, 1.78, ('Chu kỳ 30 s và 60 s', 'Gom Node và MSResource theo phút trước khi ghép với MSRTQps.'), ('CPU máy chủ và container', 'Hai thước đo khác cơ sở chuẩn hóa. Không lấy hiệu để suy ra phần tải còn lại.'))
    row(2.9, 1.78, ('HTTP_MCR trùng HTTP_RT', 'Gắn cờ trường bất thường và dùng RPC phía cung cấp để xây dựng nhãn.'), ('RT âm ở mq và trace thiếu cha', 'Tách kiểm tra thời lượng khỏi kiểm tra liên thông theo tiền tố rpcid.'))
    row(4.94, 1.85, ('99.716.385 dòng thô', '70.367.228 lời gọi chính tắc, chiếm 92,85% nhóm ứng viên.'), ('2.082.546 trace', '13,43% liên thông đầy đủ từ gốc.'), ('0 trace bị chia cắt', 'Kiểm tra theo mã trace giữa các phân vùng.'))

    page('CHƯƠNG 4', 'Từ phân tích mô tả đến kiểm chứng dự báo và hiệu năng')
    card(.32, .92, 12.69, 1.41, 'RQ1   /   Đồ thị có hướng trên toàn cửa sổ', 'Loại cạnh tự nối, gán trọng số theo số lời gọi và so sánh phân bố trên các tập trace có độ hoàn chỉnh khác nhau.')
    txt(.37, 2.49, 12.5, .41, 'RQ2   /   Thêm từng nhóm đặc trưng để dự báo độ trễ trung bình phút kế tiếp', 15, N, True)
    row(3.02, 1.22, ('A (47)', 'Lịch sử nội tại'), ('A_id (52)', '+ Định danh'), ('B (60)', '+ Vị trí mạng'), ('B_dynamic (67)', '+ Tải hạ nguồn'), ('C (76)', '+ Đồng trú'))
    txt(.39, 4.36, 12.55, .88, 'Common Cohort cố định khóa dịch vụ–phút. Đồ thị chỉ dùng lịch sử trước t. Biến window_progress giả định biết trước biên cửa sổ quan sát.', 14)
    card(.32, 5.42, 12.69, 1.38, 'RQ3   /   Cô lập từng cấu hình với 6 GiB mỗi worker', 'Tăng kích thước dữ liệu   →   Đối soát số dòng và checksum (12/12)   →   Tăng số lõi CPU', A)

    page('5.3   /   RQ1', 'Burr XII khớp tốt nhất, độ sâu phụ thuộc cách lọc trace')
    pic('luo_fig3a_callgraph_size_burr_fit.png', .16, .92, 6.46, 4.72)
    pic('luo_fig3b_callgraph_depth_cdf.png', 6.71, .92, 6.46, 4.72)
    row(5.79, 1.22, ('Burr XII  /  AIC thấp nhất', 'AIC = 13.015.464,72  ·  KS = 0,0255'), ('Độ sâu  /  Trung bình ± độ lệch chuẩn', '6,8027 ± 3,1614 trên trace Gold'), ('Trace hoàn chỉnh', 'Độ sâu trung bình giảm còn 4,6346.'))

    page('5.3   /   RQ1', 'Giao thức thay đổi theo tầng của cây gọi')
    pic('luo_fig8b_comm_breakdown.png', .12, .95, 6.81, 4.67)
    pic('luo_fig4_degree_4curves.png', 6.98, .95, 6.24, 4.67)
    row(5.78, 1.25, ('279.747 trace hoàn chỉnh', 'Tầng 1 có 100,00% lời gọi HTTP.'), ('Từ tầng 2', 'IP(S2M) 61,87% · RPC 25,17% · HTTP 8,99%'), ('Bốn phân bố bậc', 'Bậc vào và ra theo trace và toàn mạng.'))

    page('5.3   /   RQ1', 'Nhóm dịch vụ đứng đầu nhận phần lớn lưu lượng')
    chart('rq1_pareto_and_convergence')
    strip(('12.647 đỉnh · 34.847 cặp cạnh', 'Gini = 0,9690 · Top 5% nhận 92,75% tải.'), ('Loại db và mc', 'Còn 3.177 đỉnh · Gini = 0,9656.'), ('Hội tụ từ 25% đến 100% mẫu', 'Độ sâu trung bình ít thay đổi.'))

    page('5.3   /   RQ1', 'PageRank liên hệ với tải rõ hơn với độ trễ')
    chart('rq1_centrality_vs_latency_load')
    strip(('1.047 dịch vụ giao nhau', 'PageRank–MCR  ρ = +0,3924'), ('Tương quan hạng Spearman', 'PageRank–RT  ρ = −0,0926'), ('Tầng đầu · 42.939 lời gọi/giây', 'RT trung vị 11,24 ms so với 15,81 ms ở cuối.'))

    page('5.4   /   RQ2', 'LightGBM A có MAE thấp nhất trong 14 cấu hình')
    chart('rq2_ablation_mae_bar')
    strip(('939.463 → 627.414 dòng', 'Common Cohort gồm 1.203 dịch vụ.'), ('LightGBM A · MAE 4,3230 ms', 'MA-15m dẫn đầu RMSE với 26,2129 ms.'), ('Ridge ngoại suy thiếu ổn định', 'MAE từ 5.910 đến 64.927 ms.'))

    page('5.4   /   RQ2', 'Sai số khi độ trễ đột biến và kiểm định theo dịch vụ')
    pic('rq2_spike_regime_comparison.png', .12, .70, 5.00, 2.72)
    pic('rq2_ablation_ci_and_trajectory.png', .10, 3.43, 9.30, 3.69)
    card(5.28, .82, 3.74, 2.48, 'Persistence · MAE 9,6060 ms', 'Thấp nhất trên 11.133 quan sát đột biến.')
    card(9.18, .82, 3.92, 2.48, 'A → A_id   /   −0,1512 ms', 'MAE trước trừ sau. Định danh và siêu tham số cùng thay đổi.', N)
    card(9.52, 3.52, 3.58, 3.48, 'B_dynamic → C   /   +0,0497 ms', 'CI gộp dương, nhưng p_Holm = 0,052836. Chưa đủ bằng chứng về cải thiện phổ biến theo dịch vụ.', A, 13)

    page('5.4   /   RQ2', 'Đặc trưng quan trọng và dự báo độ trễ đuôi')
    pic('rq2_feature_importance_top15.png', .14, .78, 9.32, 6.23)
    card(9.5, .94, 3.59, 1.79, 'Top 15 đặc trưng', 'Mức quan trọng trong mô hình phụ thuộc các biến cùng có mặt.')
    card(9.5, 2.9, 3.59, 1.94, 'P95 · 68 siêu dịch vụ', '14.273 mẫu train và 4.463 mẫu test. MAE = 22,9643 ms và RMSE = 61,2633 ms.', N)
    card(9.5, 5.02, 3.59, 1.86, 'Cảnh báo P90 giả định', 'PR-AUC = 0,0791 thấp hơn tỷ lệ dương nền 9,81%.', A)

    page('5.5   /   RQ3', 'Tăng dữ liệu từ 10% đến 100% dưới giới hạn bộ nhớ')
    pic('rq3_latency_by_fraction.png', .09, .71, 8.78, 3.17)
    pic('rq3_peak_rss_by_fraction.png', .09, 3.92, 8.78, 3.17)
    card(9, .88, 4, 1.74, '52/52 cấu hình · 45 thành công', '7 lượt Pandas hết bộ nhớ (OOM). RSS đạt 7.068–7.086 MiB.')
    card(9, 2.8, 4, 1.65, '12/12 đối soát đạt', 'So sánh các công cụ trả được kết quả trên cùng tác vụ và tỷ lệ.', N)
    card(9, 4.62, 4, 2.24, 'Phép ghép ở 100% dữ liệu', 'DuckDB mất 516,36 s so với 1.014,95 s của Spark. Dung lượng đĩa tạm đỉnh của DuckDB là 15.497 MiB.', A)

    page('5.5   /   RQ3', 'Tăng từ 1 lên 8 lõi có lợi đến đâu?')
    pic('rq3_core_scaling_speedup.png', .25, .72, 12.83, 5.13)
    grid(5.89, 1.16, [1.48,1.33,3.5], [('Tác vụ','DuckDB','Spark'), ('Edges','4,042×','3,885×'), ('Join','3,317×','2,395× · đỉnh 2,541× ở 4 lõi')])
    card(6.8, 5.9, 6.2, 1.14, 'Chọn công cụ theo tác vụ', 'Ưu tiên DuckDB cho cạnh. Khi ghép, kiểm tra đĩa tạm và thử Spark nếu dung lượng hạn chế.')

    page('5.6   /   DEMO', 'Dashboard Streamlit ngoại tuyến trên máy 8 GB RAM')
    pic('streamlit_dashboard_demo.png', .35, .85, 5.07, 6.13)
    for i,(head,body) in enumerate([
        ('Tổng quan & Chất lượng', 'Kiểm tra số phút chia theo thời gian và phễu Common Cohort.'),
        ('RQ1   /   Cấu trúc', 'Xem độ sâu sau khi lọc trace và tải theo nhóm PageRank.'),
        ('RQ2   /   Dự báo', 'So sánh MAE gộp, sai số lúc đột biến và kiểm định cặp.'),
        ('RQ3   /   Hiệu năng', 'Mở bảng checksum, lọc theo chế độ và công cụ để xem RSS.')]):
        card(5.68, .91+1.55*i, 7.28, 1.37, head, body, (T,N,T,A)[i])

    page('CHƯƠNG 6', 'Đối chiếu với Luo và các nghiên cứu liên quan')
    grid(.97, 4.01, [5.1,3.72,3.87], [
        ('Đại lượng', 'IE212 · 12 giờ', 'Luo và cộng sự [1] · 7 ngày'),
        ('Burr XII · c','3,9388','5,95'), ('Burr XII · λ','3,7908','4,46'), ('Burr XII · k','0,2782','0,17'),
        ('Độ sâu trung bình','6,8027','4,27'), ('Độ lệch chuẩn độ sâu','3,1614','3,25'), ('Tập trung tải · chỉ so sánh định tính','0,9275 · 5% đầu theo tải đến','0,95 · hơn 5% theo bậc vào')])
    row(5.18, 1.76, ('Huye 2024  [2]', 'Kiểm tra độ nhạy khi thiếu cha, chưa khôi phục được cây thực.'), ('Winchester 2025  [3]', 'Cùng ghi nhận tập trung tải, khác phạm vi lấy mẫu.'), ('Bakhtin 2025  [4]', 'Bổ sung đối chiếu với telemetry. Tương quan chưa xác lập nhân quả.'))

    page('CHƯƠNG 7', 'Kết luận, giới hạn và hướng kiểm chứng tiếp theo')
    for j,(head,color,items) in enumerate([
        ('Kết luận', T, ['RQ1 · Tải tập trung, nhưng PageRank chỉ liên hệ yếu với độ trễ.', 'RQ2 · MAE gộp của C thấp hơn B_dynamic 0,0497 ms nhưng vẫn cao hơn A. Chênh lệch với B_dynamic chưa có ý nghĩa sau Holm.', 'RQ3 · DuckDB ghép nhanh hơn trên máy thử nghiệm, với chi phí đĩa tạm lớn.']),
        ('Giới hạn', A, ['Trace thiếu cha và cửa sổ ngắn hạn chế khả năng khái quát.', 'Biên cửa sổ được biết trước. Ngưỡng cảnh báo chỉ là giả định.', 'Kết quả máy đơn phụ thuộc RAM, số lõi và tốc độ đĩa.']),
        ('Hướng phát triển', N, ['Lặp lại trên nhiều ngày và so sánh các mức hoàn chỉnh của trace.', 'Đánh giá cuốn chiếu, thay biến tiến độ bằng thời gian đã trôi qua.', 'Đo lại trên nhiều cấu hình phần cứng và trên cụm phân tán.'])]):
        x=.32+4.28*j
        box(x,1,4.13,.73,color,True)
        txt(x,1,4.13,.7,head,16,WHITE,True,True)
        for i,item in enumerate(items):
            box(x,1.88+i*1.72,4.13,1.57,'EAF1F7',True)
            txt(x+.17,1.93+i*1.72,3.79,1.45,item,13)

    page('THAM KHẢO', 'Tài liệu tham khảo và hỏi đáp')
    refs = Document(DOC/'IE212_Bao_cao_do_an.docx').paragraphs[-13:]
    for start,end,x in [(0,6,.3),(6,13,6.87)]:
        y=.81
        for i in range(start,end):
            h = [1.02,1.19,.87,1.02,.87,.77,.62,.99,.79,.77,.76,.77,.84][i]
            txt(x,y,6.21,h,refs[i].text,10,N if i%2==0 else INK)
            y+=h
    box(.3,6.61,12.72,.46,T,True)
    txt(.31,6.61,12.7,.44,'Nhóm xin cảm ơn TS. Hà Minh Tân và các bạn. Kính mời thầy và các bạn đặt câu hỏi.',13,WHITE,True,True)
    deck.save(OUT)


def export():
    import win32com.client
    ppt = win32com.client.DispatchEx('PowerPoint.Application')
    try:
        pres = ppt.Presentations.Open(str(OUT), ReadOnly=True, WithWindow=False)
        try:
            pres.SaveAs(str(OUT.with_suffix('.pdf')), 32)
        finally:
            pres.Close()
    finally:
        if ppt.Presentations.Count == 0:
            ppt.Quit()


def demo():
    """Run with streamlit run scripts/build_slides_final.py -- --demo."""
    import json
    import os
    import pandas as pd
    import streamlit as st

    st.set_page_config(page_title='IE212 · Alibaba', layout='wide')
    base = Path(os.environ.get('IE212_FULL12H', ROOT/'artifacts/full12h'))
    if not base.exists() and 'IE212_FULL12H' not in os.environ:
        common = subprocess.check_output(['git','rev-parse','--path-format=absolute','--git-common-dir'], cwd=ROOT, text=True)
        base = Path(common.strip()).parent/'artifacts/full12h'

    def read(key):
        return json.loads((base/f'{key}.json').read_text('utf-8-sig'))

    def frame(key, columns):
        return pd.read_csv(ROOT/'reports/tables'/f'{key}.csv')[columns.split()]

    st.title('Alibaba · Phân tích microservices')
    overview, network, forecast, engines = st.tabs(['Tổng quan & Chất lượng','RQ1','RQ2','RQ3'])
    with overview:
        left, right = st.columns(2)
        for col, name, fields in [
            (left, 'split_boundaries', 'train_minute_count val_minute_count test_minute_count warmup_minute_count'),
            (right, 'cohort_loss', 'total_rows after_valid_target after_exclude_warmup after_feature_set_C_common_cohort')]:
            data = read('gold/'+name)
            col.json({k:data[k] for k in fields.split()})
    with network:
        traces = frame('rq1_sensitivity','variant count_primary tail_or_concentration')
        st.dataframe(traces[traces.variant.isin(['all_traces','structurally_complete'])], hide_index=True)
        st.dataframe(frame('rq1_centrality_tier_telemetry','tier service_count mean_mcr median_rt_ms'), hide_index=True)
    with forecast:
        st.dataframe(frame('rq2_metrics_summary','model_name feature_set pooled_mae pooled_rmse spike_mae'), hide_index=True)
        st.dataframe(frame('rq2_ablation_tests','model_name base_set extended_set pooled_delta_mae holm_p'), hide_index=True)
    with engines:
        st.subheader('RQ3 Subprocess-Isolated Engine Benchmark (DuckDB 2.0.1 vs Pandas 2.3.3 vs PySpark 4.1.4)')
        runs = frame('rq3_benchmark_summary','mode engine workload fraction cores status peak_rss_mb t_exec_median_sec spill_mb')
        checks = read('benchmarks/rq3_equivalence_check')
        values = [len(runs), (runs.status=='ok').sum(), (runs.status=='oom').sum(),
                  f"{sum(r['passed'] for r in checks)}/{len(checks)}"]
        for col, label, value in zip(st.columns(4), ['Configurations','OK','OOM','Equivalence'], values):
            col.metric(label, str(value))
        with st.expander('Output Equivalence Checksum Audit'):
            st.json(checks)
        for col, field in zip(st.columns(2), ['mode','engine']):
            selection = col.selectbox(field.title(), ['All', *sorted(runs[field].unique(), reverse=field=='mode')])
            if selection != 'All':
                runs = runs[runs[field] == selection]
        st.dataframe(runs, hide_index=True)


if __name__ == '__main__' and '--demo' in sys.argv:
    demo()
elif __name__ == '__main__':
    build()
    export()
    sys.exit(subprocess.call([sys.executable, '-B', str(ROOT/'scripts/audit_slides_final.py')]))
