"""Build the IE212 defense deck on Windows with Segoe UI and PowerPoint."""
import re
import subprocess
import sys
from pathlib import Path
from functools import lru_cache

from docx import Document
from io import BytesIO
from PIL import Image, ImageFont, ImageDraw
from pptx import Presentation
from pptx.util import Inches as I, Pt
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, MSO_AUTO_SIZE, PP_ALIGN
from pptx.dml.color import RGBColor

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs'
ASSET = DOC / 'assets'
OUT = DOC / 'IE212_Slide_Trinh_Bay.pptx'
W = 13.333
N, D, T, H, G = '1B365D', '0F2744', '0E7490', 'C85A17', '15803D'
BG, WHITE, LINE, INK = 'F8FAFC', 'FFFFFF', 'CBD5E1', '203952'
rgb = RGBColor.from_string
deck = Presentation()
deck.slide_width, deck.slide_height = I(W), I(7.5)


def box(x,y,w,h,color,border=False):
    s = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE,I(x),I(y),I(w),I(h))
    s.shadow.inherit = False
    s.fill.solid()
    s.fill.fore_color.rgb = rgb(color)
    if border:
        s.line.color.rgb = rgb(LINE)
        s.line.width = Pt(1)
    else:
        s.line.fill.background()


@lru_cache(None)
def font(pt,bold):
    return ImageFont.truetype('segoeuib.ttf' if bold else 'segoeui.ttf',round(pt*4))


def text(x,y,w,h,s,pt=16,c=INK,b=False,center=False):
    # Break lines explicitly so PowerPoint and PDF have the same line endings.
    while True:
        face = font(pt,b)
        lines = []
        for para in s.split('\n'):
            line = ''
            for word in para.split():
                test = (line+' '+word).strip()
                if line and face.getlength(test)>w*280:
                    lines.append(line)
                    line = word
                else:
                    line = test
            lines.append(line)
        if max(map(face.getlength,lines))<=w*285 and (len(lines)*1.21+.12)*pt<=h*72:
            break
        pt -= .5
        if pt < 9:
            raise ValueError(s)
    f = slide.shapes.add_textbox(I(x),I(y),I(w),I(h)).text_frame
    f.auto_size = MSO_AUTO_SIZE.NONE
    f.word_wrap = False
    f.vertical_anchor = MSO_ANCHOR.MIDDLE
    f.margin_left = f.margin_right = f.margin_top = f.margin_bottom = 0
    p = f.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER if center else PP_ALIGN.LEFT
    p.line_spacing = Pt(pt*1.21)
    p.space_before = p.space_after = Pt(0)
    p.text = '\v'.join(lines)
    for run in p.runs:
        r = run.font
        r.name, r.size, r.bold = 'Segoe UI', Pt(pt), b
        r.color.rgb = rgb(c)


def page(section='',title=''):
    global slide
    slide = deck.slides.add_slide(deck.slide_layouts[6])
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = rgb(BG)
    n = len(deck.slides)
    box(0,7.44,W,.06,LINE)
    box(0,7.44,W*n/23,.06,T)
    text(.38,7.09,12.57,.29,f'IE212.R12 · Đồ án Cuối kỳ | {n} / 23',11,N,True,True)
    if title:
        box(.35,.24,.075,.69,H)
        text(.59,.14,12.4,.29,section.upper(),12,T,True)
        text(.56,.43,12.48,.6,title,28,N,True)


def card(x,y,w,h,title,body,color=T,size=16,kpi=19,side=False):
    box(x,y,w,h,WHITE,True)
    box(x,y,.06 if side else w,h if side else .06,color)
    a = min(h*.40,kpi/46+.08)
    text(x+.19,y+.09,w-.36,a,title,kpi,N if color==H else color,True)
    text(x+.19,y+.11+a,w-.36,h-a-.22,body,size)


def row(y,h,*items,side=False,kpi=19,size=16):
    step = 12.8/len(items)
    for j,(title,body) in enumerate(items):
        card(.35+step*j,y,step-.16,h,title,body,[T,H,G,N][j],size,kpi,side)


def strip(y,h,s):
    box(.35,y,12.64,h,N)
    text(.56,y,12.22,h,s,17,WHITE,True,True)


def grid(x,y,widths,h,rows,size=15):
    for j,items in enumerate(rows):
        xx = x
        for w,s in zip(widths,items,strict=True):
            box(xx,y,w-.014,h-.015,N if not j else WHITE if j%2 else 'E5EEF4')
            text(xx+.10,y,w-.21,h-.02,s,size,WHITE if not j else INK,j==0 or xx==x)
            xx += w
        y += h


def dashboard_view(source):
    # Reflow only the visible cells. Omit scope, notes, stage identifiers and paths.
    canvas = Image.new('RGB',(852,454),'white')
    draw = ImageDraw.Draw(canvas)
    tiles = [
        ('Tổng quan · Dữ liệu mẫu',[(111,240,333,407)]),
        ('RQ1 · Tham số Burr XII',[(1569,253,1729,385),(1729,253,1905,385)]),
        ('RQ2 · Sai số trên Test',[(111,750,323,848),(496,750,580,848)]),
        ('RQ3 · Cấu hình kiểm chuẩn',[(1200,770,1310,855),(1460,770,1550,855),
                                      (1720,770,1810,855),(1980,770,2090,855)])]
    for j,(title,regions) in enumerate(tiles):
        x,y = 430*(j%2),231*(j//2)
        draw.rectangle((x,y,x+421,y+222),outline='#CBD5E1',width=2)
        draw.rectangle((x,y,x+421,y+48),fill='#1B365D')
        draw.text((x+14,y+6),title,font=font(6,True),fill='white')
        if j==1:
            # Align the parameter names with the two numeric columns.
            for k,label in enumerate(('c','λ','k')):
                draw.text((x+30,y+102+35*k),label,font=font(5,True),fill='#1B365D')
        cells=[source.crop(r) for r in regions]
        block=Image.new('RGB',(sum(c.width for c in cells),cells[0].height),'white')
        offset=0
        for cell in cells:
            block.paste(cell,(offset,0))
            offset+=cell.width
        scale=min((355 if j==1 else 404)/block.width,162/block.height)
        block=block.resize((round(block.width*scale),round(block.height*scale)),Image.Resampling.LANCZOS)
        canvas.paste(block,(x+(59 if j==1 else (422-block.width)//2),y+54+(162-block.height)//2))
    return canvas


def pipeline_labels():
    return {
        'train': 'Train · 505 mốc, gồm 180 phút khởi động',
        'structure': '+ 7 độ đo cấu trúc và 1 cờ dịch vụ chưa xuất hiện trong đồ thị',
        'spikes': '11.133 quan sát dịch vụ–phút đột biến',
        'test': '14 cấu hình cùng dự báo trên 123.626 khóa Test',
    }


def display(name,im,labels=None):
    if name=='streamlit_4tabs_grid':
        return dashboard_view(im)
    if name=='fig4_2_rq2_pipeline':
        # Word table 5.10: same service count before and after warm-up.
        # Use the original glyphs from the preceding funnel stage.
        patch=im.crop((936,666,1033,700)).convert('L')
        mask=patch.point(lambda v: max(0,min(255,round((242-v)*255/219))))
        im=im.convert('RGB')
        im.paste(im.getpixel((948,816)),(968,821,1065,855))
        im.paste((15,23,42),(968,821,1065,855),mask)
        labels = labels or pipeline_labels()
        draw = ImageDraw.Draw(im)
        def label(x,y,value,size=8,bold=False,color='#1B365D'):
            draw.text((x,y),value,font=font(size,bold),anchor='mm',fill=color)
        # Train contains the warm-up interval. Only scored rows are counted below.
        draw.rectangle((40,175,1637,387),fill='white')
        draw.rounded_rectangle((60,184,1632,376),26,'#DBEAFE','#1B365D',5)
        label(846,224,labels['train'],10,True)
        draw.rounded_rectangle((86,263,624,353),15,'#1B365D')
        label(355,306,'Khởi động · 180 phút',8,True,'white')
        label(1124,286,'378.492 dòng sau lọc · 1.201 dịch vụ',8,True)
        label(1124,331,'Cập nhật đồ thị mỗi 60 phút',8)
        draw.rectangle((1340,806,2772,846),fill=im.getpixel((2650,785)))
        label(2055,825,labels['structure'],8,True)
        draw.rectangle((90,1110,1222,1295),fill='#F8FAFC')
        label(657,1149,'Đối chiếu trên cùng tập kiểm thử',9,True)
        label(657,1201,labels['test'])
        label(657,1253,labels['spikes'],8,True)
    if name=='fig4_1_system_architecture':
        return im.crop((41,103,2809,1299))
    if name in ('rq3_latency_by_fraction','rq3_peak_rss_by_fraction'):
        # Focus both axes on the join, using the same x range and legend.
        return im.crop((round(im.width*.340),round(im.height*.068),
                        round(im.width*.673),round(im.height*.875)))
    return im


def pic(name,x,y,w,h):
    path = next(d/(name+'.png') for d in [ASSET/'figures_vi',ASSET,ROOT/'reports/figures']
                if (d/(name+'.png')).exists())
    with Image.open(path) as im:
        view = display(name,im)
        if view is not im:
            path=BytesIO()
            view.save(path,'PNG')
            path.seek(0)
            im=view
        else:
            path=str(path)
        scale = min(w/im.width,h/im.height)
        a,b = im.width*scale,im.height*scale
    slide.shapes.add_picture(path,I(x+(w-a)/2),I(y+(h-b)/2),I(a),I(b))


def panel(*items):
    box(8.61,1.21,4.38,5.77,D)
    step = 5.45/len(items)
    for j,(label,body) in enumerate(items):
        y = 1.37+j*step
        box(8.87,y+.17,.28,.055,H)
        text(9.28,y,3.53,.4,label,18,WHITE,True)
        text(8.87,y+.42,3.87,step-.48,body,16,WHITE)


def split(image,caption,*items):
    box(.35,1.21,8.07,5.77,WHITE,True)
    pic(image,.42,1.31,7.93,4.64)
    text(.57,6,7.64,.83,caption,16,N,True,True)
    panel(*items)


def build():
    page()
    box(0,0,8.5,7.03,D)
    box(.6,.61,.82,.075,H)
    text(.6,.86,7.65,.49,'BÁO CÁO ĐỒ ÁN CUỐI KỲ',20,WHITE,True)
    text(.6,1.38,7.64,.49,'MÔN CÔNG NGHỆ DỮ LIỆU LỚN (IE212.R12)',17,WHITE)
    text(.57,2.03,7.5,3.88,'Phân tích đồ thị lời gọi, nhận diện dịch vụ trọng yếu và dự báo độ trễ microservices trên dữ liệu Alibaba bằng kiến trúc Data Lakehouse',34,WHITE,True)
    text(.6,6.15,7.5,.45,'Tp. Hồ Chí Minh, 12/2026',16,WHITE)
    pic('uit_logo',9.73,.39,2.36,1.53)
    text(8.75,2,4.31,1.32,'ĐHQG TP.HCM · Trường ĐH CNTT\nKhoa Khoa học và Kỹ thuật Thông tin',17,N,True,True)
    box(9,3.64,3.8,.025,LINE)
    text(9,3.94,4,.55,'GVHD: TS. Hà Minh Tân',18,N,True)
    text(9,4.93,4,.4,'NHÓM THỰC HIỆN',14,T,True)
    text(9,5.37,4.1,1.1,'Trần Ngọc Gia Huy (24520703)\nNguyễn Thúy Vy (24522071)',17,N,True)

    page()
    box(0,0,W,1.32,D)
    text(.44,.23,12.4,.81,'Lộ trình 7 phần và phân công nhóm',32,WHITE,True)
    for j,s in enumerate(['Phạm vi bài toán','Động lực & Tiềm năng','Nghiên cứu liên quan','Phương pháp','Kết quả & Định hướng','Kết luận & Phát triển','Tài liệu tham khảo']):
        y = 1.63+j*.765
        box(.4,y,.59,.59,T if j!=4 else N)
        text(.4,y,.59,.59,str(j+1),19,WHITE,True,True)
        text(1.22,y,4.55,.59,s,19,N,True)
    card(5.85,1.65,7.14,2.45,'Nguyễn Thúy Vy   ·   100%','Thu thập, kiểm toán liên nguồn, Silver và Gold. Phân tích NetworKit, baseline, LightGBM, DuckDB và Pandas. Chạy thực nghiệm, soạn slide, phát triển Tab tổng quan và Tab RQ1.',T,17,21,True)
    card(5.85,4.35,7.14,2.45,'Trần Ngọc Gia Huy   ·   100%','Thiết kế Bronze, Docker, MinIO và Iceberg REST. Kiểm toán trace và khóa dự báo, xây dựng biến đồng trú, Ridge, kiểm định, P95 và PySpark. Phát triển Tab RQ2 và Tab RQ3, chuẩn bị demo.',H,17,21,True)

    page('1  /  Phạm vi bài toán','Dịch vụ nào cần được ưu tiên giám sát?')
    row(1.28,3.04,('12 giờ','Alibaba v2021 · 43.200 giây, 721 mốc phút. 38 tệp telemetry nén 35,89 GiB. Lấy 200/1.999 phân vùng CASPER với seed = 1217.'),
        ('15,39 GiB RAM','AMD Ryzen 7 5700U · 6 GiB/worker. Hybrid Lakehouse dùng Iceberg REST và MinIO trên mẫu 10 phút, Parquet ZSTD trên 12 giờ.'),
        ('633 dịch vụ','Top 5% theo tải đến. Xếp hạng cấu trúc theo PageRank hoặc bậc. Riêng P95 chọn 68 siêu dịch vụ theo mật độ RPC trên Train.'),kpi=27)
    row(4.57,2.36,('RQ1   /   Cấu trúc','Mức tập trung tải và vị trí trên mạng liên hệ thế nào với độ trễ?'),
        ('RQ2   /   Dự báo','Đồ thị và đồng trú có giảm sai số phút kế tiếp sau khi kiểm soát lịch sử?'),
        ('RQ3   /   Hiệu năng','Khi tăng dữ liệu và số lõi, chi phí thay đổi ra sao? Quét lõi PySpark và DuckDB, giữ Pandas ở 1 lõi.'),side=True)

    page('2  /  Động lực chọn đề tài','Từ quan sát hệ thống đến quyết định vận hành')
    strip(1.31,.88,'Một dịch vụ nhận nhiều lời gọi có nhất thiết phản hồi chậm?')
    row(2.47,3.34,('01','Tải lớn và độ trễ cao có thể xuất hiện ở các dịch vụ khác nhau. SRE cần phân biệt nơi tập trung lưu lượng với nơi người dùng phải chờ lâu.'),
        ('02','Lịch sử riêng của dịch vụ đã chứa tín hiệu dự báo. Chi phí dựng đồ thị và ghép máy chủ chỉ hợp lý nếu thông tin mới giúp giảm sai số.'),
        ('03','Máy phổ thông có giới hạn RAM. Một phép ghép nhanh có thể cần nhiều dung lượng đĩa tạm hoặc dừng khi vượt ngưỡng bộ nhớ.'),side=True,kpi=32,size=18)
    text(.43,6.01,12.46,.85,'Giám sát SRE                 →                 Phân bổ tài nguyên                 →                 Chọn động cơ theo ngân sách',18,T,True,True)

    page('3  /  Nghiên cứu liên quan','Các nghiên cứu trước đo gì trên mạng microservices?')
    grid(.35,1.21,[3.57,4.5],1.15,[
        ('Công trình','Đóng góp dùng để đối chiếu'),
        ("[1] Luo et al. · ACM SoCC '21\npp. 412–426","Đặc trưng kích thước, độ sâu, phân bố bậc và giao thức của trace Alibaba."),
        ("[2] Huye et al.\nACM/SPEC ICPE '24","Phân tích bất nhất cha–con và cách tổ chức lại trace trong CASPER."),
        ('[3] Winchester et al.\narXiv:2504.13141, 2025','Phân tích biến đổi của quan hệ phụ thuộc theo thời gian.'),
        ('[4] Bakhtin et al.\nIEEE ICSA, 2025','Đánh giá vai trò của dịch vụ qua các độ đo trung tâm trên đồ thị tĩnh.')],16)
    panel(('Độ tin cậy','So sánh kết luận trên tập trace quan sát được và tập liên thông từ gốc.'),
          ('Giá trị dự báo','So sánh sai số giữa các bậc đặc trưng trên cùng tập kiểm thử.'),
          ('Chi phí thực thi','Chạy size_scaling, đối soát 12/12 đầu ra đạt rồi mới chạy core_scaling.'))

    page('4.1  /  Phương pháp','Alibaba v2021 có bốn nguồn và bốn vấn đề cần kiểm tra')
    grid(.35,1.22,[3,2.21,4.16,3.27],.59,[
        ('Nguồn','Nhịp','Đơn vị quan sát','Nội dung'),
        ('Node','30 s','Nút máy chủ','CPU và bộ nhớ'),
        ('MSResource','30 s','Container trên nút','Tài nguyên sử dụng'),
        ('MSRTQps','60 s','Container và metric','380,8 triệu dòng'),
        ('MSCallGraph','CASPER','Lời gọi trong trace','99,72 triệu dòng')])
    row(4.38,2.57,('Lệch nhịp','Gom 30 s về 60 s trước khi ghép để tránh nhân bản dòng.'),
        ('Khác mẫu số','Năng lực nút chưa công bố. Không trừ trực tiếp CPU container khỏi CPU nút.'),
        ('Trùng chỉ số','Mẫu có HTTP_MCR = HTTP_RT. Silver gắn cờ cả hai loại chỉ số.'),
        ('Trace bất nhất','Kiểm tra RT âm của mq và liên kết thiếu cha theo Huye [2].'))

    page('4.2  /  Phương pháp','Kiến trúc Hybrid Data Lakehouse trên một nút')
    pic('fig4_1_system_architecture',.18,1.72,9.91,4.75)
    text(.25,1.13,9.74,.53,'Từ dữ liệu nguồn đến bảng phân tích và kết quả thực nghiệm',17,N,True,True)
    box(10.16,1.15,2.99,5.85,D)
    for j,(a,b) in enumerate([
          ('Bronze','Kiểm kê 238 tệp bằng SHA-256 để truy nguyên dữ liệu đầu vào.'),
          ('Silver','Nghiệm thu 8 bảng qua Iceberg REST và MinIO trên mẫu 10 phút. Toàn kỳ 12 giờ dùng Parquet ZSTD.'),
          ('Gold','Dùng chung cho RQ1–RQ3. Tách đồ thị toàn kỳ khỏi biến dự báo.')]):
        y=1.27+1.9*j
        text(10.35,y,2.61,.42,a,18,WHITE,True)
        text(10.35,y+.44,2.61,1.39,b,15,WHITE)

    page('4.3  /  Phương pháp  ·  RQ1','Từ hai phía của lời gọi đến đồ thị có hướng')
    row(1.24,2.86,('Ghép quan sát','Nhóm theo traceid và rpcid. Đối chiếu phía gọi và phía nhận, cách ly nhóm mơ hồ, gắn cờ tự nối và đầu mút thiếu.'),
        ('Ký hiệu theo Luo [1]','http → HTTP, rpc → RPC, mq → MQ\ndb → IP(S2D), mc → IP(S2M)\nuserDefined → IP(S²) là quy ước của nhóm.'),
        ('Đo cấu trúc','NetworKit tính PageRank (α = 0,85), Betweenness và K-core. Gini đo bất bình đẳng của tải đến.'),size=16)
    strip(4.31,.84,'Burr Type XII · Cắt tại phân vị 99%     |     CDF cơ sở F(x) = 1 − [1 + (x/λ)ᶜ]⁻ᵏ')
    text(.58,5.37,12.04,1.32,'Lấy hiệu CDF ở hai biên từng ô, chuẩn hóa xác suất trên miền cắt rồi so sánh AIC và KS. Với telemetry, dùng Spearman và hiệu chỉnh Holm. Tương quan không xác lập nhân quả.',20,N,True,True)

    page('4.4  /  Phương pháp  ·  RQ2','Dự báo phút kế tiếp trên cùng tập dịch vụ–phút')
    pic('fig4_2_rq2_pipeline',.34,1.14,9.27,5.76)
    for j,(a,b) in enumerate([
        ('Trục thời gian','Train 505 phút gồm 180 phút khởi động. Validation và Test mỗi tập 108 phút.'),
        ('Common Cohort','939.463 → 627.414 dòng\nA (47) → A_id (52) → B (60) → B_dynamic (67) → C (76)'),
        ('Giới hạn','window_progress biết biên kỳ. A_id và chuẩn hóa hạ nguồn ở B_dynamic, C dùng nhãn toàn Train sau khởi động.')]):
        card(9.75,1.19+j*1.97,3.24,1.84,a,b,[T,N,H][j],14,17,True)

    page('4.5  /  Phương pháp  ·  RQ2 và RQ3','Huấn luyện, kiểm định cặp và kiểm chuẩn công cụ')
    for j,(a,b) in enumerate([
        ('Huấn luyện RQ2','Dự báo log(1+y) với LightGBM L₁ và Ridge L₂ (α ≤ 100, chặn log [−20, 20]). Nhánh P95 dùng LightGBM C với 76 biến trên 68 siêu dịch vụ.'),
        ('Kiểm định RQ2','Wilcoxon–Holm ghép cặp sai số trên 1.187 dịch vụ. Moving-block bootstrap lấy lại mẫu theo khối 15 phút để giữ phụ thuộc ngắn hạn.'),
        ('Kiểm chuẩn RQ3','Trần 6 GiB/worker. 45 cấu hình đạt có 3 lượt đo. Watchdog ngắt 7 cấu hình Pandas khi vượt ngưỡng RSS (không có thời gian hoàn thành hợp lệ).')]):
        y = 1.24+j*1.58
        box(.35,y,3.49,1.4,[N,T,D][j])
        text(.54,y,3.14,1.4,a,19,WHITE,True,True)
        text(4.12,y,8.78,1.4,b,17)
    strip(6,.89,'size_scaling 10–100%     →     12/12 đối soát số dòng và tổng kiểm     →     core_scaling 1–8 lõi')

    page('5.1  /  Kết quả  ·  Kiểm toán 12 giờ','Mỗi bước lọc thay đổi tập đỉnh và cách đếm cạnh')
    grid(.35,1.21,[4.04,1.88,2.18],.75,[
        ('Bước xử lý','Đỉnh','Cạnh'),('Quan sát ban đầu','12.731','35.384'),
        ('Lời gọi chính tắc','12.662','35.259'),('Bỏ tự nối, giữ giao thức','12.647','34.864'),
        ('Gộp theo cặp có hướng','12.647','34.847')],17)
    card(.35,5.13,8.1,1.84,'Bậc tổng trung bình · 5,5107','Giao với telemetry từ 1.049 còn 1.047 dịch vụ sau lọc. Trong đó 978 có MCR và 977 có RT.',T,17,20,True)
    panel(('99.716.385 dòng','Gom thành 75.789.040 nhóm ứng viên. Cách ly 5.421.812 nhóm mơ hồ.'),
          ('70.367.228 lời gọi','Lời gọi chính tắc chiếm 92,85% số nhóm ứng viên.'),
          ('2.082.546 trace','Có 0 trace bị cắt giữa các phân vùng, nhưng chỉ 13,43% liên thông từ gốc.'))

    page('5.2  /  Kết quả  ·  RQ1','Burr XII khớp tốt nhất, độ sâu thay đổi theo cách lọc')
    pic('luo_fig3a_callgraph_size_burr_fit',.32,1.12,6.26,4.31)
    pic('luo_fig3b_callgraph_depth_cdf',6.72,1.12,6.26,4.31)
    row(5.52,1.47,('Burr XII  ·  tốt nhất trong 4 họ','AIC = 13.015.464,72 · KS = 0,0255'),
        ('6,8027 ± 3,1614','Độ sâu trung bình ± độ lệch chuẩn trên 2.079.687 trace Gold.'),
        ('4,6346 ± 0,8603','Khi chỉ giữ 279.747 trace liên thông hoàn chỉnh từ gốc.'),size=15)

    page('5.3  /  Kết quả  ·  RQ1','Giao thức thay đổi theo tầng, bậc dịch vụ có đuôi dài')
    pic('luo_fig8b_comm_breakdown',.18,1.27,4.48,3.95)
    pic('luo_fig4_degree_4curves',4.74,1.16,8.43,4.16)
    text(.22,4.83,4.4,.46,'Tỷ lệ theo giao thức ở tầng sâu',15,N,True,True)
    text(4.76,4.97,8.38,.37,'CCDF · Nét liền biểu diễn bậc vào, nét đứt biểu diễn bậc ra.',15,N,True,True)
    row(5.43,1.51,('279.747 trace hoàn chỉnh · Tầng 1 có 100,00% HTTP','Từ tầng ≥ 2, IP(S2M) chiếm 61,87%, RPC 25,17% và HTTP 8,99%.'),
        ('12.647 dịch vụ','CDF mô tả phần lớn dịch vụ. CCDF trên thang log–log làm rõ nhóm có bậc cao.'),side=True)

    page('5.4  /  Kết quả  ·  RQ1','Tải đến vẫn tập trung khi loại cơ sở dữ liệu và bộ nhớ đệm')
    split('rq1_pareto_and_convergence','Đồ thị sau lọc có 12.647 đỉnh và 34.847 cặp cạnh có hướng.',
          ('Gini = 0,9690','Top 5% gồm 633 dịch vụ nhận 92,75% tổng số lời gọi đến.'),
          ('Gini = 0,9656','Loại db và mc còn 3.177 đỉnh. Mức tập trung cao vẫn tồn tại.'),
          ('25–100% phân vùng','Các trung bình ổn định khi tăng tỷ lệ phân vùng trong mẫu. Chưa thể suy rộng sang ngày khác.'))

    page('5.5  /  Kết quả  ·  RQ1','PageRank liên hệ với tải rõ hơn với độ trễ')
    pic('rq1_centrality_vs_latency_load',.4,1.1,12.52,3.86)
    row(5.02,1.95,('PageRank–MCR  ρ = +0,3924','Trong 1.047 dịch vụ giao nhau, 978 đủ MCR. Nhóm PageRank cao nhất đạt trung bình 42.939 lời gọi/s.'),
        ('RT trung vị · 11,24 ms','So với 15,81 ms ở nhóm cuối. Trên 977 dịch vụ, ρ với RT âm yếu ở PageRank (−0,0926) và bậc vào (−0,1173).'),
        ('Tương quan dương yếu','Bậc ra ρ = +0,1209 và K-core ρ = +0,1109. Trung gian không có ý nghĩa với p_Holm = 0,4889.'),size=15,kpi=17)

    page('5.6  /  Kết quả  ·  RQ2','Trong 14 cấu hình, LightGBM A có MAE thấp nhất')
    split('rq2_ablation_mae_bar','Trên Common Cohort, A_id, B, B_dynamic và C đều không giảm MAE của LightGBM so với A.',
          ('MAE · 4,3230 ms','A dùng lịch sử nội tại và biến thời gian. MA-15m có RMSE thấp nhất, đạt 26,2129 ms.'),
          ('Ridge A → A_id','675/1.187 dịch vụ cải thiện. Trung vị ΔMAE là +0,0582 ms.'),
          ('Một ngoại lai','Một dịch vụ có 107 mẫu đóng góp −59.197,92 ms vào ΔMAE gộp, đảo chiều kết quả trung bình.'))

    page('5.7  /  Kết quả  ·  RQ2','Phút đột biến và kiểm định cặp cho hai góc nhìn khác nhau')
    pic('rq2_spike_regime_comparison',.32,1.25,5.11,3.67)
    pic('rq2_ablation_ci_and_trajectory',5.51,1.25,7.53,3.67)
    row(5.04,1.92,('Persistence · 9,6060 ms','MAE thấp nhất trên 11.133 quan sát dịch vụ–phút đột biến.'),
        ('Siêu tham số LightGBM','A, B và C chọn cùng cấu hình. A_id và B_dynamic chọn khác, nên chênh lệch còn chịu tác động của tinh chỉnh.'),
        ('B_dynamic → C','ΔMAE = +0,0497 ms. Khoảng tin cậy dương nhưng p_Holm = 0,052836 chưa đạt ngưỡng 5%.'),side=True,size=15)

    page('5.8  /  Kết quả  ·  RQ2','Lịch sử nội tại dẫn đầu, cảnh báo P95 còn yếu')
    split('rq2_feature_importance_top15','Top 15 theo Split Gain ưu tiên lịch sử nội tại. Biến liên tục có nhiều điểm chia nên có thể được đánh giá cao.',
          ('68 siêu dịch vụ','Nhánh P95 dùng LightGBM C (76 biến) trên phút đích có ≥ 20 RPC (4.463 dòng Test).'),
          ('Sai số dự báo P95','MAE = 22,9643 ms\nRMSE = 61,2633 ms'),
          ('Cảnh báo P90 giả định','PR-AUC (Average Precision) = 0,0791 và Precision = 0,0408 đều thấp hơn tỷ lệ dương nền 9,81%.'))

    page('5.9  /  Kết quả  ·  RQ3','Quy mô 10–100% và 1–8 lõi làm thay đổi chi phí thực thi')
    for j,(name,label) in enumerate([('latency_by_fraction','Ghép · Thời gian (giây)'),
                                     ('peak_rss_by_fraction','Ghép · Đỉnh RSS (MiB)')]):
        text(.22+j*3.33,1.08,3.25,.38,label,15,N,True,True)
        pic('rq3_'+name,.22+j*3.33,1.49,3.25,2.84)
    for j,(name,color) in enumerate([('● DuckDB',N),('■ PySpark',G),('▲ Pandas',H)]):
        text(.19+2.19*j,4.39,2.18,.46,name,16,color,True,True)
    text(.28,4.92,6.4,.78,'Dấu × chỉ lượt Pandas bị ngắt. Đường ngang nét đứt là trần bộ nhớ cấu hình.',15,INK,False,True)
    pic('rq3_core_scaling_speedup',6.84,1.09,6.33,2.57)
    grid(6.84,3.72,[2.85,1.67,1.81],.51,[
        ('Toàn bộ dữ liệu','DuckDB','PySpark'),
        ('Ghép 4 lõi · phiên lõi','666,65 s','786,65 s'),
        ('Ghép 4 lõi · quy mô','516,36 s','1.014,95 s'),
        ('Tăng tốc cạnh · 8 lõi','4,042×','3,885×')],14)
    text(.39,5.88,12.54,.51,'52/52 cấu hình · 45 ok và 7 OOM do watchdog ngắt Pandas ở RSS 7.068–7.086 MiB · 12/12 đối soát PASS.',15,N,True,True)
    strip(6.43,.58,'Ghép 4 lõi, DuckDB nhanh hơn 1,18–1,97 lần và dùng 15.497 MiB đĩa tạm ở phiên quy mô. PySpark ghép đạt 2,541× ở 4 lõi và 2,395× ở 8 lõi.')

    page('5.10  /  Kết quả  ·  Đối chiếu và demo','Kết quả nào tái hiện được và kiểm tra ở đâu?')
    grid(.35,1.21,[2.07,2.04,1.63],.48,[
        ('Burr XII','IE212','Luo [1]'),('c','3,9388','5,95'),('λ','3,7908','4,46'),('k','0,2782','0,17'),
        ('Độ sâu TB','4,6346','4,27'),('Độ lệch chuẩn','0,8603','3,25')],15)
    text(.42,4.18,5.6,1.88,'Trace hoàn chỉnh có trung bình gần [1] nhưng độ phân tán nhỏ hơn. Theo tiêu chí của Huye [2], nhóm ghi nhận 1.765.933 trace thiếu cha. Khác Winchester [3], nhóm chưa kiểm tra đa ngày. Nhóm mở rộng Bakhtin [4] bằng đối chiếu telemetry.',15)
    pic('streamlit_4tabs_grid',6.14,1.13,7.03,3.75)
    card(6.27,4.97,6.7,1.10,'Demo ngoại tuyến · Streamlit 1.67.0','Đọc kết quả tổng hợp, tách khỏi thời gian đo RQ3.',T,15,17,True)
    strip(6.21,.76,'Tổng quan chất lượng     →     RQ1 · Xếp hạng     →     RQ2 · Quỹ đạo     →     RQ3 · Chi phí')

    page('6.1  /  Kết luận','Kết quả thực nghiệm và giới hạn diễn giải')
    for j,(title,items) in enumerate([
        ('Kết quả đã kiểm chứng',[
          'Kiểm toán 238 tệp liên nguồn cho thấy chỉ 13,43% trace liên thông từ gốc.',
          'Burr XII có AIC thấp nhất. RT tương quan âm yếu với PageRank và bậc vào, dương yếu với bậc ra và K-core. Top 5% nhận 92,75% tải.',
          'Common Cohort có 627.414 dòng. Trên 123.626 dòng Test, thêm đồ thị và đồng trú chưa giảm MAE so với LightGBM A.',
          'DuckDB ghép nhanh hơn 1,18–1,97 lần ở 4 lõi nhưng dùng đĩa tạm. Pandas gặp 7 trường hợp OOM.']),
        ('Giới hạn cần công khai',[
          'Iceberg chỉ được nghiệm thu trên mẫu 10 phút. Luồng 12 giờ chạy Parquet ZSTD.',
          'Có rò rỉ nội bộ Train ở A_id và chuẩn hóa hạ nguồn của B_dynamic, C. window_progress biết trước biên kỳ.',
          'Khoảng chặn log của Ridge còn rộng. Nhóm chưa kiểm định cặp với MA-5m.',
          'Cửa sổ 12 giờ thuộc nguồn lấy mẫu khoảng 0,5% lưu lượng. Phạm vi này hạn chế khả năng khái quát.'])]):
        x=.35+j*6.43
        box(x,1.22,6.21,.83,[T,D][j])
        text(x+.23,1.22,5.8,.83,title,21,WHITE,True)
        for k,s in enumerate(items):
            y=2.18+1.21*k
            box(x,y,6.21,1.11,WHITE,True)
            box(x,y,.06,1.11,[G,H][j])
            text(x+.19,y,5.86,1.11,s,16)

    page('6.2  /  Định hướng phát triển','Bốn bước kiểm chứng trước khi mở rộng ứng dụng')
    for j,(a,b) in enumerate([
        ('01    Dữ liệu và lưu trữ','Mở rộng sang nhiều ngày. Chạy cùng truy vấn qua Parquet và Iceberg toàn kỳ, kiểm tra ACID và đọc lại phiên bản cũ bằng time travel.'),
        ('02    Thông tin có tại thời điểm dự báo','Dùng temporal cross-fitting hoặc expanding window cho A_id và chuẩn hóa hạ nguồn của B_dynamic, C. Thay window_progress bằng thời gian đã trôi qua.'),
        ('03    Đối chứng dự báo','Kiểm định cặp với MA-5m, bổ sung baseline P95 và chọn ngưỡng chặn log của Ridge trên validation.'),
        ('04    Hiệu năng trên cụm','Lặp lại kiểm chuẩn trên cụm đa nút. Đồng nhất chu kỳ đo đĩa tạm giữa các động cơ và giữ cổng đối soát đầu ra.')]):
        card(.35+j%2*6.43,1.32+j//2*2.89,6.21,2.66,a,b,[T,H,N,G][j],18,20)

    page('7  /  Tài liệu tham khảo','Tài liệu tham khảo và hỏi đáp')
    refs = [p.text for p in Document(DOC/'IE212_Bao_cao_do_an.docx').paragraphs if re.match(r'^\[\d+\] ',p.text)]
    assert len(refs)==20
    for col in range(2):
        block=refs[col*10:col*10+10]
        x=.36+col*6.42
        y=1.11
        weights=[len(s)+42 for s in block]
        for j,s in enumerate(block):
            height=5.12*weights[j]/sum(weights)
            text(x,y,.39,height,s.split()[0],10,T,True)
            text(x+.42,y,5.81,height,s.split(' ',1)[1],11,N)
            y+=height
    strip(6.36,.63,'Cảm ơn TS. Hà Minh Tân và các bạn đã lắng nghe. Nhóm xin mời câu hỏi.')
    deck.save(OUT)


def export():
    import win32com.client
    app = win32com.client.DispatchEx('PowerPoint.Application')
    try:
        pres = app.Presentations.Open(str(OUT),ReadOnly=True,WithWindow=False)
        try:
            pres.SaveAs(str(OUT.with_suffix('.pdf')),32)
        finally:
            pres.Close()
    finally:
        if app.Presentations.Count == 0:
            app.Quit()


if __name__ == '__main__':
    build()
    export()
    subprocess.run([sys.executable,'-B',str(ROOT/'scripts/audit_slides_final.py')],check=True)
