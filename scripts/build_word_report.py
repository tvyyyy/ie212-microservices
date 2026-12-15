"""Rebuild the UIT report with desktop Word."""
import io, csv, json, os, re, subprocess, tempfile
from pathlib import Path
import pymupdf
from PIL import Image, ImageDraw, ImageFont
from docx import Document
from docx.shared import Cm, Pt, RGBColor
from docx.enum.text import WD_TAB_ALIGNMENT, WD_TAB_LEADER
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

ROOT=Path(__file__).resolve().parents[1]
DOC=ROOT/'docs'
OUT=DOC/'IE212_Bao_cao_do_an.docx'
FIG=ROOT/'reports/figures'
VI=DOC/'assets/figures_vi'
NAVY='1B365D'
T=['']+(DOC/'main.tex').read_text('utf8').splitlines()
RAW=ROOT/'artifacts/full12h'
if not RAW.exists():
    RAW=Path(subprocess.check_output(['git','rev-parse','--path-format=absolute','--git-common-dir'],cwd=ROOT,text=True).strip()).parent/'artifacts/full12h'


def data(name):
    return json.loads(next(RAW.glob('*/'+name+'.json')).read_bytes())


def rows(name):
    with (ROOT/'reports/tables'/(name+'.csv')).open(encoding='utf-8-sig') as f:
        return list(csv.reader(f))[1:]


def translate():
    VI.mkdir(exist_ok=True)
    labels='Độ trễ trung bình|Trung bình 5 phút|Mã dịch vụ|Cực đại 5 phút|Trung bình 30 phút|Trung vị huấn luyện|Trễ trước 1 phút|Trung bình 15 phút|Độ lệch chuẩn 15 phút|Độ lệch chuẩn 5 phút|Trễ trước 2 phút|Cực đại 15 phút|Trễ trước 5 phút|Độ lệch chuẩn 30 phút|Tiến độ cửa sổ'
    for name,title,x,y in [
        ('luo_fig3a','Phân phối tích lũy kích thước đồ thị lời gọi','Số dịch vụ phân biệt trong mỗi trace','Xác suất tích lũy'),
        ('luo_fig3b','Phân phối độ sâu và tỷ lệ tích lũy','Độ sâu lời gọi (tầng)','Tỷ lệ (%)'),
        ('luo_fig4','Phân phối tích lũy bậc toàn mạng và theo trace','Bậc vào hoặc bậc ra','Xác suất tích lũy'),
        ('rq2_feature','LightGBM bậc C · 15 đặc trưng có tổng độ lợi cao nhất','Tổng độ lợi khi phân tách','')]:
        src=next(FIG.glob(name+'*.png'))
        im=Image.open(src)
        before=im.copy()
        d=ImageDraw.Draw(im)
        font=ImageFont.truetype('arial.ttf',22)
        mid=465 if y else 620
        d.rectangle((0,0,im.width,39),'white')
        d.text((mid,21),title,font=font,anchor='mm',fill='#222222')
        bottom=567 if y else 634
        d.rectangle((200,bottom,950,im.height),'white')
        d.text((mid,bottom+14),x,font=font,anchor='mm',fill='#222222')
        if y:
            strip=Image.new('RGB',(410,39),'white')
            ImageDraw.Draw(strip).text((205,19),y,font=font,anchor='mm',fill='#222222')
            im.paste(strip.transpose(Image.Transpose.ROTATE_90),(0,80))
        else:
            d.rectangle((0,50,195,585),'white')
            for j,label in enumerate(labels.split('|')):
                d.text((189,81+34*j),label,font=ImageFont.truetype('arial.ttf',17),anchor='rm',fill='black')
        im.save(VI/src.name)
        rect=(40,40,im.width,566) if y else (196,40,im.width,633)
        if Image.open(VI/src.name).crop(rect).tobytes()!=before.crop(rect).tobytes():
            raise RuntimeError(f'Plot pixel mismatch after localizing {src.name}')


def clean(s):
    def cite(m):
        keys=['luo2021','huye2024','winchester2025','bakhtin2025']
        return ', '.join('['+str(keys.index(k)+1)+']' for k in m[1].split(','))
    s=re.sub(r'\\cite\{([^}]+)\}',cite,s.strip())
    s=re.sub(r'\\href\{.*?\}\{(.*?)\}',r'\1',s)
    for a,b in [(r'\item ',''),(r'\%', '%'),('~',' '),('---','—'),('--','–'),('$',''),
                ('{,}',','),(chr(96)*2,'“'),("''",'”'),(r'\,','.'),(r'\ ', ' '),(r'\_', '_'),
                ('^{-6}','⁻⁶'),('^{20}','²⁰'),(r'\{','{'),(r'\}','}'),(r'\text{-}','-')]:
        s=s.replace(a,b)
    for _ in range(4):
        s=re.sub(r'\\(?:textbf|textit|mathrm|text|mathit|texttt)\{([^{}]*)\}',r'\1',s)
    for a,b in dict(to='→',ge='≥',le='≤',times='×',approx='≈',pm='±',rho='ρ',alpha='α',lambda_='λ',Delta='Δ',mu='μ',sigma='σ',lfloor='floor(',rfloor=')',dots='…',infty='∞',log='log',exp='exp',cdot='·',sum='Σ',mid='|',in_='thuộc').items():
        s=s.replace('\\'+a.rstrip('_'),b)
    return s.replace(r'\textbf','').replace('L_1','L₁').replace('{','').replace('}','').replace(r'\;',' ')


def tex_numbers(line):
    return re.findall(r'\d+(?:[.,]\d+)*',clean(T[line]))


def vn(value):
    return format(value,',').translate(str.maketrans('.,',',.'))


def telemetry():
    entries=json.loads((ROOT/'artifacts/manifest/bronze_manifest.json').read_bytes())['entries']
    sizes=[e['source_size_bytes'] for e in entries.values() if e['dataset'].startswith('oss_')]
    return len(sizes),format(sum(sizes)/2**30,'.2f').replace('.',',')



def node(parent,name,**attrs):
    el=OxmlElement('w:'+name)
    for k,v in attrs.items():
        el.set(qn('w:'+k),str(v))
    parent.append(el)
    return el


def style(run,size=13,b=False,i=False,color='000000'):
    run.font.name='Times New Roman'
    run.font.size=Pt(size)
    run.bold=b
    run.italic=i
    run.font.color.rgb=RGBColor.from_string(color)
    return run


def para(s='',size=13,b=False,i=False,align=3,new=False,keep=False,color='000000',level=0):
    p=doc.add_paragraph(style='Heading '+str(level) if level else 'Normal')
    p.alignment=align
    f=p.paragraph_format
    f.page_break_before=new
    f.keep_with_next=keep
    f.space_before=Pt(5 if level else 0)
    f.space_after=Pt(6)
    f.line_spacing=1.3
    style(p.add_run(s),size,b,i,color)
    return p


def prose(*items):
    for x in items:
        para(clean(T[x]) if isinstance(x,int) else x)


def heading(s,new=False):
    level=1 if s.startswith(('CHƯƠNG','TÀI LIỆU')) else (3 if re.match(r'\d+\.\d+\.\d+',s) else 2)
    if level==1:
        global chapter,counts
        chapter=s[7:8]
        counts={'Bảng':0,'Hình':0}
    entries['MỤC LỤC'].append(s)
    para(s,[0,16,14,13][level],True,level==3,1 if level==1 else 0,new or level==1,True,NAVY if level<3 else '000000',level)


def caption(kind,title,new=False):
    counts[kind]+=1
    s=f'{kind} {chapter}.{counts[kind]}. {title}'
    tab=kind=='Bảng'
    entries['DANH MỤC BẢNG' if tab else 'DANH MỤC HÌNH ẢNH'].append(s)
    para(s,12,tab,True,1,new,tab)


def table(title,headers,body,widths=None,new=False,pad=2):
    if title:
        caption('Bảng',title,new)
    grid=([headers.split('|')] if headers else [])+list(body)
    n=len(grid[0])
    t=doc.add_table(rows=0,cols=n)
    t.autofit=False
    borders=node(t._tbl.tblPr,'tblBorders')
    for k in ['top','bottom','left','right','insideH','insideV']:
        node(borders,k,val='single' if headers else 'nil',sz=4,color='B0BEC5')
    margins=node(t._tbl.tblPr,'tblCellMar')
    for k in ['left','right']:
        node(margins,k,w=45,type='dxa')
    for col,w in zip(t.columns,widths or [16/n]*n):
        col.width=Cm(w)
    for j,line in enumerate(grid):
        assert len(line)==n,line
        row=t.add_row()
        pr=row._tr.get_or_add_trPr()
        node(pr,'cantSplit')
        head=bool(headers and not j)
        if head:
            node(pr,'tblHeader')
        for k,(cell,value) in enumerate(zip(row.cells,line)):
            node(cell._tc.get_or_add_tcPr(),'shd',fill=NAVY if head else ('F8FAFC' if j%2==0 and headers else 'FFFFFF'))
            p=cell.paragraphs[0]
            p.alignment=0 if len(str(value))>28 or not headers else 1
            f=p.paragraph_format
            f.space_before=f.space_after=Pt(pad)
            f.line_spacing=1.0
            f.keep_with_next=head
            style(p.add_run(str(value) or '–'),10.5 if headers else 13,head or (not headers and k==0),False,'FFFFFF' if head else '000000')


def picture(prefix,title='',width=15,new=False):
    path=next(p for folder in (VI,FIG,DOC/'assets') for p in folder.glob(prefix+'*.png'))
    p=para(align=1,new=new,keep=True)
    p.paragraph_format.line_spacing=1.0
    source=str(path)
    if prefix=='streamlit':
        source=io.BytesIO()
        with Image.open(path) as screen:
            screen.crop((380,100,screen.width,screen.height)).save(source,'PNG')
        source.seek(0)
    p.add_run().add_picture(source,width=Cm(width))
    if title:
        caption('Hình',title)


def front():
    def center(s,size=14,new=False):
        return para(s,size,True,False,1,new,color=NAVY if size>=16 else '000000')
    center('ĐẠI HỌC QUỐC GIA THÀNH PHỐ HỒ CHÍ MINH').paragraph_format.space_before=Pt(24)
    center('TRƯỜNG ĐẠI HỌC CÔNG NGHỆ THÔNG TIN')
    center('KHOA KHOA HỌC VÀ KỸ THUẬT THÔNG TIN')
    picture('uit_logo',width=3.4)
    center('BÁO CÁO ĐỒ ÁN CUỐI KỲ',20).paragraph_format.space_before=Pt(24)
    center('MÔN CÔNG NGHỆ DỮ LIỆU LỚN',16)
    center('ĐỀ TÀI: PHÂN TÍCH ĐỒ THỊ LỜI GỌI, NHẬN DIỆN DỊCH VỤ TRỌNG YẾU VÀ DỰ BÁO ĐỘ TRỄ MICROSERVICES TRÊN DỮ LIỆU ALIBABA BẰNG KIẾN TRÚC DATA LAKEHOUSE',16).paragraph_format.space_before=Pt(30)
    table('',None,[['GVHD:','TS. Hà Minh Tân'],['Lớp:','IE212.R12']],[6,10],pad=5)
    center('Nhóm sinh viên thực hiện').paragraph_format.space_before=Pt(30)
    names=[['1','Trần Ngọc Gia Huy','24520703'],['2','Nguyễn Thúy Vy','24522071']]
    table('','STT|Họ Tên|MSSV',names,[2,9,5],pad=5)
    center('Tp. Hồ Chí Minh, 12/2026').paragraph_format.space_before=Pt(76)
    center('NHẬN XÉT CỦA GIÁO VIÊN HƯỚNG DẪN',16,True)
    for _ in range(16):
        para('.'*135).paragraph_format.space_after=Pt(12)
    for s in ['Tp. Hồ Chí Minh, ngày …… tháng …… năm 2026','Người nhận xét','(Ký tên và ghi rõ họ tên)']:
        para(s,13,s.startswith('Người'),not s.startswith('Người'),1).paragraph_format.left_indent=Cm(6)
    center('BẢNG PHÂN CÔNG, ĐÁNH GIÁ THÀNH VIÊN',16,True)
    jobs=['Khởi tạo kho mã nguồn, cấu hình YAML và hạ tầng Docker Compose (MinIO, Apache Iceberg REST, PySpark, DuckDB); xây dựng tầng Bronze bất biến, kiểm định cấu trúc dấu vết và thống kê đồ thị Gold; thiết kế cổng kiểm soát chống rò rỉ dữ liệu & đồng nhất tập kiểm thử; cài đặt đặc trưng đồng trú, mô hình Ridge, hệ thống kiểm định thống kê RQ2 (Wilcoxon–Holm, Moving-Block Bootstrap) và mở rộng dự báo P95; thiết kế kiểm chuẩn hiệu năng RQ3 (PySpark và mở rộng 1–8 lõi), phát triển Dashboard Streamlit (tab RQ2, RQ3), biên soạn kết quả RQ2–RQ3 và kiểm toán số liệu cuối cùng.',
          'Xây dựng từ điển dữ liệu thực chứng 4 bảng Alibaba v2021, thu thập dữ liệu mẫu và toàn bộ 12 giờ (38 tệp telemetry, 200 phân vùng CASPER), khảo sát chất lượng và độ phủ liên nguồn; cài đặt tầng Silver (tổng hợp 30s→60s Node/MSResource, chuẩn hóa MSRTQps, khử trùng lặp hai phía MSCallGraph), bảng cạnh dịch vụ và nhãn mục tiêu độ trễ; triển khai phân tích trung tâm mạng NetworKit, đối chiếu trung tâm–telemetry, mô hình baseline & LightGBM, cài đặt DuckDB/Pandas cho RQ3; vận hành thực nghiệm toàn phần 12 giờ và 52 cấu hình kiểm chuẩn trên máy chủ thực nghiệm, phát triển Dashboard Streamlit (tab RQ1), biên soạn mở đầu/phương pháp/RQ1 và slide thuyết trình.']
    table('','MSSV|Họ Tên|Phân công công việc|Đánh giá hoàn thành',[[a[2],a[1],job,'Hoàn thành tốt (100%)'] for a,job in zip(names,jobs)],[2,2.6,9,2.4],pad=8)
    center('LỜI CẢM ƠN',16,True)
    prose('Nhóm chúng em xin chân thành cảm ơn TS. Hà Minh Tân, giảng viên hướng dẫn môn Công nghệ Dữ liệu Lớn lớp IE212.R12, Khoa Khoa học và Kỹ thuật Thông tin, Trường Đại học Công nghệ Thông tin – Đại học Quốc gia Thành phố Hồ Chí Minh.',
          'Quá trình thực hiện đồ án giúp chúng em hiểu rõ hơn trách nhiệm của người phân tích khi làm việc với dữ liệu vận hành. Một quyết định tưởng như nhỏ trong bước đọc tệp, ghép thời gian hay xác định khóa có thể làm thay đổi cả tập dịch vụ được đánh giá. Chúng em trân trọng cơ hội vận dụng kiến thức của học phần để lần theo những thay đổi ấy từ bản ghi nguồn đến kết luận thực nghiệm.',
          'Nhóm xin cảm ơn các tác giả đã công bố dấu vết Alibaba và bộ dữ liệu CASPER, cùng cộng đồng phát triển các công cụ mã nguồn mở được sử dụng trong đồ án. Nhóm chịu trách nhiệm về việc lựa chọn phương pháp, xử lý dữ liệu và diễn giải kết quả trong báo cáo này.')
    para('Nhóm sinh viên thực hiện',b=True,align=2)
    center('LỜI MỞ ĐẦU',16,True)
    prose('Khi một yêu cầu mua hàng phản hồi chậm, dịch vụ tiếp nhận có thể đang chờ một lời gọi ở sâu trong chuỗi xử lý. Nếu chỉ nhìn tải CPU của máy tiếp nhận, người vận hành dễ bỏ qua thời gian chờ ấy. Nếu chỉ quan sát sơ đồ phụ thuộc, họ lại thiếu thông tin về cường độ truy cập và trạng thái tài nguyên tại thời điểm xảy ra chậm trễ.',
          'Báo cáo khai thác dấu vết Alibaba để đặt hai góc nhìn này cạnh nhau. Từ các bản ghi lời gọi, nhóm dựng lại quan hệ giữa dịch vụ và đo mức tập trung của lưu lượng. Từ các chuỗi đo định kỳ, nhóm xây dựng nhãn độ trễ theo phút và kiểm tra liệu thông tin về hàng xóm trên đồ thị có giúp dự báo ngoài phần đã biết từ lịch sử của dịch vụ hay không.',
          'Việc kết hợp các nguồn đặt ra một khó khăn về phương pháp. Một dịch vụ vắng mặt trong mẫu lời gọi vẫn có thể có tải thực. Một phút thiếu quan sát vẫn có thể chứa yêu cầu chậm. Vì vậy, mỗi kết quả trong báo cáo đi kèm đơn vị quan sát và tiêu chí chọn mẫu. Các trường hợp loại khỏi phép tính vẫn được ghi nhận trong kiểm toán chất lượng.',
          'Giới hạn bộ nhớ của máy thực nghiệm cũng ảnh hưởng đến những phép phân tích có thể hoàn thành. Nhóm so sánh các công cụ trên cùng đầu vào, kiểm tra kết quả trước khi đọc thời gian và giữ lại thông tin về các lượt hết bộ nhớ. Cách trình bày này giúp người đọc lựa chọn công cụ theo loại truy vấn và ngân sách tài nguyên.',
          'Kết quả được diễn giải trong phạm vi cửa sổ công khai. Đặc biệt, mối liên hệ giữa vị trí trung tâm và tải, giá trị bổ sung của một biến dự báo và tác động của một can thiệp vận hành là những câu hỏi cần các thiết kế bằng chứng khác nhau.')


def introduction():
    heading('CHƯƠNG 1. GIỚI THIỆU VÀ LÝ DO CHỌN ĐỀ TÀI')
    heading('1.1. Bối cảnh')
    prose(96)
    heading('1.2. Động lực và tiềm năng của đề tài')
    prose('Một dịch vụ được nhiều bên gọi là ứng viên cần theo dõi vì thay đổi ở đó có thể ảnh hưởng đến nhiều luồng xử lý. Tuy nhiên, dịch vụ nhận phần lớn lưu lượng có thể được cấp phát đủ tài nguyên để duy trì độ trễ thấp. Xếp hạng theo số lời gọi và xếp hạng theo nguy cơ phản hồi chậm vì thế có thể dẫn đến những lựa chọn khác nhau.',
          'Nếu lịch sử tại chỗ đã cho dự báo tốt, chi phí tính lại đồ thị theo thời gian cần được cân nhắc. Ngược lại, nếu tín hiệu từ dịch vụ phụ thuộc đi trước sự gia tăng độ trễ, việc duy trì các cạnh theo thời gian có thể có giá trị ngay cả khi sơ đồ tĩnh thay đổi ít.')
    heading('1.3. Vấn đề cần giải quyết')
    prose(98)
    heading('1.4. Mục tiêu và câu hỏi nghiên cứu',True)
    prose(100,102,103,104)
    heading('1.5. Phạm vi bài toán và bố cục báo cáo')
    prose(clean(T[107]).split('Bốn đóng góp')[0],
          'Chương 2 định vị công trình liên quan. Chương 3 trình bày cơ sở lý thuyết. Chương 4 xác lập quy trình và tiêu chí kiểm tra. Chương 5 báo cáo thực nghiệm. Chương 6 đối chiếu bằng chứng với nghiên cứu trước. Chương 7 tổng kết và đề xuất hướng phát triển.')
    heading('CHƯƠNG 2. TỔNG QUAN TÀI LIỆU VÀ CÔNG TRÌNH LIÊN QUAN')
    heading('2.1. Các công trình liên quan')
    prose(120,122,124,clean(T[126]).split(' Do đó')[0])
    table('Phạm vi và đơn vị phân tích của các công trình','Nghiên cứu|Dữ liệu|Đồ thị|Vấn đề trọng tâm',
          [[clean(x) for x in T[i].rstrip(' \\').split('&')] for i in range(136,141)],[3,3.3,3.4,6.3],True,pad=4)
    heading('2.2. Phân tích nghiên cứu của Luo và khoảng trống nghiên cứu')
    prose('Luo và cộng sự [1] đặt cấu trúc lời gọi trong bối cảnh thực thi. Cùng một chuỗi xử lý có thể được mô tả bằng số dịch vụ phân biệt, tầng sâu nhất và loại giao tiếp ở từng tầng. Khi một dịch vụ lặp lại lời gọi đến cùng đích, số lần tương tác tăng trong khi số đích phân biệt giữ nguyên. Tách hai đại lượng này là điều kiện để tái hiện đúng phân bố kích thước.',
          'Độ sâu đặt ra vấn đề khác. Định danh phân cấp có thể còn nguyên dù sự kiện ở tầng cha bị thiếu. Giữ tiền tố cho biết vị trí được ghi nhận, còn đòi hỏi đường liên thông đến gốc sẽ loại nhiều chuỗi. Nếu xác suất mất bản ghi tăng theo chiều dài chuỗi thì phép lọc này ưu tiên trace ngắn. Do đó nhóm đối chiếu cả hai tập thay vì chọn tập có trung bình gần bài gốc nhất.',
          'Ở mức toàn mạng, một cạnh hiếm vẫn làm tăng bậc khi kéo dài cửa sổ. Bởi vậy, so sánh với [1] cần xét đồng thời thời lượng, cách lấy mẫu và định nghĩa cạnh. Đồ án bổ sung phép kiểm tra xem mức tập trung tải có còn cao sau khi bỏ nút lưu trữ và liệu thứ hạng cấu trúc có đi kèm tải đo độc lập hay không.',
          'Khoảng trống tiếp theo nằm giữa mô tả và dự báo. Đồ thị toàn kỳ chứa cả hành vi sau thời điểm cần dự đoán. Để đánh giá khả năng ứng dụng, nhóm dựng lại thông tin sẵn có trước từng mốc dự báo và đo chi phí xử lý dữ liệu phục vụ phân tích.')


def methods():
    heading('CHƯƠNG 3. CƠ SỞ LÝ THUYẾT VÀ KỸ THUẬT')
    heading('3.1. Microservices, dấu vết phân tán và đồ thị lời gọi')
    prose('Một yêu cầu đi qua nhiều dịch vụ tạo ra các sự kiện có chung mã trace. Trong một trace, mã rpcid phân cấp cho biết vị trí của lời gọi. Khi bỏ thành phần cuối của mã, ta có tiền tố cần tìm ở nút cha. Kiểm tra sự tồn tại của tiền tố và kiểm tra dịch vụ nhận ở cha có trùng dịch vụ gọi ở con là các phép thử độc lập [2].',
          'Sau khi gộp theo dịch vụ, chuỗi quay về một dịch vụ trước đó tạo chu trình dù các sự kiện có thứ tự phân cấp. Vì vậy độ sâu được tính trên trace, còn lưu lượng đến được cộng theo dịch vụ đích.',
          'Độ trễ quan sát ở phía gọi có thể bao gồm thời gian chờ ngoài dịch vụ nhận. Đồ án chọn độ trễ phía cung cấp để gắn kết quả với dịch vụ chịu tải và phân biệt nó với thời gian đáp ứng đầu cuối.')
    heading('3.2. Data Lakehouse, Parquet ZSTD, Apache Iceberg và MinIO')
    prose('Lakehouse [5] cho phép tổ chức dữ liệu dùng chung cho truy vấn phân tích và học máy. Trong thiết kế này, MinIO lưu đối tượng, Parquet tổ chức dữ liệu theo cột và ZSTD nén phần dữ liệu vật lý. Truy vấn chỉ cần tên dịch vụ và tốc độ gọi có thể bỏ qua các cột tài nguyên.',
          'Iceberg quản lý lược đồ và tập tệp của từng phiên bản bảng. Catalog giúp các thành phần đọc cùng trạng thái đã công bố. Với Parquet đọc trực tiếp, quy trình tạo dữ liệu phải xác định chính xác tập tệp và cửa sổ thời gian.')
    heading('3.3. NetworKit và phân phối Burr Type XII rời rạc')
    prose('NetworKit [6] tính các độ đo trên cùng tập đỉnh. Bậc vào đếm số nguồn gọi. PageRank phân bổ trọng số từ mỗi nguồn theo tỷ lệ gọi đến từng đích và phân phối lại xác suất ở đỉnh không có cạnh ra.',
          'Độ trung gian đo phần đường đi ngắn nhất qua một đỉnh. Xấp xỉ bằng các nguồn mẫu giảm chi phí duyệt nhưng làm thứ hạng phụ thuộc vào mẫu. Chỉ số lõi lại dựa vào việc loại dần các đỉnh không đủ bậc trong phần đồ thị còn lại.',
          'Họ Burr XII [7] cho phép điều chỉnh hình dạng phần thân và đuôi thông qua các tham số c, k và tỷ lệ λ. Với biến đếm, xác suất tại một giá trị nguyên được lấy bằng chênh lệch hàm phân phối tích lũy ở hai biên ô. Tổng khối lượng các ô được giữ lại là mẫu số chuẩn hóa khi loại đuôi.',
          'AIC cân bằng độ phù hợp của hợp lý cực đại với số tham số. Khoảng cách Kolmogorov–Smirnov (KS) rời rạc xét chênh lệch tuyệt đối lớn nhất giữa hai hàm tích lũy trên lưới. Mô hình có AIC nhỏ nhất vẫn có thể sai lệch cục bộ.')
    heading('3.4. Dự báo theo thời gian và suy luận thống kê')
    prose('Tính nhân quả theo thời gian quy định thông tin được phép dùng khi phát dự báo. Giá trị dự báo của một biến chưa xác định được tác động của việc can thiệp vào biến đó.',
          'LightGBM [8] cộng dần các cây để hiệu chỉnh sai số dự báo. Việc dùng chung mô hình cho nhiều dịch vụ cho phép học quan hệ phi tuyến giữa độ trễ gần nhất và lịch sử trượt. Ridge [9] phạt độ lớn hệ số tuyến tính nhằm ổn định ước lượng khi các cửa sổ lịch sử chồng lấn.')
    heading('3.4.1. Hàm mất mát và đơn vị kiểm định')
    prose('Biến đổi log1p nén các giá trị lớn. Với mất mát tuyệt đối, trung vị có điều kiện được bảo toàn qua phép biến đổi đơn điệu. Với bình phương sai số, lấy hàm mũ của trung bình trên thang log thường khác trung bình trên thang gốc. Khi Ridge ngoại suy xa vùng huấn luyện, phép đổi ngược có thể khuếch đại sai lệch.',
          'MAE cân mỗi đơn vị sai lệch tuyệt đối như nhau. RMSE tăng mạnh khi có một số ít dự báo sai xa. Chỉ số sMAPE chuẩn hóa theo độ lớn của cả dự báo lẫn quan sát nên cần thận trọng khi cả hai gần mức không. Cách gộp cũng thay đổi câu hỏi. Pooled ưu tiên dịch vụ có nhiều phút hợp lệ, còn Macro cho mỗi dịch vụ đủ mẫu cùng trọng số.',
          'Kiểm định hạng có dấu Wilcoxon ghép chênh lệch MAE theo dịch vụ. Thủ tục Holm [10] xét các giá trị p theo thứ tự tăng dần để kiểm soát sai lầm trên họ so sánh. Với sai số gộp, Moving-Block Bootstrap [11] lấy lại mẫu theo các đoạn phút liên tiếp, giữ các dịch vụ cùng phút đi chung để bảo toàn biến động chung trong khối.')
    heading('3.5. Apache Spark, DuckDB và Pandas')
    prose('Spark [12] chia công việc thành các tác vụ trên phân vùng. Tổng hợp theo khóa có thể cần phân phối lại dữ liệu. Trên máy đơn, chi phí khởi động JVM, lập lịch và lưu trung gian vẫn hiện diện. Tăng số tác vụ đồng thời cũng làm giảm bộ nhớ khả dụng cho từng tác vụ nếu ngân sách chung giữ nguyên.',
          'DuckDB [13] thực thi truy vấn trong tiến trình và có thể đưa trạng thái trung gian ra đĩa. Phép ghép tài nguyên giữ nhiều khóa container theo thời gian, còn tổng hợp cạnh có thể thu gọn sự kiện sớm theo cặp dịch vụ.',
          'Pandas thao tác trên DataFrame trong bộ nhớ. Các cột sau giải nén, chỉ mục và kết quả trung gian có thể cùng tồn tại nên cần đo RSS trong suốt tiến trình.')
    heading('CHƯƠNG 4. ĐỀ XUẤT PHƯƠNG PHÁP VÀ THIẾT KẾ HỆ THỐNG')
    heading('4.1. Quy trình Hybrid Data Lakehouse trên một nút')
    picture('pipeline','Luồng dữ liệu và phạm vi xử lý trên máy đơn',16)
    prose(177,178,179)
    heading('4.2. Dữ liệu Alibaba cluster-trace-microservices-v2021')
    hours,minutes=tex_numbers(648)[:2]
    seconds=vn(int(tex_numbers(241)[4].replace('.',''))//1000)
    files,size=telemetry()
    sample,total,seed=tex_numbers(169)[-3:]
    prose(f'Cửa sổ {hours} giờ bao phủ {seconds} giây. Nhóm thu nhận {files} tệp telemetry OSS ({size} GiB nén, {minutes} mốc phút) và chọn ngẫu nhiên {sample} trong {total} phân vùng CASPER với seed = {seed} [1], [2]. Băm theo trace giữ các sự kiện cùng mã trong một phân vùng.',
          'Lược đồ dưới đây ghi kiểu đích. Chỉ mục OSS dùng để truy nguyên bản ghi. CASPER bắt đầu bằng traceid.')
    dictionary=(DOC/'data_dictionary.md').read_text('utf8')
    fields={'':'string|–|Chỉ mục cục bộ của OSS','timestamp':'int64|ms|Thời điểm tương đối',
            'msname':'string|–|Mã dịch vụ','msinstanceid':'string|–|Mã container','nodeid':'string|–|Mã máy chủ',
            'node_cpu_usage':'float64|Tỷ lệ|CPU của máy chủ','node_memory_usage':'float64|Tỷ lệ|Bộ nhớ máy chủ',
            'instance_cpu_usage':'float64|Tỷ lệ|CPU theo hạn ngạch container','instance_memory_usage':'float64|Tỷ lệ|Bộ nhớ của container',
            'metric':'enum|–|Loại chỉ số và phía quan sát','value':'float64|lời gọi/s, ms|Tốc độ MCR hoặc độ trễ RT',
            'traceid':'string|–|Mã dấu vết phân tán','rpcid':'string|–|Mã phân cấp, có thể lặp',
            'um':'string|–|Dịch vụ gọi, có thể khuyết','dm':'string|–|Dịch vụ nhận, có thể khuyết',
            'rpctype':'enum|–|Loại giao tiếp','interface':'string|–|Giao diện đích nếu có','rt':'Số có dấu|ms|Thời lượng theo phía quan sát'}
    for name in ['Node','MSResource','MSRTQps','MSCallGraph']:
        line=next(x for x in dictionary.splitlines() if x.startswith('| '+chr(96)+name+chr(96)) and 'timestamp' in x and ',' in x.split('|')[2] and (name!='MSCallGraph' or 'CASPER Shuffled' in x))
        cols=line.split('|')[2].strip().strip(chr(96)).split(',')
        table('Lược đồ '+name+(' từ CASPER' if name=='MSCallGraph' else ' từ OSS'),'Cột|Kiểu|Đơn vị|Diễn giải',[[k or '(không tên)',*fields[k].split('|')] for k in cols],[5,2,2.5,6.5],False,3)
        if name=='MSResource':
            prose('Khóa ứng viên của Node là máy chủ và thời điểm. Với MSResource, nhóm kiểm tra mã dịch vụ, container và thời điểm trước khi xác định máy chủ. Ghép theo máy chủ đơn thuần sẽ nhân bản mọi container đang cùng chạy tại đó.')
        if name=='MSRTQps':
            prose(f'MSRTQps chứa {tex_numbers(168)[-1]} dòng. Khóa cần thêm metric vì mỗi container có nhiều chỉ số trong cùng phút. Các khối chỉ số được lưu liên tiếp nên lấy phần đầu tệp có thể bỏ sót toàn bộ một loại phép đo.')
    prose('Cặp traceid và rpcid xác định nhóm ứng viên. Giữ dòng đầu theo khóa sẽ làm mất căn cứ phân biệt quan sát hai phía với xung đột giao diện.')
    heading('4.2.1. Dị thường và quy trình chuẩn hóa')
    prose(152,153,154,155,
          'Sau khi bỏ bản sao trùng toàn bộ, nhóm kiểm tra bội số, giao thức, giao diện và tính tương thích giữa hai đầu mút. Chỉ khôi phục đầu mút khi có một cách suy ra từ phía đối ứng. Nhóm còn xung đột được cách ly để kiểm toán. Bản ghi chính tắc vẫn mang cờ sentinel, tự gọi và thời lượng không hợp lệ để từng phép phân tích chọn đúng điều kiện lọc.')
    heading('4.3. Phương pháp phân tích cấu trúc và đối chiếu telemetry')
    prose('Nhóm đo số lời gọi, số dịch vụ phân biệt, độ sâu cực đại và tỷ trọng giao thức theo tầng. Để đối chiếu với Luo [1], nhóm khớp số dịch vụ phân biệt trên lưới nguyên cắt ở phân vị 99%.',
          'Với ô đầu tiên, biên dưới bằng 0. Các ô tiếp theo có biên dưới và trên cách tâm 0,5. Nhóm chia khối lượng mỗi ô cho tổng khối lượng trên miền đã chọn rồi tối đa hóa tổng log xác suất theo tần số quan sát. Burr XII, LogNormal, Exponential và luật lũy thừa rời rạc cùng được đánh giá trên miền này.',260)
    heading('4.4. Thiết kế dự báo phút kế tiếp và Common Cohort')
    prose(f'Với mỗi dịch vụ tại phút mục tiêu u = t + 1, nhóm nhân providerRPC_RT của từng container hợp lệ với providerRPC_MCR tương ứng, cộng các tích rồi chia cho tổng tốc độ gọi. Cách tính này cho container nhận nhiều yêu cầu trọng số lớn hơn. Điều kiện chấp nhận là tổng lưu lượng dương và độ phủ container hợp lệ ít nhất {tex_numbers(268)[1]}%.',
          clean(T[268])[clean(T[268]).index('Hệ thống'):],272,273,274)
    heading('4.4.1. Tín hiệu động, kiểm soát rò rỉ và mở rộng P95')
    mean_min,coverage,train_min,q,eval_min,alert=tex_numbers(286)[2:]
    prose(275,276,
          'Common Cohort giữ các khóa dịch vụ–phút đủ lịch sử và có nhãn sau khởi động. Persistence giữ độ trễ gần nhất, MovingAverage dùng trung bình quá khứ. Mọi mô hình phải trả đúng tập khóa chung để việc thêm biến không loại mẫu khó. Tuyên bố nhân quả theo thời gian gắn với giả định biết trước biên cửa sổ 12 giờ cho biến tiến độ và sử dụng thống kê tiên nghiệm toàn tập train (không rò rỉ nhãn tập kiểm thử, song khác với cập nhật trực tuyến từng phút ngay trong tập train).',
          f'Ngưỡng đột biến được xác định trên tập validation. Nhóm lấy mẫu lại theo khối {tex_numbers(473)[-1]} phút và tính MAE gốc trừ MAE mở rộng trên cùng tập khóa.',
          f'Sau khởi động, nhóm chọn super-services có trung bình ít nhất {mean_min} lời gọi/phút và ít nhất {coverage}% số phút train đạt {train_min} lời gọi. Mỗi phút đánh giá P{q} cũng phải có ít nhất {eval_min} lời gọi RPC phía nhận. Nhóm lấy phân vị trực tiếp từ thời lượng từng lời gọi. Ngưỡng cảnh báo là phân vị {alert}% trên tập train của từng dịch vụ.')
    heading('4.5. Kiểm chuẩn cô lập tiến trình và đối soát tương đương')
    prose(289,291,clean(T[292]).replace(r'\widetildet_exec','T'),295,
          'Quy trình chạy xong phiên mở rộng theo quy mô (10%–100%), tiếp đến chạy 12 phép đối soát tương đương (3 tác vụ × 4 mức) về số dòng và tổng kiểm, rồi mới chạy phiên quét số lõi (1–8 lõi). Thời gian đo gồm bước tổng hợp tài nguyên từ nhịp gốc; tổng kiểm có thể bỏ sót sai khác bù trừ và lượt hết bộ nhớ bị loại khỏi xếp hạng thời gian.')


def graphs():
    heading('CHƯƠNG 5. TRIỂN KHAI CÔNG NGHỆ VÀ KẾT QUẢ THỰC NGHIỆM')
    heading('5.1. Môi trường triển khai')
    prose(642,'Docker Compose tổ chức các dịch vụ MinIO và Iceberg REST cùng môi trường xử lý. Trong các bảng kết quả, dấu chấm thập phân được giữ theo tệp xuất để thuận tiện đối soát. Phần diễn giải sử dụng quy ước số tiếng Việt.')
    heading('5.2. Kiểm toán chất lượng dữ liệu 12 giờ')
    a,b=tex_numbers(241),tex_numbers(243)
    table('Dòng dữ liệu từ nguồn đến lời gọi chính tắc','Đại lượng|Số lượng|Đơn vị và phạm vi',[
        ['Dữ liệu CASPER',a[1],f'Dòng nguồn trên {a[2]} phân vùng'],
        ['Trùng toàn bộ',a[5],'Bản sao được loại'],
        ['Ứng viên',a[6],'Nhóm theo traceid và rpcid'],
        ['Chính tắc',a[7],f'Lời gọi, phủ {a[8]}% nhóm'],
        ['Ghép thành công',a[9],'Lời gọi có cặp hai phía'],
        ['Khôi phục đầu mút',a[10],'Lời gọi có đối ứng rõ ràng'],
        ['Mơ hồ',a[12],f'Nhóm, gồm {a[11]} dòng'],
        ['Sentinel',a[19],f'Lời gọi, {a[18]}%'],
        ['Tự gọi',a[21],f'Lời gọi, {a[20]}%'],
        ['Thời lượng lỗi',a[23],f'Lời gọi, {a[22]}%'],
        ['Liên thông từ gốc',b[2],f'Trace, {b[3]}%'],
        ['Chưa hoàn chỉnh',b[4],f'Trace, {b[5]}%'],
        ['Không còn lời gọi',b[10],'Trace bị loại khỏi Gold'],
        ['Còn lời gọi',b[11],'Trace được mô tả tại Gold']],[5,3,8],pad=3)
    prose('Các hàng phản ánh nhiều đơn vị khác nhau. Một nhóm hợp lệ có thể vừa được ghép hai phía vừa được khôi phục đầu mút. Cộng các hàng này sẽ đếm lặp. Tương tự, điều kiện hợp lệ về thời lượng được đánh giá riêng với điều kiện có thể xác định hướng cạnh.')
    heading('5.2.1. Cấu trúc trace và độ phủ giữa các nguồn',True)
    prose(clean(T[241]).split('Tập bản ghi')[0].split(' Sau khi')[0],
          f'Trong các nhóm mơ hồ, xung đột tên giao diện chiếm {a[14]} nhóm, bội số vượt hai phía xuất hiện ở {a[15]} nhóm, {a[16]} nhóm lặp không tạo thành cặp và {a[17]} nhóm có xung đột giao thức. Loại tất cả các dòng lặp theo mã sẽ che khuất chính những trường hợp này.',243)
    heading('5.3. RQ1 – Cấu trúc phụ thuộc và dịch vụ trọng yếu')
    table('Số bản ghi nguồn trên mỗi trace','Phân vùng|Dòng|Có mã trace|Trace|Liên vùng|P50|P95|P99|Tối đa',[rows('rq1_bronze_trace_profile')[0]],[2,2.3,2.3,2,2,1.2,1.2,1.2,1.8])
    prose(clean(T[302]).split('Ở tầng')[0].split(' (Bảng')[0]+', trung vị thấp hơn nhiều so với các phân vị đuôi. Đây là số bản ghi nguồn, gồm cả quan sát hai phía. Do đó không thể dùng nó làm kích thước tính theo dịch vụ phân biệt.')
    heading('5.3.1. Phân phối kích thước trên lưới nguyên',True)
    prose(clean(T[317]).split(' Bảng')[0].replace('K_0.99 = ',''))
    table('Ước lượng hợp lý cực đại sau khi cắt đuôi','Họ|Số biến|Log hợp lý|AIC|KS|Tham số',
          [[name,*r[1:5],r[6]] for name,r in zip(['Burr XII','LogNormal','Mũ','Lũy thừa'],rows('rq1_size_distribution_fit'))],[2.2,1.3,3.2,3.2,2,4.1])
    picture('luo_fig3a','Kích thước theo dịch vụ phân biệt và đường khớp Burr XII',13)
    prose('Đường bậc thang biểu diễn tỷ lệ trace có kích thước không vượt hoành độ. Đường đứt nét của Burr bám sát vùng tăng nhanh hơn đường chấm LogNormal. Cả AIC và KS đều nhỏ nhất với Burr XII. Kết luận này chỉ áp dụng cho miền đã chuẩn hóa. Các trace vượt ngưỡng cắt vẫn có thể chi phối chi phí xử lý khi sắp xếp theo mã.')
    heading('5.3.2. Độ sâu và cơ cấu giao tiếp theo tầng',True)
    picture('luo_fig3b','Tỷ trọng từng tầng và tỷ lệ tích lũy theo độ sâu',12)
    picture('luo_fig8b','Phân rã giao thức theo độ sâu của lời gọi',14)
    protocol=next(r[1] for r in rows('luo_2021_comparison') if r[0].startswith('Communication'))
    shares=re.findall(r'\d+,\d+%',protocol.replace('.',','))
    prose(f'Cột biểu diễn tỷ trọng riêng, còn đường nối điểm cộng dồn các tầng. Ở độ sâu 1, HTTP chiếm {shares[0]}. Từ tầng 2 trở đi, cơ cấu gồm IP(S2M) {shares[3]}, RPC {shares[5]}, HTTP {shares[2]}, IP(S2D) {shares[1]}, MQ {shares[4]} và IP(S²) {shares[6]}. Tỷ trọng lời gọi không cho biết tỷ trọng thời gian chờ.')
    heading('5.3.3. Bậc và độ nhạy với phạm vi quan sát',True)
    picture('luo_fig4','Bậc vào và bậc ra trên đồ thị gộp và từng trace',12)
    prose('Ở tầng'+clean(T[302]).split('Ở tầng')[1],
          'Hai đường đứt dài biểu thị bậc ra và vào sau khi gộp, đường chấm và đường liền biểu thị bậc ra và vào trong trace. Một đích hiếm có thể không xuất hiện trong hầu hết trace nhưng vẫn làm tăng bậc gộp.')
    sens=rows('rq1_sensitivity')
    table('Độ nhạy với nút lưu trữ và tính hoàn chỉnh','Đồ thị|Đỉnh|Cạnh|Bậc TB|Cực đại|Gini|Top 5%',
          [[name,*r[2:6],*re.findall(r'0\.\d+',r[6])] for name,r in zip(['Toàn phần','Bỏ db/mc'],sens)],[3.2,2,2,2,2,2.4,2.4])
    table('Kích thước và độ sâu theo chất lượng trace','Tập trace|Số trace|Cỡ TB|P95|Sâu TB|Độ lệch chuẩn',
          [[name,r[2],r[4],r[5].split('=')[1],*re.findall(r'\d+\.\d+',r[6])] for name,r in zip(['Còn lời gọi','Hoàn chỉnh','Sạch'],sens[2:])],[3.5,2.5,2.5,2,2.5,3],True)
    prose('Tập sạch rỗng nên các số 0 ở hàng cuối là giá trị quy ước của bảng xuất. Chúng không mô tả độ sâu thực tế. Việc chỉ giữ trace hoàn chỉnh đồng thời hạ cả trung bình và độ phân tán của độ sâu.')
    table('Hội tụ theo số phân vùng CASPER','Phân vùng|Số trace|Kích thước TB|Độ sâu TB',[[r[3],r[2],r[4],r[5].split('=')[1]] for r in sens[5:]])
    picture('rq1_pareto','Mức tập trung tải và hội tụ theo phân vùng',16)
    prose(clean(T[371]).split(' Như trình')[0],
          'Gini vẫn cao khi loại db/mc. Mức ổn định của các trung bình theo số phân vùng cho thấy tăng mẫu trong cùng cửa sổ ít làm thay đổi phần thân phân bố. Kết quả này chưa xác nhận thứ hạng từng dịch vụ hiếm ổn định theo thời gian.')
    heading('5.3.4. Đối chiếu trung tâm mạng với telemetry',True)
    table('Thống kê dịch vụ theo tầng PageRank','Tầng|Số DV|PR giữa|MCR TB|MCR giữa|RT TB|RT giữa|CPU|RAM',
          [[name,*r[1:-1]] for name,r in zip(['Đầu','Giữa','Cuối'],rows('rq1_centrality_tier_telemetry'))],[1.2,1.1,1.9,2.25,2.25,2,1.9,1.7,1.7])
    matched=data('rq1_centrality_telemetry')['matched_service_count']
    prose(f'Các cột ghi “giữa” chỉ trung vị. MCR đo bằng lời gọi mỗi giây, RT tính bằng ms. Trên {vn(matched)} dịch vụ giao cắt sau lọc, tầng đầu có lưu lượng trung vị cao hơn tầng cuối nhưng độ trễ trung vị lại thấp hơn. Từng chỉ số có thể khuyết nên cỡ mẫu của từng cặp tương quan khác nhau.')
    picture('rq1_centrality','Đối chiếu vị trí mạng với tải và độ trễ',16)
    prose('PageRank có tương quan hạng dương với lưu lượng và tương quan âm yếu với độ trễ trung bình. Một dịch vụ xử lý nhiều yêu cầu ngắn có thể đồng thời đứng cao về tải và thấp về thời lượng. Cũng có thể dịch vụ quan trọng được cấp tài nguyên ưu tiên. Dữ liệu quan sát chưa tách được các cơ chế này.',
          'Trong vận hành, danh sách ưu tiên theo cấu trúc có thể dùng để chọn nơi theo dõi phụ thuộc. Để đặt ngưỡng cảnh báo, cần thêm lịch sử độ trễ riêng của từng dịch vụ. RQ2 kiểm tra trực tiếp phần thông tin tăng thêm khi lịch sử này đã có trong mô hình.')
    table('Tương quan Spearman và hiệu chỉnh Holm','Trung tâm|Telemetry|Số DV|ρ|p|p Holm',
          [[{'approx_betweenness':'Trung gian','in_degree':'Bậc vào','out_degree':'Bậc ra','kcore':'K-core','pagerank':'PageRank'}[r[0]],
            {'mean_mcr':'MCR','mean_rt_ms':'RT','p95_minute_rt_ms':'P95 RT phút','mean_cpu':'CPU','mean_mem':'RAM','mean_host_cpu':'CPU máy'}[r[1]],*r[2:6]] for r in rows('rq1_centrality_telemetry_correlation')],[2.8,3,1.5,2.3,3.2,3.2],True,3)
    prose('P95 RT phút là phân vị trên chuỗi trung bình phút. Đại lượng này khác phân vị của các thời lượng RPC cá thể. Giá trị p nhỏ sau hiệu chỉnh cần được đọc cùng độ lớn của hệ số hạng và phạm vi giao cắt.')


def prediction():
    heading('5.4. RQ2 – Dự báo độ trễ RPC và phân tích đặc trưng',True)
    c=data('cohort_loss')
    table('Phễu Common Cohort theo dòng và dịch vụ','Điều kiện|Dòng còn|Dòng loại|Dịch vụ còn|Dịch vụ loại',
          [[name,c[k],c.get('dropped_'+loss,'–'),c[svc+'_service_count'],c.get('dropped_'+loss+'_services','–')]
           for name,k,loss,svc in [('Ban đầu','total_rows','','total'),('Nhãn hợp lệ','after_valid_target','invalid_target','after_valid_target'),
           ('Sau khởi động','after_exclude_warmup','warmup','after_exclude_warmup'),('Lịch sử A','after_feature_set_A','missing_A','after_feature_set_A'),
           ('Đồ thị B','after_feature_set_B','missing_B','after_feature_set_B'),('Đồng trú C','after_feature_set_C_common_cohort','missing_C','common_cohort')]])
    prose(432)
    metrics=rows('rq2_metrics_summary')
    def model(r):
        return {'lightgbm':'LGB','ridge':'Ridge'}.get(r[0],r[0].replace('moving_average_','MA '))+' '+r[1].replace('baseline','').replace('B_dynamic','Bđ')
    table(f'Sai số gộp của {len(metrics)} cấu hình trên tập kiểm thử','Mô hình|MAE (ms)|RMSE (ms)|sMAPE (%)',
          [[model(r),*r[4:7]] for r in metrics],pad=1)
    prose('LGB chỉ Global LightGBM, MA là trung bình trượt, Bđ là B_dynamic. LightGBM A có MAE gộp nhỏ nhất. Nếu ưu tiên RMSE, trung bình trượt 15 phút đạt giá trị thấp hơn các cấu hình cây.')
    table('Sai số Macro và các phút tăng đột biến, đơn vị ms','Mô hình|Macro MAE|Macro RMSE|MAE đột biến|RMSE đột biến',
          [[model(r),*r[7:9],*r[10:12]] for r in metrics],[3,3,3.3,3.3,3.4],True)
    picture('rq2_ablation_mae','MAE theo bậc đặc trưng và đường cơ sở',16)
    prose(f'Thứ hạng theo MAE Macro tiếp tục ưu tiên LightGBM A. Như vậy kết quả gộp khó giải thích chỉ bằng lợi thế trên các dịch vụ có nhiều mẫu. Ngược lại, Persistence có MAE thấp nhất trên {vn(int(metrics[0][9]))} dòng tăng đột biến. Khi độ trễ cao kéo dài qua các phút kề nhau, sao chép giá trị gần nhất có thể theo sát vùng này hơn dự báo hướng về trung vị.',
          clean(T[438]).replace(r'\hatz','ẑ'))
    heading('5.4.1. Sai số khi độ trễ tăng và kiểm định cặp',True)
    picture('rq2_spike','Sai số trên các phút có độ trễ tăng đột biến',13)
    tests=rows('rq2_ablation_tests')
    for idx,name in enumerate(['LightGBM','Ridge']):
        table('Kiểm định Wilcoxon–Holm và bootstrap cho '+name,'Cặp|ΔMAE|Cận dưới|Cận trên|p gốc|p Holm|r',
              [[(r[1]+'→'+r[2]).replace('B_dynamic','Bđ'),*r[4:10]] for r in tests[idx*6:idx*6+6]],[2.1,2.55,2.55,2.55,2.25,2.25,1.75],pad=1)
    prose(f'Mỗi cặp gồm {vn(int(tests[0][3]))} dịch vụ. ΔMAE dương biểu thị cải thiện của bậc sau. Hai cận biểu diễn khoảng tin cậy {tex_numbers(508)[0]}% theo khối thời gian, r là tương quan hạng song phân. Riêng với Ridge, một số sai lệch rất lớn có thể chi phối trung bình gộp dù phần lớn dịch vụ chỉ thay đổi ít.')
    heading('5.4.2. Diễn giải sự khác biệt giữa các đơn vị suy luận',True)
    picture('rq2_ablation_ci','Khoảng tin cậy và quỹ đạo độ trễ thực tế và dự báo',16)
    pairs={tuple(r[:3]):r for r in tests}
    light=pairs['lightgbm','B_dynamic','C']
    ridge=pairs['ridge','A_id','B']
    prose('Với LightGBM, khi đi từ A sang A_id, cả khoảng tin cậy của chênh lệch gộp lẫn kiểm định theo dịch vụ đều cho thấy cấu hình đã tinh chỉnh siêu tham số ở bậc A_id đạt MAE kém hơn bậc A. Vì mỗi bậc đặc trưng được tinh chỉnh độc lập (khác nhau về độ sâu lá, tốc độ học, kích thước nút tối thiểu và tỷ lệ lấy mẫu con), Common Cohort kiểm soát chặt tập mẫu nhưng chưa cô lập hoàn toàn tác động riêng của biến định danh khỏi lựa chọn siêu tham số; do đó so sánh trực tiếp A với B sẽ gộp cả phần thay đổi này vào tác dụng của vị trí mạng, còn bậc A_id đóng vai trò mốc đối chiếu khi mô hình đã biết danh tính dịch vụ.',
          f'Với LightGBM, ở các bước A_id sang B và B sang B_dynamic, khoảng tin cậy gộp chứa 0 dù p Holm nhỏ hơn {tex_numbers(478)[-1]}. Kiểm định hạng quan tâm đến phân bố thay đổi giữa các dịch vụ. Bootstrap theo phút cho phép những đoạn có nhiều sai số lớn cùng xuất hiện hoặc cùng vắng mặt trong mẫu mới. Hai thủ tục vì thế trả lời những câu hỏi khác nhau.',
          f'Khi LightGBM chuyển từ B_dynamic sang C, khoảng gộp nằm phía dương nhưng p Holm bằng {light[8].replace(".",",")}. Có bằng chứng về mức giảm MAE gộp so với bậc liền trước, song chưa đủ căn cứ kết luận mức giảm phổ biến theo dịch vụ. So với A, bậc C vẫn có MAE lớn hơn. Nếu chọn C vì RMSE, đối chứng cần xét thêm các trung bình trượt.',
          f'Với Ridge, bước A_id sang B có khoảng tin cậy [{ridge[5]}, {ridge[6]}] ms và p Holm bằng {ridge[8].replace(".",",")}. Mức giảm sai số gộp có thể tập trung ở vài dịch vụ có sai số lớn. Kiểm định hạng chưa cho thấy cải thiện nhất quán giữa các dịch vụ.')
    heading('5.4.3. Tầm quan trọng đặc trưng và dự báo P95',True)
    picture('rq2_feature','Đặc trưng có tổng độ lợi phân tách cao nhất',13)
    prose('Độ trễ hiện tại và trung bình trượt 5 phút đứng đầu. Không có biến đồng trú trong 15 vị trí đầu. Các biến lịch sử có thể chia sẻ thông tin nên cần đọc thứ hạng cùng kiểm định cặp.',514)


def benchmarks():
    heading('5.5. RQ3 – Hiệu năng theo quy mô và số lõi',True)
    prose(clean(T[527]).split(' Kết quả chi tiết')[0])
    bench=rows('rq3_benchmark_summary')
    for core in [False,True]:
        if core:
            heading('5.5.2. Mở rộng theo số lõi xử lý',True)
        table('Hiệu năng theo '+('số lõi trên toàn bộ dữ liệu' if core else 'tỷ lệ dữ liệu đầu vào'),
              'Việc|Hệ|'+('Lõi' if core else 'Tỷ lệ')+'|Init|Trung vị|IQR|RSS|Đĩa|Dòng'+('|S' if core else ''),
              [[{'aggregate_edges':'Cạnh','aggregate_metrics':'Chỉ số','join_metrics_resources_host':'Ghép'}[r[2]],
                {'spark':'Spark','duckdb':'Duck','pandas':'PD'}[r[1]],r[4 if core else 3],r[6],r[7] or 'OOM',*r[8:12],*([r[12]] if core else [])]
               for r in bench if (r[0]=='core_scaling')==core],
              [1.2,1.2,1,1.55,1.95,1.7,1.6,1.8,1.6,1.4] if core else [1.35,1.4,1.25,1.7,2.1,1.9,1.95,2,1.95],pad=0.25)
        if not core:
            prose('Spark, Duck và PD lần lượt chỉ PySpark, DuckDB và Pandas. Init, trung vị thực thi và IQR tính bằng giây. RSS đỉnh và đĩa tạm tính bằng MiB. OOM chỉ lượt hết bộ nhớ, NA và gạch ngang chỉ số đo không có.')
            heading('5.5.1. Thời gian thực thi và bộ nhớ thường trú',True)
            picture('rq3_latency','Thời gian thực thi theo tỷ lệ đầu vào',16)
            prose('Ở toàn bộ dữ liệu, thời gian tổng hợp chỉ số của PySpark và DuckDB gần nhau, nhưng IQR của PySpark lớn hơn. Trong phép ghép, DuckDB có trung vị thấp hơn với chi phí đĩa tạm cao hơn. Đỉnh RSS toàn tiến trình có thể vượt ngân sách cấu hình dành cho xử lý truy vấn.')
            picture('rq3_peak','Đỉnh RSS của cây tiến trình theo tỷ lệ đầu vào',16)
            prose(529,'Ở toàn bộ dữ liệu, DuckDB tổng hợp cạnh nhanh hơn PySpark và sử dụng ít bộ nhớ hơn. Chi phí đĩa tạm thấp của tác vụ này khác rõ rệt với phép ghép.')
        else:
            picture('rq3_core','Tăng tốc so với một lõi cùng công cụ và tác vụ',16)
            joins=[r for r in bench if r[1:4]==['spark','join_metrics_resources_host','1.0']]
            cores=[r for r in joins if r[0]=='core_scaling']
            best=min(cores,key=lambda r:float(r[7]))[4]
            maximum=max(int(r[4]) for r in cores)
            size_run,core_run=[r for r in joins if r[4]==best]
            prose(f'S là hệ số tăng tốc trong phiên quét lõi. Tổng hợp cạnh tiếp tục tăng tốc đến {maximum} lõi ở cả hai công cụ. Với phép ghép, PySpark đạt trung vị thấp nhất tại {best} lõi. Khi tăng lên {maximum} lõi, RSS và đĩa tạm cùng tăng. Đây là dấu hiệu phù hợp với áp lực bộ nhớ nhưng chưa cô lập được nguyên nhân.')
    heading('5.6. Giao diện trực quan hóa ngoại tuyến Streamlit',True)
    picture('streamlit','Giao diện trình diễn kết quả từ dữ liệu đã tính',11)
    prose('Dashboard tổ chức kết quả thành 4 tab để người xem đi từ tổng quan đến các phân tích RQ1, RQ2 và RQ3. Chế độ ngoại tuyến sử dụng kết quả đã tổng hợp. Khi chuyển tab, thời gian hiển thị phản ánh thao tác đọc và vẽ lại kết quả, tách biệt với thời gian xử lý dữ liệu đầu vào.',
          'Khi trình diễn RQ1, người xem có thể bắt đầu từ mức tập trung tải rồi so sánh độ trễ giữa các tầng PageRank. Với RQ2, đối chiếu MAE toàn tập và sai số ở các phút tăng đột biến cho thấy vì sao lựa chọn mô hình phụ thuộc vào mục tiêu. Với RQ3, cần xem đồng thời thời gian, RSS và trạng thái hoàn thành để tránh đọc khoảng trống trên biểu đồ như thời gian bằng không.',
          f'Một điểm cần giữ khi giải thích kết quả là phạm vi phiên đo. Phép ghép PySpark tại {best} lõi cho trung vị {vn(float(size_run[7]))} giây trong phiên theo dung lượng và {vn(float(core_run[7]))} giây trong phiên theo lõi. Cả hai trả {vn(int(size_run[11]))} dòng. Dùng chéo hai phiên để tính tăng tốc sẽ đưa biến động môi trường vào ước lượng hiệu quả song song.')


def conclusion():
    heading('CHƯƠNG 6. SO SÁNH VÀ ĐÁNH GIÁ VỚI BÀI BÁO GỐC VÀ CÁC CÔNG TRÌNH LIÊN QUAN')
    heading('6.1. Mục tiêu và phạm vi')
    prose('Mục tiêu tái hiện là xác định các đặc trưng còn quan sát được khi chuyển từ phân tích của Luo và cộng sự [1] sang lát dữ liệu công khai. Kết quả về hình dạng phân phối, mức tập trung và cơ cấu giao tiếp có thể đối chiếu theo xu hướng. Ước lượng tham số cần được đặt cạnh miền khớp và tiêu chí giữ trace.',
          'Với Huye và cộng sự [2], bằng chứng liên quan trực tiếp là tỷ lệ thiếu nút cha và mức dịch chuyển độ sâu sau lọc. Với Winchester và cộng sự [3], vấn đề là khả năng suy rộng đồ thị gộp sang các giai đoạn khác. Với Bakhtin và cộng sự [4], điểm chung là cách xác định vai trò của đỉnh dù nguồn tạo cạnh khác nhau.')
    heading('6.2. Phương pháp và công nghệ')
    prose('Qua phân vùng CASPER, nhóm có thể giữ các quan sát cùng trace khi sắp xếp ngoài bộ nhớ. Điều này giải quyết rủi ro cắt trace do ranh giới tệp. Khi một nút cha vốn vắng trong dữ liệu công khai, bước sắp xếp không thể khôi phục nó. Vì vậy kiểm toán cấu trúc vẫn đi trước bước chiếu cạnh.',
          'Mã nguồn cho thấy những phụ thuộc có thể được thực thi. Dấu vết cho thấy phụ thuộc đã xuất hiện trong cửa sổ lấy mẫu. Cạnh hiếm hoặc thuộc nhánh xử lý lỗi có thể quan trọng trong sơ đồ tĩnh nhưng vắng trong mẫu. Ngược lại, trọng số của cạnh runtime mang thông tin tần suất mà một liên kết trong mã nguồn không trực tiếp cung cấp.',
          'Việc tách mạng mô tả và mạng dùng dự báo cũng thay đổi tiêu chuẩn đánh giá. Một chỉ số xếp hạng đúng những dịch vụ chịu tải lớn có thể ít giúp dự báo thay đổi trong cùng dịch vụ ở phút kế tiếp. Bậc kiểm soát định danh biến sự khác biệt này thành một so sánh thực nghiệm.')
    heading('6.3. Đối chiếu định lượng và định tính',True)
    table('Đối chiếu chỉ số cấu trúc với Luo và cộng sự [1]','Đại lượng|IE212, 12 giờ|Luo, 7 ngày',
          [[label,*r[1:3]] for label,r in zip(['Burr XII, c','Burr XII, λ','Burr XII, k','Độ sâu trung bình','Độ lệch chuẩn độ sâu','Tỷ phần tải của 5% đầu'],rows('luo_2021_comparison'))],[7,4.5,4.5])
    complete=next(r for r in rows('rq1_sensitivity') if r[1]=='structurally_complete')
    depth=complete[6].split(';')[0].split('=')[1].replace('.',',')
    corr=next(r for r in rows('rq1_centrality_telemetry_correlation') if r[:2]==['pagerank','mean_mcr'])
    days,version=tex_numbers(124)[1:3]
    projects=tex_numbers(126)[2]
    table('Đánh giá theo phạm vi bằng chứng','Nguồn|Kết quả đối chiếu|Giới hạn suy rộng',[
        ['Luo [1]',f'Tải tập trung ở nhóm đầu. Độ sâu còn {depth} khi chỉ giữ trace hoàn chỉnh.','Khác miền khớp và thời lượng. Độ sâu gần nhau sau lọc chưa chứng minh mẫu tương đương.'],
        ['Huye [2]',f'{tex_numbers(243)[6]} trace thiếu cha. CASPER giữ trọn nhóm theo mã.','Tính đầy đủ của phân vùng không bảo đảm tính đầy đủ của cây.'],
        ['Winchester [3]',f'Trung bình ổn định qua các tập con của {rows("rq1_bronze_trace_profile")[0][0]} phân vùng.',f'Chưa kiểm tra biến động đa ngày như cửa sổ {days} ngày của v{version}.'],
        ['Bakhtin [4]',f'PageRank và lưu lượng có ρ = {corr[3].replace(".",",")} trên {corr[2]} dịch vụ.',f'Đồ thị động có trọng số khác đồ thị tĩnh của {projects} dự án Java Spring.']],[2.6,6.4,7],pad=4)
    heading('6.4. Ưu điểm và đánh đổi của Lakehouse đơn máy')
    prose('Parquet cho phép các công cụ đọc cùng dữ liệu và tái sử dụng đầu ra chuẩn hóa. Đổi lại, chuyển trạng thái ra đĩa làm thay đổi tài nguyên giới hạn. Với phép ghép, DuckDB nhanh hơn trong phiên theo quy mô nhưng cần nhiều đĩa tạm hơn PySpark. Với tổng hợp cạnh, DuckDB vừa nhanh vừa có RSS thấp. Lựa chọn theo loại truy vấn vì vậy có cơ sở hơn việc chọn một công cụ cho toàn bộ quy trình.')
    heading('CHƯƠNG 7. KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN')
    heading('7.1. Kết quả đạt được theo câu hỏi nghiên cứu')
    prose(657,658,
          'Cần lưu ý rằng các bậc đặc trưng của LightGBM được tinh chỉnh siêu tham số độc lập trên tập validation, nên chênh lệch quan sát giữa A và A_id phản ánh đồng thời việc bổ sung định danh dịch vụ và cấu hình siêu tham số được chọn cho từng bậc trên cùng Common Cohort.',
          659)
    heading('7.2. Hạn chế và đe dọa hiệu lực')
    prose('Phạm vi đo độ trễ giới hạn ở RPC phía cung cấp. Lọc thời lượng âm của hàng đợi và loại các chỉ số HTTP nghi vấn tránh trộn ngữ nghĩa giữa các kênh. Tương quan trung tâm mạng với telemetry vẫn chịu ảnh hưởng của việc chỉ quan sát các dịch vụ có thể ghép nối.',648)
    heading('7.2.1. Hiệu lực nội tại và giới hạn đo lường')
    prose(clean(T[646]).replace(' tại Mục III-C',''),'Biến tiến độ cửa sổ dùng mốc cuối của toàn kỳ quan sát, kể cả phần kiểm thử. Cách chuẩn hóa này giả định biết trước thời lượng. Khi triển khai trực tuyến, cần cố định thời lượng trước khi dự báo hoặc dùng thời gian đã trôi qua và huấn luyện lại. Việc sử dụng mốc cuối chưa chứng minh có rò rỉ nhãn.', 'Kiểm chuẩn đơn máy chưa đánh giá khả năng mở rộng ngang của Spark. Lợi thế hệ thống tệp cục bộ trong các lượt ghép của Spark, mật độ lấy mẫu đĩa khác nhau và trạng thái bộ nhớ đệm giữa các phiên đều có thể ảnh hưởng đến chênh lệch quan sát.')
    heading('7.3. Hướng phát triển tương lai')
    prose(662,'Ưu tiên trước mắt là đánh giá cuốn chiếu theo thời gian. Ở mỗi điểm chia, cần dựng lại từ điển dịch vụ, ngưỡng tăng đột biến và thống kê tiên nghiệm chỉ bằng lịch sử khả dụng. Báo cáo riêng dịch vụ mới sẽ cho biết mức phụ thuộc của mô hình vào danh tính đã gặp.',
          'Kiểm chuẩn tiếp theo cần luân phiên thứ tự công cụ và ghi trạng thái bộ nhớ đệm, lưu lượng đĩa cùng RSS để tách chi phí truy vấn khỏi nhiễu giữa các phiên.')
    heading('TÀI LIỆU THAM KHẢO')
    refs=[clean(T[i]) for i in (667,670,673,676)]+[
        'M. Armbrust, A. Ghodsi, R. Xin, and M. Zaharia, “Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics,” in Proc. Conf. Innovative Data Systems Research (CIDR), 2021.',
        'C. L. Staudt, A. Sazonovs, and H. Meyerhenke, “NetworKit: A tool suite for large-scale complex network analysis,” Network Science, vol. 4, no. 4, pp. 508–530, 2016.',
        'I. W. Burr, “Cumulative Frequency Functions,” The Annals of Mathematical Statistics, vol. 13, no. 2, pp. 215–232, 1942.',
    # Verified pagination for [8], [9], [13] supersedes the supplied ranges.
    # https://dblp.org/rec/conf/nips/KeMFWCMYL17.html
    # https://doi.org/10.1080/00401706.1970.10488634
    # https://dblp.org/db/conf/sigmod/sigmod2019.html
        'G. Ke, Q. Meng, T. Finley, T. Wang, W. Chen, W. Ma, Q. Ye, and T.-Y. Liu, “LightGBM: A Highly Efficient Gradient Boosting Decision Tree,” in Advances in Neural Information Processing Systems (NeurIPS), vol. 30, pp. 3146–3154, 2017.',
        'A. E. Hoerl and R. W. Kennard, “Ridge Regression: Biased Estimation for Nonorthogonal Problems,” Technometrics, vol. 12, no. 1, pp. 55–67, 1970.',
        'S. Holm, “A Simple Sequentially Rejective Multiple Test Procedure,” Scandinavian Journal of Statistics, vol. 6, no. 2, pp. 65–70, 1979.',
        'H. R. Künsch, “The Jackknife and the Bootstrap for General Stationary Observations,” The Annals of Statistics, vol. 17, no. 3, pp. 1217–1241, 1989.',
        'M. Zaharia et al., “Apache Spark: A Unified Engine for Big Data Processing,” Communications of the ACM, vol. 59, no. 11, pp. 56–65, 2016.',
        'M. Raasveldt and H. Mühleisen, “DuckDB: an Embeddable Analytical Database,” in Proc. ACM SIGMOD Int. Conf. Management of Data, pp. 1981–1984, 2019.']
    for j,s in enumerate(refs,1):
        f=para(f'[{j}] {s}',align=0,new=j==7).paragraph_format
        f.keep_together=True
        f.left_indent=Cm(1)
        f.first_line_indent=Cm(-1)


def compose():
    global doc,entries
    doc=Document()
    normal=doc.styles['Normal']
    normal.font.name='Times New Roman'
    normal.font.size=Pt(13)
    for level,pt in enumerate((16,14,13),1):
        h=doc.styles['Heading '+str(level)]
        fonts=h._element.get_or_add_rPr().rFonts
        if fonts is not None:
            fonts.attrib.clear()
        h.font.name='Times New Roman'
        h.font.size=Pt(pt)
        h.font.bold=True
        h.font.italic=level==3
        h.font.color.rgb=RGBColor.from_string(NAVY if level<3 else '000000')
    sec=doc.sections[0]
    sec.page_width,sec.page_height=Cm(21),Cm(29.7)
    sec.left_margin=Cm(3)
    sec.top_margin=sec.right_margin=sec.bottom_margin=Cm(2)
    sec.header_distance=sec.footer_distance=Cm(1)
    sec.different_first_page_header_footer=True
    style(sec.header.paragraphs[0].add_run('IE212 - CÔNG NGHỆ DỮ LIỆU LỚN'),12,True)
    front()
    anchor=doc.add_paragraph()
    anchor.paragraph_format.line_spacing=Pt(1)
    body=doc.add_section()
    body.different_first_page_header_footer=False
    border=node(doc.sections[0]._sectPr,'pgBorders',display='firstPage',offsetFrom='page')
    for side in ['top','left','bottom','right']:
        node(border,side,val='double',color=NAVY,sz=12,space=24)
    node(body._sectPr,'pgNumType',start=1)
    body.footer.is_linked_to_previous=False
    p=body.footer.paragraphs[0]
    p.alignment=2
    node(node(p._p.get_or_add_pPr(),'pBdr'),'top',val='single',color='D9D9D9',sz=6,space=4)
    node(p._p,'fldSimple',instr='PAGE')
    style(p.add_run(' | Page'),12)
    entries={k:[] for k in ['DANH MỤC BẢNG','DANH MỤC HÌNH ẢNH','MỤC LỤC']}
    introduction()
    methods()
    graphs()
    prediction()
    benchmarks()
    conclusion()
    links={}
    for title,items in entries.items():
        anchor._p.addprevious(para(title,16,True,False,1,True,color=NAVY)._p)
        for label in items:
            p=para(label,13,label.startswith(('CHƯƠNG','TÀI LIỆU')),align=0)
            if title=="MỤC LỤC":
                p.paragraph_format.space_after=Pt(3)
            p.paragraph_format.tab_stops.add_tab_stop(Cm(15.95),WD_TAB_ALIGNMENT.RIGHT,WD_TAB_LEADER.DOTS)
            links[label]=style(p.add_run('\t00'))
            anchor._p.addprevious(p._p)
    return links


def pages(path,links):
    with pymupdf.open(path) as pdf:
        result={}
        for page in pdf:
            s=' '.join(page.get_text().split())
            m=re.search(r'(\d+)\s*\|\s*Page',s)
            if m:
                for label in links:
                    if label in s:
                        result.setdefault(label,m[1])
        print(len(pdf),'pages, missing',links.keys()-result.keys(),flush=True)
        return result


def build():
    import win32com.client
    translate()
    links=compose()
    word=win32com.client.DispatchEx('Word.Application')
    try:
        word.Visible=False
        word.DisplayAlerts=0
        with tempfile.TemporaryDirectory() as tmp:
            for path in [Path(tmp)/OUT.name,OUT]:
                doc.save(path)
                pdf=path.with_suffix('.pdf')
                handle=word.Documents.Open(os.path.abspath(path),ReadOnly=True,AddToRecentFiles=False)
                try:
                    handle.ExportAsFixedFormat(os.path.abspath(pdf),17)
                finally:
                    handle.Close(False)
                found=pages(pdf,links)
                if path==OUT:
                    mismatched=[k for k,run in links.items() if run.text!='\t'+found.get(k,'')]
                    if mismatched:
                        raise RuntimeError(f'TOC/LOT/LOF page mismatch on final pass: {mismatched[:5]}')
                else:
                    for k,run in links.items():
                        run.text='\t'+found[k]
    finally:
        word.Quit()
    audit_run=subprocess.run([os.sys.executable,str(ROOT/'scripts/audit_word_report.py'),str(OUT.with_suffix('.pdf'))])
    if audit_run.returncode!=0:
        raise SystemExit(audit_run.returncode)


if __name__=='__main__':
    build()
