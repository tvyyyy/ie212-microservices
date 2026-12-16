"""Rebuild the UIT report with desktop Word."""
import csv, json, os, re, subprocess, tempfile
from pathlib import Path
import pymupdf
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


def numeric(value):
    """Localize CSV values while preserving precision and exponent."""
    def fmt(m):
        whole, dot, frac = m[1].partition('.')
        return vn(int(whole)) + (',' + frac if dot else '') + (m[2] or '')
    return re.sub(r'(?<![\w.,])(\d+(?:\.\d+)?)(e[+-]?\d+)?(?![\w.,])',fmt,str(value))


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


def heading(s):
    level=1 if s.startswith(('CHƯƠNG','TÀI LIỆU','PHỤ LỤC')) else (3 if re.match(r'\d+\.\d+\.\d+',s) else 2)
    if level==1:
        global chapter,counts
        chapter=s.split()[2][0] if s.startswith('PHỤ LỤC') else s[7:8]
        counts={'Bảng':0,'Hình':0}
    entries['MỤC LỤC'].append(s)
    para(s,[0,16,14,13][level],True,level==3,1 if level==1 else 0,level==1,True,NAVY if level<3 else '000000',level)


def caption(kind,title):
    counts[kind]+=1
    s=f'{kind} {chapter}.{counts[kind]}. {title}'
    tab=kind=='Bảng'
    entries['DANH MỤC BẢNG' if tab else 'DANH MỤC HÌNH ẢNH'].append(s)
    f=para(s,12,tab,True,1,False,tab).paragraph_format
    f.keep_together=True
    f.space_before=Pt(9 if tab else 3)
    f.space_after=Pt(5 if tab else 9)


def table(title,headers,body,widths=None,pad=2):
    if title:
        caption('Bảng',title)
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
        if len(line)!=n:
            raise ValueError(line)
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
            f.keep_with_next=head or ((len(grid)<=7 or title.startswith("Tổng hợp các ký hiệu")) and j<len(grid)-1)
            if title and (chapter=='A' or chapter=='5' and counts['Bảng']>1) and j:
                value=numeric(value)
            style(p.add_run(str(value) or '–'),(9 if n>=7 or len(grid)>20 else 10.5) if headers else 13,head or (not headers and k==0),False,'FFFFFF' if head else '000000')


def annotate(p,prefix):
    """Place editable Word labels over the original inline raster, in points."""
    labels={
        'fig4_1':[(16,158,81,6,4.5,'ECFEFF','Nguồn lấy mẫu ≈ 0,5% tải thực'),
                  (362,124,74,7,4.5,'EFFDF4','Không dùng nhãn Test để khớp')],
        'fig4_2':[(25,130,159,11,5,'FEF9C3','3. Sau khởi động có 630.602 dòng (1.213 dịch vụ)'),
                  (19,196,171,7,4.5,'F8FAFC','• Tổng 1.730.764 dự báo · 11.133 dòng dịch vụ–phút đột biến')],
        'luo_fig8b':[(351,239,67,11,6.5,'FFFFFF','(Liên tiến trình)')],
    }
    from docx.oxml import parse_xml
    from docx.oxml.ns import nsdecls
    for j,(x,y,w,h,pt,bg,label) in enumerate(labels.get(prefix,())):
        shape=parse_xml(f'''<w:pict {nsdecls("w")} xmlns:v="urn:schemas-microsoft-com:vml">
          <v:rect id="note_{prefix}_{j}" stroked="f" fillcolor="#{bg}"
            style="position:absolute;margin-left:{x}pt;margin-top:{y}pt;width:{w}pt;height:{h}pt;z-index:10;mso-position-horizontal-relative:text;mso-position-vertical-relative:text">
            <v:textbox inset="0,0,0,0" style="v-text-anchor:middle"><w:txbxContent><w:p>
              <w:pPr><w:spacing w:before="0" w:after="0" w:line="240" w:lineRule="auto"/><w:jc w:val="center"/></w:pPr>
              <w:r><w:rPr><w:rFonts w:ascii="Arial" w:hAnsi="Arial"/><w:b/><w:color w:val="14213A"/><w:sz w:val="{int(pt*2)}"/></w:rPr>
              <w:t>{label}</w:t></w:r></w:p></w:txbxContent></v:textbox>
          </v:rect></w:pict>''')
        p.add_run()._r.append(shape)


def picture(prefix,title='',width=15):
    folder=DOC/'assets' if prefix in ('uit_logo','streamlit') else VI if prefix.startswith(('fig4','luo_fig3','luo_fig4','rq2_ablation_ci','rq2_feature')) else FIG
    path=folder/'streamlit_4tabs_grid.png' if prefix=='streamlit' else next(folder.glob(prefix+'*.png'))
    p=para(align=1,keep=True)
    p.paragraph_format.line_spacing=1.0
    p.paragraph_format.space_before=Pt(8 if title else 0)
    p.paragraph_format.space_after=Pt(3)
    p.add_run().add_picture(str(path),width=Cm(width))
    annotate(p,prefix)
    if title:
        caption('Hình',title)
        notes={
            'fig4_1':'Alibaba lấy mẫu khoảng 0,5% lưu lượng thực. Nhóm xử lý tiếp 200 trong 1.999 phân vùng CASPER. Mô hình không dùng nhãn Test để huấn luyện. Thống kê A_id dùng cả nhãn của chính dòng Train nên vẫn có rò rỉ nội bộ Train.',
            'fig4_2':'Ở bước 3, sau khởi động còn 630.602 dòng của 1.213 dịch vụ. Điều kiện về lịch sử A làm giảm số dịch vụ xuống 1.203 (Bảng 5.10). Có 11.133 dòng dịch vụ–phút đột biến. Nhiều dịch vụ có thể đột biến cùng phút.',
            'luo_fig8b':'IP(S²) trong [1] chỉ giao tiếp liên tiến trình. Việc xếp userDefined vào nhóm này là quy ước đối sánh của nhóm, chưa xác minh cơ chế truyền tin của từng lời gọi.',
            'rq1_pareto':'Con số gần đúng trên hình chỉ minh họa ngưỡng. Khi tính tỷ phần tải, nhóm làm tròn lên và lấy đúng 633 dịch vụ đứng đầu theo tải đến.'}
        if prefix in notes:
            p.paragraph_format.keep_with_next=True
            doc.paragraphs[-1].paragraph_format.keep_with_next=True
            note=para(notes[prefix],11,i=True)
            note.paragraph_format.keep_together=True
            note.paragraph_format.line_spacing=1.1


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
    jobs=['• Thiết kế Bronze, hạ tầng Docker, MinIO và Iceberg REST. Kiểm toán cấu trúc trace và khóa dự báo.\n• Xây dựng biến đồng trú, Ridge, kiểm định cặp, nhánh P95 và kiểm chuẩn PySpark.\n• Biên soạn Chương 4, phần RQ2 và RQ3 của Chương 5, Chương 7. Kiểm toán số liệu và phụ lục.\n• Phát triển Tab RQ2, Tab RQ3 và chuẩn bị demo.',
          '• Thu thập dữ liệu, lập từ điển và kiểm toán dữ liệu liên nguồn. Chuẩn hóa Silver, dựng cạnh và nhãn Gold.\n• Phân tích NetworKit, xây dựng baseline, LightGBM, DuckDB và Pandas. Vận hành thực nghiệm toàn kỳ.\n• Biên soạn Chương 1–3, phần môi trường, kiểm toán và RQ1 của Chương 5, Chương 6.\n• Phát triển Tab tổng quan, Tab RQ1 và biên soạn slide thuyết trình.']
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


    prose('Bốn đóng góp của đồ án gồm quy trình kiểm toán liên nguồn trên kiến trúc Hybrid Data Lakehouse trên một nút đơn, phân tích độ nhạy của đồ thị, đánh giá giá trị dự báo tăng thêm trên cùng mẫu và kiểm chuẩn công cụ với đầu ra đã đối soát.',
          'Trong 7 chương, hai chương đầu đặt câu hỏi và đối chiếu nghiên cứu trước. Hai chương tiếp theo trình bày lý thuyết và thiết kế. Ba chương cuối báo cáo kết quả, thảo luận và kết luận. Hai phụ lục cung cấp bảng chi tiết và trình tự tái lập.')


def introduction():
    heading('CHƯƠNG 1. GIỚI THIỆU VÀ LÝ DO CHỌN ĐỀ TÀI')
    heading('1.1. Bối cảnh')
    prose(96)
    heading('1.2. Động lực và tiềm năng của đề tài')
    prose('Một dịch vụ được nhiều bên gọi là ứng viên cần theo dõi vì thay đổi ở đó có thể ảnh hưởng đến nhiều luồng xử lý. Tuy nhiên, dịch vụ nhận phần lớn lưu lượng có thể được cấp phát đủ tài nguyên để duy trì độ trễ thấp. Xếp hạng theo số lời gọi và xếp hạng theo nguy cơ phản hồi chậm vì thế có thể dẫn đến những lựa chọn khác nhau.',
          'Nếu lịch sử tại chỗ đã cho dự báo tốt, chi phí tính lại đồ thị theo thời gian cần được cân nhắc. Ngược lại, nếu tín hiệu từ dịch vụ phụ thuộc đi trước sự gia tăng độ trễ, việc duy trì các cạnh theo thời gian có thể có giá trị ngay cả khi sơ đồ tĩnh thay đổi ít.')
    heading('1.3. Vấn đề cần giải quyết')
    prose('MCR là tốc độ lời gọi mỗi giây. Kiểm toán của nhóm phát hiện ba vấn đề telemetry. Node và MSResource có nhịp 30 giây trong khi MSRTQps có nhịp 60 giây. CPU máy vật lý (bare-metal) và CPU container dùng mẫu số khác nhau. Hiện tượng HTTP_MCR == HTTP_RT cho thấy hai trường khác đơn vị bị trùng giá trị.',
          'Riêng trên cây gọi, trace thiếu cha hoặc chứa sentinel, tức giá trị quy ước thay cho đầu mút không xác định, phù hợp với bất nhất cấu trúc được Huye và cộng sự [2] mô tả. Gán mọi sentinel cho cùng một dịch vụ sẽ tạo ra một điểm tập trung giả.',
          'Đồ thị gộp có thể che khuất biến động [3]. Dự báo cần giới hạn cạnh theo thời gian và kiểm soát hiệu ứng nhận diện dịch vụ. Common Cohort là tập khóa dịch vụ–phút có nhãn hợp lệ và đủ lịch sử dùng chung cho mọi cấu hình dự báo trung bình.')
    heading('1.4. Mục tiêu và câu hỏi nghiên cứu')
    prose(100,102,103,'RQ3 (hiệu năng). Khi tăng quy mô đầu vào, thời gian, bộ nhớ và đĩa tạm thay đổi thế nào với PySpark, DuckDB và Pandas? Phiên quét lõi chỉ xét hai công cụ đa luồng PySpark và DuckDB. Pandas chạy ở 1 lõi trong phiên quy mô.',
          'Nhóm xem dịch vụ trọng yếu là ứng viên ưu tiên giám sát theo tiêu chí được nêu kèm. Trung tâm cấu trúc được xếp theo PageRank hoặc bậc. Trọng yếu theo tải được xác định bằng cách xếp giảm dần số lời gọi đến và lấy 5% đầu (633 dịch vụ khi làm tròn lên). Nhóm 68 siêu dịch vụ P95 được chọn theo mật độ RPC từng phút trên tập Train để ước lượng phân vị. Các tiêu chí này không thay thế nhau và chưa đo tổn thất khi dịch vụ ngừng hoạt động.')
    heading('1.5. Phạm vi bài toán và bố cục báo cáo')
    prose(clean(T[107]).split('Bốn đóng góp')[0],
          'Chương 2 định vị công trình liên quan. Chương 3 trình bày cơ sở lý thuyết. Chương 4 xác lập quy trình và tiêu chí kiểm tra. Chương 5 báo cáo thực nghiệm. Chương 6 đối chiếu bằng chứng với nghiên cứu trước. Chương 7 tổng kết và đề xuất hướng phát triển.')
    heading('CHƯƠNG 2. TỔNG QUAN TÀI LIỆU VÀ CÔNG TRÌNH LIÊN QUAN')
    heading('2.1. Các công trình liên quan')
    prose(120,122,124,clean(T[126]).split(' Do đó')[0])
    table('Phạm vi và đơn vị phân tích của các công trình','Nghiên cứu|Dữ liệu|Đồ thị|Vấn đề trọng tâm',
          [[clean(x) for x in T[i].rstrip(' \\').split('&')] for i in range(136,141)],[3,3.3,3.4,6.3],pad=4)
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
    def equation(tag,*lines):
        p=para('\n'.join(lines)+'     (3.'+str(tag)+')',12,align=1)
        p.paragraph_format.keep_together=True
        p.runs[0].font.name='Cambria Math'
    equation(1,'F(x) = 1 − [1 + (x/λ)ᶜ]⁻ᵏ,  x ≥ 0,  c, λ, k > 0',
             'p(j) = [F(j + 0,5) − F(aⱼ)] / F(K₀,₉₉ + 0,5)')
    prose('K₀,₉₉ là phân vị thực nghiệm dùng làm cận trên. Với j nguyên từ 1 đến cận này, a₁ = 0 và aⱼ = j − 0,5 cho các ô sau. Cùng miền hỗ trợ giúp so sánh các họ, kể cả luật lũy thừa rời rạc [19].')
    equation(2,'ℓ = Σⱼ nⱼ log p(j),   AIC = 2d − 2ℓ,   KS = maxⱼ |Fₙ(j) − Σᵢ≤ⱼ p(i)|')
    prose('Ở nghiệm cực đại, d là số tham số, nⱼ là tần số ô và Fₙ là hàm phân phối thực nghiệm trên miền giữ lại. Nhóm dùng AIC [17] để xếp hạng và KS [18] để mô tả sai lệch. Ước lượng tham số và làm rời rạc thay đổi phân phối tham chiếu của thống kê KS.')
    equation(3,'P(v) = (1 − α)/N + α [Σᵤ₍ₛᵤ>₀₎ P(u) wᵤᵥ/sᵤ + Σᵤ₍ₛᵤ₌₀₎ P(u)/N]')
    prose('Trong PageRank [14], wᵤᵥ là số lời gọi từ u đến v, sᵤ là tổng trọng số ra và N là số đỉnh. Với α = 0,85, phần xác suất tiếp tục đi theo cạnh ở nút treo được chia đều cho toàn mạng.')
    equation(4,'κ(v) = max {k | v ∈ H ⊆ G, minᵤ∈H degᴴ(u) ≥ k}',
             'Gini = Σᵢ Σⱼ |xᵢ − xⱼ| / (2N Σᵢ xᵢ)')
    prose('K-core [15] là đồ thị con cảm sinh cực đại có bậc tối thiểu k trên hình chiếu vô hướng đơn. κ(v) là mức lõi cao nhất còn giữ v. Với xᵢ là tải đến không âm và tổng tải dương, Gini chuẩn hóa chênh lệch tuyệt đối giữa mọi cặp dịch vụ.')
    heading('3.4. Dự báo theo thời gian và suy luận thống kê')
    prose('Tính nhân quả theo thời gian quy định thông tin được phép dùng khi phát dự báo. Giá trị dự báo của một biến chưa xác định được tác động của việc can thiệp vào biến đó.',
          'LightGBM [8] cộng dần các cây để hiệu chỉnh sai số dự báo. Việc dùng chung mô hình cho nhiều dịch vụ cho phép học quan hệ phi tuyến giữa độ trễ gần nhất và lịch sử trượt. Ridge [9] phạt độ lớn hệ số tuyến tính nhằm ổn định ước lượng khi các cửa sổ lịch sử chồng lấn.')
    heading('3.4.1. Hàm mất mát và đơn vị kiểm định')
    prose('Biến đổi log1p nén các giá trị lớn. Với mất mát tuyệt đối, trung vị có điều kiện được bảo toàn qua phép biến đổi đơn điệu. Với bình phương sai số, lấy hàm mũ của trung bình trên thang log thường khác trung bình trên thang gốc. Khi Ridge ngoại suy xa vùng huấn luyện, phép đổi ngược có thể khuếch đại sai lệch.',
          'MAE cân mỗi đơn vị sai lệch tuyệt đối như nhau. RMSE tăng mạnh khi có một số ít dự báo sai xa. Chỉ số sMAPE chuẩn hóa theo độ lớn của cả dự báo lẫn quan sát nên cần thận trọng khi cả hai gần mức không. Cách gộp cũng thay đổi câu hỏi. Pooled ưu tiên dịch vụ có nhiều phút hợp lệ, còn Macro cho mỗi dịch vụ đủ mẫu cùng trọng số.',
          'Kiểm định hạng có dấu Wilcoxon ghép chênh lệch MAE theo dịch vụ. Thủ tục Holm [10] xét các giá trị p theo thứ tự tăng dần để kiểm soát sai lầm trên họ so sánh. Với sai số gộp, Moving-Block Bootstrap [11] lấy lại mẫu theo các đoạn phút liên tiếp, giữ các dịch vụ cùng phút đi chung để bảo toàn biến động chung trong khối.')
    equation(5,'zᵢ = log(1 + yᵢ),    L₁(f) = Σᵢ |zᵢ − f(xᵢ)|',
             'Ridge   minᵦ,ᵦ₀  Σᵢ (zᵢ − β₀ − xᵢᵀβ)² + α ‖β‖²')
    prose('Ở đây xᵢ là vector đặc trưng và yᵢ là độ trễ. Cây tối thiểu hóa sai số tuyệt đối trên thang log. Ridge phạt vector hệ số β và giữ hệ số chặn β₀ ngoài phần phạt.')
    equation(6,'ρ = corr(rank X, rank Y),    Dₛ = MAEₛ(gốc) − MAEₛ(mở rộng)')
    prose('Spearman dùng hạng trung bình khi đồng hạng. Đối với Wilcoxon [16], bỏ các chênh lệch bằng không, xếp hạng |Dₛ| rồi cộng riêng các hạng có dấu dương và âm thành W⁺ và W⁻.')
    equation(7,'W = min(W⁺, W⁻),    r = (W⁺ − W⁻)/(W⁺ + W⁻)',
             'p_Holm(i) = min {1, maxⱼ≤ᵢ [(m − j + 1) p(j)]}')
    prose('W dùng cho kiểm định hai phía với giả định chênh lệch đối xứng quanh tâm dưới giả thuyết không. Trong họ m phép thử, p(j) là giá trị chưa hiệu chỉnh nhỏ thứ j. Các dịch vụ phụ thuộc nhau có thể cùng chịu một cú sốc tải, làm hạn chế giả định độc lập giữa cặp.')
    equation(8,'Bⱼ = (j, …, j + 15 − 1),    Δ* = Σₜ∈B* Σₛ dₛₜ / Σₜ∈B* nₜ',
             'CI₉₅% = [Q₀,₀₂₅(Δ*), Q₀,₉₇₅(Δ*)]')
    prose('Moving-Block Bootstrap rút có hoàn lại các khối 15 phút chồng lấn, nối và cắt về độ dài ban đầu thành B*. Mỗi phút t đóng góp nₜ dòng và dₛₜ là sai số tuyệt đối gốc trừ sai số mở rộng. Q là phân vị qua các lần rút. Chia cho tổng số dòng giữ đúng trọng số của MAE gộp.')
    table('Tổng hợp các ký hiệu và tham số chính','Ký hiệu|Diễn giải và cách đọc',[
        ['c, λ, k','c và k điều chỉnh hình dạng Burr XII, λ đặt thang kích thước. Tích ck chi phối tốc độ suy giảm đuôi liên tục.'],
        ['α','Xác suất tiếp tục bước đi PageRank hoặc hệ số phạt bình phương của Ridge, tùy mô hình.'],
        ['ρ, r','ρ đo liên hệ đơn điệu giữa hai thứ hạng. r đo mức mất cân bằng tổng hạng giữa hai chiều thay đổi.'],
        ['p_Holm','Giá trị p hiệu chỉnh theo thứ tự trong họ kiểm định.'],
        ['Gini','Mức bất bình đẳng tải đến, bằng không khi tải đồng đều.'],
        ['KS, AIC','Khoảng cách tích lũy cực đại và tiêu chí thông tin Akaike. Giá trị nhỏ hơn được ưu tiên trên cùng mẫu.'],
        ['MAE, RMSE','Trung bình sai số tuyệt đối và căn trung bình bình phương sai số, cùng đơn vị ms.'],
        ['sMAPE','Trung bình tỷ số sai số tuyệt đối trên trung bình độ lớn dự báo và quan sát, biểu diễn theo phần trăm.'],
        ['PR-AUC','Diện tích dưới đường Precision–Recall, tính bằng tổng Precision có trọng số là phần Recall tăng thêm.']],[3,13])
    prose('Với eᵢ là sai số dự báo sau khi đổi ngược về mili giây, MAE là trung bình của |eᵢ| còn RMSE là căn của trung bình eᵢ². Một dịch vụ có ít quan sát nhưng sai số rất lớn có thể ảnh hưởng đáng kể đến RMSE. Khi chọn mô hình cần quyết định trước liệu chi phí vận hành tăng đều theo mỗi mili giây sai lệch hay tập trung vào những lần sai xa.',
          'Đối với cảnh báo, Precision là tỷ lệ cảnh báo đúng trong số lần phát cảnh báo. Recall là tỷ lệ sự kiện vượt ngưỡng được phát hiện. Khi sắp xếp điểm cảnh báo ngẫu nhiên, tỷ lệ dương trong tập được chọn có kỳ vọng bằng tỷ lệ dương nền. Vì vậy, trong tình huống sự kiện hiếm, cần đặt đường Precision–Recall cạnh mức nền của chính tập đánh giá.')
    heading('3.5. Apache Spark, DuckDB và Pandas')
    prose('Spark [12] chia công việc thành các tác vụ trên phân vùng. Tổng hợp theo khóa có thể cần phân phối lại dữ liệu. Trên máy đơn, chi phí khởi động JVM, lập lịch và lưu trung gian vẫn hiện diện. Tăng số tác vụ đồng thời cũng làm giảm bộ nhớ khả dụng cho từng tác vụ nếu ngân sách chung giữ nguyên.',
          'DuckDB [13] thực thi truy vấn trong tiến trình và có thể đưa trạng thái trung gian ra đĩa. Phép ghép tài nguyên giữ nhiều khóa container theo thời gian, còn tổng hợp cạnh có thể thu gọn sự kiện sớm theo cặp dịch vụ.',
          'Pandas thao tác trên DataFrame trong bộ nhớ. Các cột sau giải nén, chỉ mục và kết quả trung gian có thể cùng tồn tại nên cần đo RSS trong suốt tiến trình.')
    heading('CHƯƠNG 4. ĐỀ XUẤT PHƯƠNG PHÁP VÀ THIẾT KẾ HỆ THỐNG')
    heading('4.1. Quy trình Hybrid Data Lakehouse trên một nút')
    picture('fig4_1','Kiến trúc Hybrid Data Lakehouse trên một nút đơn',16)
    prose(177,178,179,'Phép đọc lại xác nhận khả năng quản trị bảng trên mẫu. Các đặc tính ACID, truy vấn phiên bản quá khứ (time travel) và tiến hóa lược đồ (schema evolution) chưa được đo. Hai lớp lưu trữ có vai trò khác nhau theo đặc tả [20].')
    heading('4.2. Dữ liệu Alibaba cluster-trace-microservices-v2021')
    hours,minutes=tex_numbers(648)[:2]
    seconds=vn(int(tex_numbers(241)[4].replace('.',''))//1000)
    sample,total,seed=tex_numbers(169)[-3:]
    prose(f'Cửa sổ {hours} giờ bao phủ {seconds} giây. Nhóm thu nhận {tex_numbers(177)[0]} tệp telemetry OSS ( {minutes} mốc phút) và chọn ngẫu nhiên {sample} trong {total} phân vùng CASPER với seed = {seed} [1], [2]. Băm theo trace giữ các sự kiện cùng mã trong một phân vùng.',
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
        table('Lược đồ '+name+(' từ CASPER' if name=='MSCallGraph' else ' từ OSS'),'Cột|Kiểu|Đơn vị|Diễn giải',[[k or '(không tên)',*fields[k].split('|')] for k in cols],[5,2,2.5,6.5],pad=3)
        if name=='MSResource':
            prose('Khóa ứng viên của Node là máy chủ và thời điểm. Với MSResource, nhóm kiểm tra mã dịch vụ, container và thời điểm trước khi xác định máy chủ. Ghép theo máy chủ đơn thuần sẽ nhân bản mọi container đang cùng chạy tại đó.')
        if name=='MSRTQps':
            prose(f'MSRTQps chứa {tex_numbers(168)[-1]} dòng. Khóa cần thêm metric vì mỗi container có nhiều chỉ số trong cùng phút. Các khối chỉ số được lưu liên tiếp nên lấy phần đầu tệp có thể bỏ sót toàn bộ một loại phép đo.')
    prose('Cặp traceid và rpcid xác định nhóm ứng viên. Giữ dòng đầu theo khóa sẽ làm mất căn cứ phân biệt quan sát hai phía với xung đột giao diện.')
    heading('4.2.1. Dị thường và quy trình chuẩn hóa')
    prose(152,153,154,155,
          'Theo từ điển dữ liệu thực chứng, bộ dữ liệu không công bố năng lực phần cứng máy chủ vật lý hay mẫu số hạn ngạch container, nên không thể trừ trực tiếp tải CPU giữa hai bảng; còn hiện tượng thời lượng âm trên kênh mq là dị thường quan sát được (giả thuyết thường gặp là lệch đồng hồ giữa nút gửi và nút nhận, chưa khẳng định nguyên nhân gốc) nên được loại khỏi thống kê thời lượng nhưng vẫn giữ lại cho cấu trúc đồ thị.',
          'Sau khi bỏ bản sao trùng toàn bộ, nhóm kiểm tra bội số, giao thức, giao diện và tính tương thích giữa hai đầu mút. Chỉ khôi phục đầu mút khi có một cách suy ra từ phía đối ứng. Nhóm còn xung đột được cách ly để kiểm toán. Bản ghi chính tắc vẫn mang cờ sentinel, tự gọi và thời lượng không hợp lệ để từng phép phân tích chọn đúng điều kiện lọc.')
    heading('4.3. Phương pháp phân tích cấu trúc và đối chiếu telemetry')
    prose('Nhóm đo số lời gọi, số dịch vụ phân biệt, độ sâu cực đại và tỷ trọng giao thức theo tầng. Để đối chiếu với Luo [1], nhóm khớp số dịch vụ phân biệt trên lưới nguyên cắt ở phân vị 99%.',
          'Với ô đầu tiên, biên dưới bằng 0. Các ô tiếp theo có biên dưới và trên cách tâm 0,5. Nhóm chia khối lượng mỗi ô cho tổng khối lượng trên miền đã chọn rồi tối đa hóa tổng log xác suất theo tần số quan sát. Burr XII, LogNormal, Exponential và luật lũy thừa rời rạc cùng được đánh giá trên miền này.',260)
    table('Ánh xạ giao thức theo phân rã tầng của Luo [1]','rpctype|Ký hiệu|Loại tương tác',[
        ['rpc','RPC','Gọi thủ tục từ xa'],['http','HTTP','Yêu cầu HTTP'],['mc','IP(S2M)','Truy cập bộ nhớ đệm'],['db','IP(S2D)','Truy cập cơ sở dữ liệu'],['mq','MQ','Hàng đợi thông điệp'],['userDefined','IP(S²)','Giao tiếp do ứng dụng định nghĩa']],[4,4,8])
    heading('4.4. Thiết kế dự báo phút kế tiếp và Common Cohort')
    picture('fig4_2','Quy trình dự báo độ trễ nhân quả theo thời gian ở RQ2',16)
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
    prose(642,'Máy Acer Aspire AL15-41P sử dụng AMD Ryzen 7 5700U với 8 lõi vật lý và 16 luồng, ổ C: dung lượng 275,42 GiB và ổ D: dung lượng 200,00 GiB. Docker Desktop chạy qua WSL2 trên Ubuntu 24.04. Bản kiểm kê ghi nhận Docker Engine nhận diện 16 CPU logic. Trong môi trường thực thi, bộ kiểm chuẩn nhận diện 8 CPU logic (host_logical_cpus) và quét đến giới hạn này. Hệ sinh thái học máy và trực quan hóa gồm LightGBM 4.7.0, Scikit-learn 1.9.1, SciPy 1.18.1, Matplotlib 3.11.2 và Streamlit 1.67.0 (chỉ sử dụng các thành phần hiển thị gốc, không dùng Plotly).',
          'Mỗi cấu hình trong 45 cấu hình đạt có 3 lượt đo. Với 7 cấu hình Pandas trên 1 lõi, watchdog dừng sau 1 lượt khi RSS vượt 1,15 × 6 GiB ≈ 7.066 MiB. Trạng thái OOM (Out of Memory) ở đây chỉ việc vượt ngân sách tiến trình. Máy vẫn có tổng RAM vật lý 15,39 GiB.')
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
    heading('5.2.1. Cấu trúc trace và độ phủ giữa các nguồn')
    prose(clean(T[241]).split('Tập bản ghi')[0].split(' Sau khi')[0],
          f'Trong các nhóm mơ hồ, xung đột giao diện (interface_conflict) chiếm {a[14]} nhóm, bội số vượt hai (multiplicity_gt_2) xuất hiện ở {a[15]} nhóm, {a[16]} nhóm lặp không tạo thành cặp (non_two_sided_multiplicity) và {a[17]} nhóm có xung đột giao thức (rpctype_conflict).',243)
    prose('Bảng nguyên nhân còn ghi nhận ambiguous_zero (111.012), endpoint_conflict (91.691) và mq_same_sign_multiplicity (3.753). Phần còn lại gồm quan sát chỉ ở phía nhận (callee, 12.769), chỉ ở phía gọi (caller, 123.971) và timestamp_tolerance_exceeded (15.436). Cộng tất cả các mục cho đúng 5.421.812 nhóm. Không còn phần dư để gán thêm cho tổ hợp nhiều lý do.')
    heading('5.3. RQ1 – Cấu trúc phụ thuộc và dịch vụ trọng yếu')
    table('Số bản ghi nguồn trên mỗi trace','Phân vùng|Dòng|Có mã trace|Trace|Liên vùng|P50|P95|P99|Tối đa',[rows('rq1_bronze_trace_profile')[0]],[2,2.3,2.3,2,2,1.2,1.2,1.2,1.8])
    prose(clean(T[302]).split('Ở tầng')[0].split(' (Bảng')[0]+', trung vị thấp hơn nhiều so với các phân vị đuôi. Đây là số bản ghi nguồn, gồm cả quan sát hai phía. Do đó không thể dùng nó làm kích thước tính theo dịch vụ phân biệt.')
    heading('5.3.1. Phân phối kích thước trên lưới nguyên')
    prose(clean(T[317]).split(' Bảng')[0].replace('K_0.99 = ',''))
    table('Ước lượng hợp lý cực đại sau khi cắt đuôi','Họ|Số biến|Log hợp lý|AIC|KS|Tham số',
          [[name,r[1],*(format(float(x),'.2f') for x in r[2:4]),r[4],r[6]] for name,r in zip(['Burr XII','LogNormal','Mũ','Lũy thừa'],rows('rq1_size_distribution_fit'))],[2.2,1.3,3.2,3.2,2,4.1])
    picture('luo_fig3a','Kích thước theo dịch vụ phân biệt và đường khớp Burr XII',13)
    prose('Đường bậc thang biểu diễn tỷ lệ trace có kích thước không vượt hoành độ. Đường đứt nét của Burr bám sát vùng tăng nhanh hơn đường chấm LogNormal. Cả AIC và KS đều nhỏ nhất với Burr XII. Kết luận này chỉ áp dụng cho miền đã chuẩn hóa. Các trace vượt ngưỡng cắt vẫn có thể chi phối chi phí xử lý khi sắp xếp theo mã.')
    heading('5.3.2. Độ sâu và cơ cấu giao tiếp theo tầng')
    picture('luo_fig3b','Tỷ trọng từng tầng và tỷ lệ tích lũy theo độ sâu',12)
    picture('luo_fig8b','Phân rã giao thức theo độ sâu của lời gọi',14)
    protocol=next(r[1] for r in rows('luo_2021_comparison') if r[0].startswith('Communication'))
    shares=re.findall(r'\d+,\d+%',protocol.replace('.',','))
    prose(f'Hình 5.2 dùng toàn bộ 2.079.687 trace có độ sâu tối đa từ 1 trở lên. Các cột cho biết tỷ trọng ở từng độ sâu, đường nối biểu diễn tỷ lệ tích lũy. Độ sâu trung bình là 6,8027. Hình 5.3 chỉ phân rã giao thức trên 279.747 trace hoàn chỉnh về cấu trúc (structurally_complete), có độ sâu trung bình 4,6346. Ở độ sâu 1, HTTP chiếm {shares[0]}. Từ tầng 2 trở đi, cơ cấu gồm IP(S2M) {shares[3]}, RPC {shares[5]}, HTTP {shares[2]}, IP(S2D) {shares[1]}, MQ {shares[4]} và IP(S²) {shares[6]}. Các tỷ lệ này không đại diện cho toàn bộ trace Gold hay tỷ trọng thời gian chờ.')
    heading('5.3.3. Bậc và độ nhạy với phạm vi quan sát')
    picture('luo_fig4','Bậc vào và bậc ra trên đồ thị gộp và từng trace',16)
    prose('Ở tầng'+clean(T[302]).split('Ở tầng')[1],
          'CDF cho biết tỷ lệ quan sát đến một ngưỡng bậc. CCDF trên hai trục logarit tách rõ phần đuôi mà CDF ép sát mức tích lũy tối đa. Một đích hiếm có thể không xuất hiện trong hầu hết trace nhưng vẫn làm tăng bậc gộp.')
    table('Đối soát đỉnh, cạnh và độ phủ qua các bước lọc','Phạm vi|Dịch vụ|Cạnh hoặc dòng|Đơn vị đếm',[
        ['Quan sát',12731,35384,'Cạnh có hướng'],['Chính tắc',12662,35259,'Dòng cạnh Gold'],['Bỏ tự nối',12647,34864,'Cạnh theo giao thức'],['Gộp giao thức',12647,34847,'Cặp (u, v) duy nhất'],
        ['Giao telemetry',1049,'–','Trước lọc đồ thị'],['Có độ đo trung tâm',1047,'–','Sau lọc'],['Đủ MCR',978,'–','Dịch vụ có tải'],['Đủ RT',977,'–','Dịch vụ có độ trễ']],[4.5,2.5,3,6])
    prose('Cột Cạnh ở bảng độ nhạy giữ 34.864 cạnh phân biệt giao thức. Bậc tổng trung bình bằng hai lần số cặp duy nhất (34.847) chia cho 12.647 đỉnh, làm tròn thành 5,5107. Một cặp giao tiếp qua nhiều giao thức chỉ đóng góp một lần vào bậc ra của nguồn.',
          'Việc thiếu RT có thể gây sai lệch chọn mẫu (selection bias). Nếu dịch vụ ít tải ít có phút đo hợp lệ, tương quan với RT sẽ thiên về dịch vụ thường xuyên hoạt động. Phép hiệu chỉnh Holm không khôi phục được các quan sát thiếu.')
    sens=rows('rq1_sensitivity')
    table('Độ nhạy với nút lưu trữ','Đồ thị|Đỉnh|Cạnh|Bậc TB|Cực đại|Gini|Top 5%',
          [[name,*r[2:6],*re.findall(r'0\.\d+',r[6])] for name,r in zip(['Toàn phần','Bỏ db/mc'],sens)],[3.2,2,2,2,2,2.4,2.4])
    table('Kích thước và độ sâu theo chất lượng trace','Tập trace|Số trace|Cỡ TB|P95|Sâu TB|Độ lệch chuẩn',
          [[name,0,'–','–','–','–'] if name=='Sạch' else [name,r[2],r[4],r[5].split('=')[1],*re.findall(r'\d+\.\d+',r[6])] for name,r in zip(['Còn lời gọi','Hoàn chỉnh','Sạch'],sens[2:])],[3.5,2.5,2.5,2,2.5,3])
    prose('Tập sạch rỗng nên với 0 trace, trung bình và phân vị đều không xác định. Việc chỉ giữ trace hoàn chỉnh đồng thời hạ cả trung bình và độ phân tán của độ sâu.')
    table('Hội tụ theo số phân vùng CASPER','Phân vùng|Số trace|Kích thước TB|Độ sâu TB',[[r[3],r[2],r[4],r[5].split('=')[1]] for r in sens[5:]])
    picture('rq1_pareto','Mức tập trung tải và hội tụ theo phân vùng',16)
    prose(clean(T[371]).split(' Như trình')[0],
          'Gini vẫn cao khi loại db/mc. Mức ổn định của các trung bình theo số phân vùng cho thấy tăng mẫu trong cùng cửa sổ ít làm thay đổi phần thân phân bố. Kết quả này chưa xác nhận thứ hạng từng dịch vụ hiếm ổn định theo thời gian.')
    heading('5.3.4. Đối chiếu trung tâm mạng với telemetry')
    table('Thống kê dịch vụ theo tầng PageRank','Tầng|Số DV|PR giữa|MCR TB|MCR giữa|RT TB|RT giữa|CPU|RAM',
          [[name,*r[1:-1]] for name,r in zip(['Đầu','Giữa','Cuối'],rows('rq1_centrality_tier_telemetry'))],[1.2,1.1,1.9,2.25,2.25,2,1.9,1.7,1.7])
    matched=data('rq1_centrality_telemetry')['matched_service_count']
    prose(f'Các cột ghi “giữa” chỉ trung vị. MCR đo bằng lời gọi mỗi giây, RT tính bằng ms. Trên {vn(matched)} dịch vụ giao cắt sau lọc, tầng đầu có lưu lượng trung vị cao hơn tầng cuối nhưng độ trễ trung vị lại thấp hơn. Từng chỉ số có thể khuyết nên cỡ mẫu của từng cặp tương quan khác nhau.')
    picture('rq1_centrality','Đối chiếu vị trí mạng với tải và độ trễ',16)
    prose('PageRank có tương quan hạng dương với lưu lượng và tương quan âm yếu với độ trễ trung bình. Một dịch vụ xử lý nhiều yêu cầu ngắn có thể đồng thời đứng cao về tải và thấp về thời lượng. Cũng có thể dịch vụ quan trọng được cấp tài nguyên ưu tiên. Dữ liệu quan sát chưa tách được các cơ chế này.',
          'Trong vận hành, danh sách ưu tiên theo cấu trúc có thể dùng để chọn nơi theo dõi phụ thuộc. Để đặt ngưỡng cảnh báo, cần thêm lịch sử độ trễ riêng của từng dịch vụ. RQ2 kiểm tra trực tiếp phần thông tin tăng thêm khi lịch sử này đã có trong mô hình.')
    correlations(False)
    prose('P95 RT phút là phân vị trên chuỗi trung bình phút. Đại lượng này khác phân vị của các thời lượng RPC cá thể. Phụ lục A trình bày toàn bộ họ kiểm định làm cơ sở hiệu chỉnh Holm.')


def correlations(full):
    table('Tương quan Spearman và hiệu chỉnh Holm'+(' trên toàn bộ chỉ số' if full else ' với MCR và RT'),'Trung tâm|Telemetry|Số DV|ρ|p|p Holm',
          [[{'approx_betweenness':'Trung gian','in_degree':'Bậc vào','out_degree':'Bậc ra','kcore':'K-core','pagerank':'PageRank'}[r[0]],
            {'mean_mcr':'MCR','mean_rt_ms':'RT','p95_minute_rt_ms':'P95 RT phút','mean_cpu':'CPU','mean_mem':'RAM','mean_host_cpu':'CPU máy'}[r[1]],*r[2:6]] for r in rows('rq1_centrality_telemetry_correlation') if full or r[1] in ('mean_mcr','mean_rt_ms')],[2.8,3,1.5,2.3,3.2,3.2],pad=3)



def prediction():
    heading('5.4. RQ2 – Dự báo độ trễ RPC và phân tích đặc trưng')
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
          [[model(r),*r[7:9],*r[10:12]] for r in metrics],[3,3,3.3,3.3,3.4])
    picture('rq2_ablation_mae','MAE theo bậc đặc trưng và đường cơ sở',16)
    prose(f'Thứ hạng theo MAE Macro tiếp tục ưu tiên LightGBM A. Như vậy kết quả gộp khó giải thích chỉ bằng lợi thế trên các dịch vụ có nhiều mẫu. Ngược lại, Persistence có MAE thấp nhất trên {vn(int(metrics[0][9]))} dòng tăng đột biến. Khi độ trễ cao kéo dài qua các phút kề nhau, sao chép giá trị gần nhất có thể theo sát vùng này hơn dự báo hướng về trung vị.',
          clean(T[438]).replace(r'\hatz','ẑ'))
    heading('5.4.1. Sai số khi độ trễ tăng và kiểm định cặp')
    picture('rq2_spike','Sai số trên các phút có độ trễ tăng đột biến',13)
    tests=rows('rq2_ablation_tests')
    for idx,name in enumerate(['LightGBM','Ridge']):
        table('Kiểm định Wilcoxon–Holm và bootstrap cho '+name,'Cặp|ΔMAE|Cận dưới|Cận trên|p gốc|p Holm|r',
              [[(r[1]+'→'+r[2]).replace('B_dynamic','Bđ'),*r[4:10]] for r in tests[idx*6:idx*6+6]],[2.1,2.55,2.55,2.55,2.25,2.25,1.75],pad=1)
    prose(f'Mỗi cặp gồm {vn(int(tests[0][3]))} dịch vụ. ΔMAE dương biểu thị cải thiện của bậc sau. Hai cận biểu diễn khoảng tin cậy {tex_numbers(508)[0]}% theo khối thời gian, r là tương quan hạng song phân. Riêng với Ridge, một số sai lệch rất lớn có thể chi phối trung bình gộp dù phần lớn dịch vụ chỉ thay đổi ít.')
    prose('Wilcoxon dùng cả 1.187 dịch vụ có sai số ghép được. Macro chỉ bình quân trên 1.171 dịch vụ có ít nhất 20 mẫu để hạn chế biến động của ước lượng riêng lẻ. Với Ridge A → A_id, r = +0,1492 nghĩa là tổng hạng nghiêng về cải thiện: đối soát trực tiếp trên tập dự báo kiểm thử cho thấy A_id cải thiện ở 675 trên 1.187 dịch vụ với trung vị ΔMAE bằng +0,0582 ms, nhưng riêng một dịch vụ ngoại lai có 107 mẫu đóng góp −59.197,92 ms vào ΔMAE gộp −59.016,508541 ms. Ở A_id, RMSE gộp đạt 2.953.402,579168 ms trong khi MAE là 64.926,932357 ms, xác nhận ngoại lai cực lớn chi phối trung bình gộp dù chỉ nhận một hạng trong kiểm định phi tham số.')
    heading('5.4.2. Diễn giải sự khác biệt giữa các đơn vị suy luận')
    picture('rq2_ablation_ci','Khoảng tin cậy và quỹ đạo độ trễ thực tế và dự báo',16)
    pairs={tuple(r[:3]):r for r in tests}
    light=pairs['lightgbm','B_dynamic','C']
    ridge=pairs['ridge','A_id','B']
    prose('Với LightGBM, khi đi từ A sang A_id, cả khoảng tin cậy của chênh lệch gộp lẫn kiểm định theo dịch vụ đều cho thấy cấu hình đã tinh chỉnh siêu tham số ở bậc A_id đạt MAE kém hơn bậc A. Cần tách rõ rủi ro phương pháp của quy trình tinh chỉnh độc lập theo từng bậc với khác biệt cấu hình thực tế: nhật ký huấn luyện cho thấy A, B và C cùng chọn một bộ siêu tham số tối ưu (gồm 500 vòng lặp), trong khi A_id và B_dynamic chọn cấu hình khác nhau (số lá tối đa, tốc độ học, kích thước nút tối thiểu và tỷ lệ lấy mẫu con). Do đó trên Common Cohort, chênh lệch ở cặp A → A_id có thể chịu ảnh hưởng đồng thời của biến định danh và siêu tham số, còn so sánh giữa A, B và C dùng chung siêu tham số được chọn nhưng vẫn đi qua bậc kiểm soát A_id để tách hiệu ứng định danh dịch vụ.',
          f'Với LightGBM, ở các bước A_id sang B và B sang B_dynamic, khoảng tin cậy gộp chứa 0 dù p Holm nhỏ hơn {tex_numbers(478)[-1]}. Kiểm định hạng quan tâm đến phân bố thay đổi giữa các dịch vụ. Bootstrap theo phút cho phép những đoạn có nhiều sai số lớn cùng xuất hiện hoặc cùng vắng mặt trong mẫu mới. Hai thủ tục vì thế trả lời những câu hỏi khác nhau.',
          f'Khi LightGBM chuyển từ B_dynamic sang C, khoảng gộp nằm phía dương nhưng p Holm bằng {light[8].replace(".",",")}. Có bằng chứng về mức giảm MAE gộp so với bậc liền trước, song chưa đủ căn cứ kết luận mức giảm phổ biến theo dịch vụ. So với A, bậc C vẫn có MAE lớn hơn. Nếu chọn C vì RMSE, đối chứng cần xét thêm các trung bình trượt.',
          f'Với Ridge, bước A_id sang B có khoảng tin cậy [{numeric(ridge[5])}, {numeric(ridge[6])}] ms và p Holm bằng {ridge[8].replace(".",",")}. Mức giảm sai số gộp có thể tập trung ở vài dịch vụ có sai số lớn. Kiểm định hạng chưa cho thấy cải thiện nhất quán giữa các dịch vụ.')
    heading('5.4.3. Tầm quan trọng đặc trưng và dự báo P95')
    picture('rq2_feature','Đặc trưng có tổng độ lợi phân tách cao nhất',13)
    prose('Độ trễ hiện tại và trung bình trượt 5 phút đứng đầu. Không có biến đồng trú trong 15 vị trí đầu. Split Gain có thể thiên về biến liên tục có nhiều điểm chia và phân bổ độ lợi không đều giữa các biến tương quan. Các biến lịch sử có thể chia sẻ thông tin nên cần đọc thứ hạng cùng kiểm định cặp.',
          'Nhánh P95 dùng Global LightGBM với tập C (76 biến), thang log(1+y) và mất mát L₁. Chưa có baseline đối chứng riêng cho nhánh này.',514,
          'PR-AUC = 0,0791 và Precision = 0,0408 đều thấp hơn tỷ lệ dương nền 9,81%. Theo điểm ước lượng, xếp hạng và cảnh báo kém hơn đoán ngẫu nhiên theo tỷ lệ nền. Đây là mốc kỳ vọng, chưa có kiểm định chênh lệch với bộ dự đoán ngẫu nhiên.')


def benchmarks():
    heading('5.5. RQ3 – Hiệu năng theo quy mô và số lõi')
    prose(clean(T[527]).split(' Kết quả chi tiết')[0])
    bench=rows('rq3_benchmark_summary')
    heading('5.5.1. Thời gian thực thi và bộ nhớ thường trú')
    pivot={(r[2],r[1],r[3]):r[7] or 'OOM' for r in bench if r[0]=='size_scaling'}
    table('Trung vị thời gian thực thi ở hai biên quy mô (giây)','Tác vụ|Tỷ lệ|PySpark|DuckDB|Pandas',
          [[label,pct,*(pivot[key,e,f] for e in ('spark','duckdb','pandas'))]
           for key,label in [('aggregate_metrics','Chỉ số'),('join_metrics_resources_host','Ghép'),('aggregate_edges','Cạnh')]
           for f,pct in [('0.1','10%'),('1.0','100%')]])
    prose('Spark, Duck và PD lần lượt chỉ PySpark, DuckDB và Pandas trong các bảng chi tiết. Init, trung vị thực thi và IQR tính bằng giây. RSS đỉnh và đĩa tạm tính bằng MiB. Phụ lục A ghi đủ 36 cấu hình theo quy mô.')
    picture('rq3_latency','Thời gian thực thi theo tỷ lệ đầu vào',16)
    prose('Ở toàn bộ dữ liệu, thời gian tổng hợp chỉ số của PySpark và DuckDB gần nhau, nhưng IQR của PySpark lớn hơn. Trong phép ghép, DuckDB có trung vị thấp hơn với chi phí đĩa tạm cao hơn. Đỉnh RSS toàn tiến trình có thể vượt ngân sách cấu hình dành cho xử lý truy vấn.')
    picture('rq3_peak','Đỉnh RSS của cây tiến trình theo tỷ lệ đầu vào',16)
    prose(529,'Ở toàn bộ dữ liệu, DuckDB tổng hợp cạnh nhanh hơn PySpark và sử dụng ít bộ nhớ hơn. Chi phí đĩa tạm thấp của tác vụ này khác rõ rệt với phép ghép.')
    heading('5.5.2. Mở rộng theo số lõi xử lý')
    benchmark_table(True)
    picture('rq3_core','Tăng tốc so với một lõi cùng công cụ và tác vụ',14)
    joins=[r for r in bench if r[1:4]==['spark','join_metrics_resources_host','1.0']]
    cores=[r for r in joins if r[0]=='core_scaling']
    best=min(cores,key=lambda r:float(r[7]))[4]
    maximum=max(int(r[4]) for r in cores)
    prose(f'S là hệ số tăng tốc trong phiên quét lõi. Tổng hợp cạnh tiếp tục tăng tốc đến {maximum} lõi ở cả hai công cụ. Với phép ghép, PySpark đạt trung vị thấp nhất tại {best} lõi. Khi tăng lên {maximum} lõi, RSS và đĩa tạm cùng tăng. Đây là dấu hiệu phù hợp với áp lực bộ nhớ nhưng chưa cô lập được nguyên nhân.')
    prose('Tại 4 lõi và toàn bộ dữ liệu, phiên quy mô cho trung vị ghép DuckDB 516,36 s và PySpark 1.014,95 s, tương ứng tỷ số thời gian Spark/DuckDB là 1,97 lần. Phiên lõi cho 666,65 s và 786,65 s, tương ứng 1,18 lần. Cả hai trả 841.996 dòng. Ghép chéo phiên sẽ lẫn biến động môi trường vào hiệu quả song song.')
    heading('5.5.3. Trực quan hóa ngoại tuyến bằng Streamlit')
    prose('Để phục vụ tra cứu và trình diễn kết quả sau thực nghiệm mà không cần xử lý lại dữ liệu thô, nhóm xây dựng ứng dụng trực quan hóa ngoại tuyến bằng Streamlit 1.67.0 đọc trực tiếp các tệp bảng CSV, biểu đồ PNG, báo cáo kiểm định Markdown, tệp tóm tắt JSON đã tổng hợp và lát dự báo tập kiểm thử Parquet. Thanh bên cho phép chỉ định thư mục đọc đầu ra; người dùng có thể lọc và tương tác theo 6 độ đo trung tâm kết hợp ô tìm kiếm mã dịch vụ cùng thanh trượt Top-K (1–100) ở nhánh RQ1, chọn từng mã dịch vụ để xem quỹ đạo độ trễ thực tế so với dự báo LightGBM bậc A–C bằng biểu đồ đường ở nhánh RQ2, và lọc theo chế độ chạy cùng công cụ xử lý ở nhánh RQ3. Nội dung được tổ chức thành 4 tab tương ứng gồm Tổng quan & Chất lượng dữ liệu (khảo sát mẫu, nghiệm thu 10 phút, mốc chia thời gian, phễu Common Cohort và cổng chống rò rỉ), RQ1 (đối chiếu Luo, độ nhạy, tương quan và 5 biểu đồ), RQ2 (bảng 14 cấu hình, kiểm định cặp, nhánh P95 và 3 biểu đồ) và RQ3 (4 chỉ số tổng quan 52/45/7 và 12/12 đối soát tương đương, kiểm tra tổng kiểm và 3 biểu đồ). Ứng dụng sử dụng thành phần hiển thị gốc của Streamlit (không dùng Plotly, không hỗ trợ tự động làm mới hay xuất tệp CSV) và nằm hoàn toàn ngoài phạm vi đo thời gian thực thi của RQ3.')


def benchmark_table(core):
    bench=rows('rq3_benchmark_summary')
    table('Hiệu năng theo '+('số lõi trên toàn bộ dữ liệu' if core else 'tỷ lệ dữ liệu đầu vào'),
          'Việc|Hệ|'+('Lõi' if core else 'Tỷ lệ')+'|Init|Trung vị|IQR|RSS|Đĩa|Dòng'+('|S' if core else ''),
          [[{'aggregate_edges':'Cạnh','aggregate_metrics':'Chỉ số','join_metrics_resources_host':'Ghép'}[r[2]],
            {'spark':'Spark','duckdb':'Duck','pandas':'PD'}[r[1]],r[4] if core else f'{float(r[3]):.0%}',r[6],r[7] or 'OOM',*r[8:11],r[11] if r[11] else '–',*([r[12]] if core else [])]
           for r in bench if (r[0]=='core_scaling')==core],
          [1.35,1.15,0.85,1.55,1.95,1.65,1.85,1.95,1.65,1.05] if core else [1.35,1.4,1.25,1.7,2.1,1.9,1.95,2,1.95],pad=0.25 if core else 2.2)


def conclusion():
    heading('CHƯƠNG 6. SO SÁNH VÀ ĐÁNH GIÁ VỚI BÀI BÁO GỐC VÀ CÁC CÔNG TRÌNH LIÊN QUAN')
    heading('6.1. Mục tiêu và phạm vi')
    prose('Mục tiêu tái hiện là xác định các đặc trưng còn quan sát được khi chuyển từ phân tích của Luo và cộng sự [1] sang lát dữ liệu công khai. Kết quả về hình dạng phân phối, mức tập trung và cơ cấu giao tiếp có thể đối chiếu theo xu hướng. Ước lượng tham số cần được đặt cạnh miền khớp và tiêu chí giữ trace.',
          'Với Huye và cộng sự [2], bằng chứng liên quan trực tiếp là tỷ lệ thiếu nút cha và mức dịch chuyển độ sâu sau lọc. Với Winchester và cộng sự [3], vấn đề là khả năng suy rộng đồ thị gộp sang các giai đoạn khác. Với Bakhtin và cộng sự [4], điểm chung là cách xác định vai trò của đỉnh dù nguồn tạo cạnh khác nhau.')
    table('Mục tiêu và phạm vi quan sát','Nguồn|Đối tượng|Câu hỏi chính',[
        ['Luo [1]','Dấu vết vận hành Alibaba','Quy mô cây gọi và cách các dịch vụ giao tiếp'],
        ['Huye [2]','Cấu trúc trace công khai','Các liên kết cha–con đáng tin đến đâu?'],
        ['Winchester [3]','Phụ thuộc theo thời gian','Mạng thay đổi thế nào giữa các cửa sổ?'],
        ['Bakhtin [4]','Dự án Java Spring','Nút nào có vai trò cấu trúc trong mã nguồn?'],
        ['IE212','Trace và telemetry trong 12 giờ','Cấu trúc liên hệ thế nào với tải và giúp dự báo đến đâu trên máy đơn?']],[3,5,8])
    heading('6.2. Phương pháp và kiến trúc')
    table('Phương pháp kế thừa và phần mở rộng của IE212','Nguồn|Kế thừa|Mở rộng hoặc điều chỉnh',[
        ['Luo [1]','Đếm dịch vụ, phân tầng giao thức và so sánh phân phối bậc.','Khớp hợp lý rời rạc với cùng ngưỡng cắt. Phân tích độ nhạy khi bỏ nút lưu trữ.'],
        ['Huye [2]','Kiểm tra sự tồn tại của tiền tố và tính nhất quán đầu mút.','Cách ly nhóm mơ hồ tại Silver và so sánh các tập trace tại Gold.'],
        ['Winchester [3]','Phân biệt mạng gộp với quan hệ có hiệu lực theo thời gian.','Dựng biến từ quá khứ và kiểm tra phần sai số giảm thêm sau kiểm soát định danh.'],
        ['Bakhtin [4]','Đánh giá vị trí bằng độ đo trung tâm.','Chuyển từ quan hệ tĩnh sang cạnh thực thi có trọng số và ghép telemetry.']],[3,6,7])
    prose('Qua phân vùng CASPER, nhóm có thể giữ các quan sát cùng trace khi sắp xếp ngoài bộ nhớ. Điều này giải quyết rủi ro cắt trace do ranh giới tệp. Khi một nút cha vốn vắng trong dữ liệu công khai, bước sắp xếp không thể khôi phục nó. Vì vậy kiểm toán cấu trúc vẫn đi trước bước chiếu cạnh.',
          'Mã nguồn cho thấy những phụ thuộc có thể được thực thi. Dấu vết cho thấy phụ thuộc đã xuất hiện trong cửa sổ lấy mẫu. Cạnh hiếm hoặc thuộc nhánh xử lý lỗi có thể quan trọng trong sơ đồ tĩnh nhưng vắng trong mẫu. Ngược lại, trọng số của cạnh runtime mang thông tin tần suất mà một liên kết trong mã nguồn không trực tiếp cung cấp.',
          'Việc tách mạng mô tả và mạng dùng dự báo cũng thay đổi tiêu chuẩn đánh giá. Một chỉ số xếp hạng đúng những dịch vụ chịu tải lớn có thể ít giúp dự báo thay đổi trong cùng dịch vụ ở phút kế tiếp. Bậc kiểm soát định danh biến sự khác biệt này thành một so sánh thực nghiệm.')
    heading('6.3. Đối chiếu định lượng và định tính')
    prose('Với IE212 và Luo [1], các cặp tham số Burr XII lần lượt là c (3,9388 và 5,95), λ (3,7908 và 4,46), k (0,2782 và 0,17). IE212 xếp toàn bộ dịch vụ theo tải đến. Nhóm 5% đầu nhận 0,9275 tổng tải đến của đồ thị. Luo [1] nêu tỷ phần 0,95 khi xét các dịch vụ nổi bật theo bậc trong tập không trạng thái. Tiêu chí chọn dịch vụ và mẫu số khác nhau nên hai kết quả chỉ cho phép đối chiếu định tính về mức tập trung lời gọi.')
    complete=next(r for r in rows('rq1_sensitivity') if r[1]=='structurally_complete')
    depth=complete[6].split(';')[0].split('=')[1].replace('.',',')
    corr=next(r for r in rows('rq1_centrality_telemetry_correlation') if r[:2]==['pagerank','mean_mcr'])
    days,version=tex_numbers(124)[1:3]
    projects=tex_numbers(126)[2]
    table('Đánh giá theo phạm vi bằng chứng','Nguồn|Kết quả đối chiếu|Giới hạn suy rộng',[
        ['Luo [1]',f'Toàn tập có độ sâu trung bình 6,8027 và độ lệch chuẩn 3,1614. Sau lọc structurally_complete, trung bình {depth} tiến gần 4,27.','Độ lệch chuẩn sau lọc 0,8603 lệch xa 3,25. Không tập nào khớp cả hai moment của Luo.'],
        ['Huye [2]',f'{tex_numbers(243)[6]} trace thiếu cha. CASPER giữ trọn nhóm theo mã.','Tính đầy đủ của phân vùng không bảo đảm tính đầy đủ của cây.'],
        ['Winchester [3]',f'Trung bình ổn định qua các tập con của {rows("rq1_bronze_trace_profile")[0][0]} phân vùng.',f'Chưa kiểm tra biến động đa ngày như cửa sổ {days} ngày của v{version}.'],
        ['Bakhtin [4]',f'Đối chiếu độ đo trung tâm tĩnh. IE212 mở rộng bằng PageRank và telemetry. PageRank và lưu lượng có ρ = {corr[3].replace(".",",")} trên {corr[2]} dịch vụ.',f'Đồ thị động có trọng số khác đồ thị tĩnh của {projects} dự án Java Spring.']],[2.6,6.4,7],pad=4)
    heading('6.4. Ưu điểm và đánh đổi của Lakehouse đơn máy')
    prose('Parquet cho phép các công cụ đọc cùng dữ liệu và tái sử dụng đầu ra chuẩn hóa. Đổi lại, chuyển trạng thái ra đĩa làm thay đổi tài nguyên giới hạn. Với phép ghép, DuckDB nhanh hơn trong phiên theo quy mô nhưng cần nhiều đĩa tạm hơn PySpark. Với tổng hợp cạnh, DuckDB vừa nhanh vừa có RSS thấp. Lựa chọn theo loại truy vấn vì vậy có cơ sở hơn việc chọn một công cụ cho toàn bộ quy trình.')
    table('Công nghệ và hiệu năng của Hybrid Data Lakehouse trên máy đơn','Thành phần|Bằng chứng|Đánh đổi',[
        ['Iceberg REST và MinIO','Đọc lại 8 bảng telemetry trên mẫu 10 phút.','Chưa đo chi phí giao dịch khi vận hành toàn kỳ.'],
        ['Parquet ZSTD','Đầu vào chung trong 12 giờ.','Kiểm soát định dạng nhưng phụ thuộc trạng thái bộ đệm.'],
        ['DuckDB','Ghép trong 516,36 s trên toàn kỳ ở phiên quy mô.','Đĩa tạm đạt khoảng 15.497 MiB.'],
        ['PySpark','Cùng phép ghép mất 1.014,95 s.','Dùng ít đĩa tạm hơn. Chưa đo lợi ích phân tán.'],
        ['Pandas','Hoàn thành các tác vụ tại 10%.','Watchdog chặn các lượt vượt ngân sách.'],
        ['Trực quan hóa / Dashboard','Ứng dụng Streamlit 1.67.0 ngoại tuyến 4 tab đọc kết quả đã tổng hợp.','Tách khỏi phạm vi đo RQ3; không tự làm mới và không xuất tệp CSV.']],[3.4,6,6.6])
    prose('Nếu chỉ xét thời gian thực thi, có thể chọn DuckDB cho phép ghép trên máy thử nghiệm. Quyết định này phụ thuộc dung lượng đĩa khả dụng ở nơi đặt tệp tạm. Dung lượng danh nghĩa của ổ đĩa máy chủ chưa cho biết phần còn trống trong hệ thống tệp mà tiến trình thực sự dùng. Vì vậy cần kiểm tra cả nơi ghi trung gian và ngân sách bộ nhớ trước khi chuyển truy vấn sang một máy khác.',
          'Cùng một phép tổng hợp có thể có thời gian khởi tạo và thời gian xử lý rất khác nhau. Với một phiên tương tác thực hiện nhiều truy vấn liên tiếp, chi phí khởi tạo có thể được phân bổ cho cả phiên. Trong quy trình khởi chạy mới từng tác vụ, người sử dụng phải chờ cả hai thành phần. Tách thời gian khởi tạo trong bảng chi tiết cho phép đọc kết quả theo từng cách sử dụng.',
          'Kết quả cũng đặt giới hạn cho việc so sánh với nghiên cứu trước. Đơn vị quan sát của Luo [1] là lời gọi và dịch vụ trong hệ thống vận hành. Đơn vị đo hiệu năng ở đây là truy vấn phân tích trên bản sao dữ liệu. Rút ngắn thời gian ghép chỉ giúp nhóm phân tích nhận được kết quả sớm hơn. Muốn kết luận độ trễ dịch vụ đã giảm cần một can thiệp vào hệ thống phục vụ yêu cầu và một phép đo khác.')
    prose('Phép ghép toàn phần cho thấy vì sao cần giữ riêng từng phiên. Dữ liệu đầu vào và vùng ghi trung gian của Spark được đặt trên hệ thống tệp Linux khi khôi phục. Khi đọc từ một thiết bị khác hoặc thay đổi trạng thái bộ đệm, chi phí đọc và ghi có thể thay đổi dù kế hoạch truy vấn giống nhau. So sánh cùng phiên hạn chế việc ghép nhầm các điều kiện đo, song chưa tách được tác động của vị trí lưu trữ.',
          'Để đo riêng tác động này, có thể giữ nguyên dữ liệu, số lõi và cấu hình truy vấn, sau đó luân phiên vị trí lưu tệp. Cần kiểm tra số dòng và tổng kiểm trước khi so sánh thời gian. Nếu đầu ra khác nhau, chênh lệch tốc độ chưa phản ánh chi phí thực hiện cùng một phép tính.')
    heading('CHƯƠNG 7. KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN')
    heading('7.1. Kết quả đạt được theo câu hỏi nghiên cứu')
    prose('Về cấu trúc đồ thị, Burr XII phù hợp nhất trong 4 họ ứng viên theo AIC và KS trên miền cắt. Tham số c và k quy định hình dạng, λ quy định thang. PageRank với α = 0,85 dành phần lớn xác suất cho đường đi theo trọng số. Hệ số ρ Spearman cho thấy vị trí trung tâm cao đi kèm tải lớn, trong khi chiều liên hệ với độ trễ trung bình phụ thuộc từng độ đo: PageRank (ρ = −0,0926) và bậc vào (ρ = −0,1173) có tương quan âm yếu, bậc ra (ρ = +0,1209) và K-core (ρ = +0,1109) có tương quan dương yếu, còn độ trung gian xấp xỉ không có ý nghĩa sau hiệu chỉnh Holm (p_Holm = 0,4889).',
          'Về dự báo độ trễ, RQ2 cho kết quả thực nghiệm âm tính có giá trị. LightGBM A tốt nhất về MAE gộp (4,3230 ms). Lịch sử nội tại đã đủ mạnh để A_id, B, B_dynamic và C đều không giảm MAE so với A. Kết quả này giới hạn ở các cấu hình đã thử. Cảnh báo P95 kém hơn đoán ngẫu nhiên theo tỷ lệ dương nền 9,81%.',
          'Trong Ridge, α = 100 là mức phạt hệ số ở biên trên của lưới. Tương quan hạng song phân r tóm tắt hướng thay đổi theo hạng từng dịch vụ nên cần đọc cùng chênh lệch gộp để nhận ra ngoại lai.',
          'Về hiệu năng công cụ, ở 4 lõi trên toàn bộ đầu vào, DuckDB ghép nhanh hơn Spark 1,18–1,97 lần tùy phiên. Lợi thế thời gian đi kèm nhu cầu đĩa tạm khoảng 15.497 MiB ở phiên quy mô. Hai tỷ số là hai quan sát theo phiên, không phải khoảng tin cậy.')
    heading('7.2. Hạn chế và đe dọa hiệu lực')
    prose('Phạm vi đo độ trễ giới hạn ở RPC phía cung cấp. Lọc thời lượng âm của hàng đợi và loại các chỉ số HTTP nghi vấn tránh trộn ngữ nghĩa giữa các kênh. Tương quan trung tâm mạng với telemetry vẫn chịu ảnh hưởng của việc chỉ quan sát các dịch vụ có thể ghép nối.',648)
    heading('7.2.1. Hiệu lực nội tại và giới hạn đo lường')
    validity=clean(T[646]).replace(' tại Mục III-C','')
    prose(validity.split('Trong RQ2,')[0]+'Trong RQ2, nhóm khớp mô hình trên Train, dùng Validation để chọn cấu hình và dừng sớm (early stopping), rồi đánh giá trên Test. '+
          'Các thống kê ở A_id và B_dynamic được tính trên toàn bộ Train sau khởi động. Do đó, đặc trưng của một phút Train có thể chứa thông tin từ các phút Train sau đó.','Biến tiến độ cửa sổ dùng mốc cuối của toàn kỳ quan sát, kể cả phần kiểm thử. Cách chuẩn hóa này giả định biết trước thời lượng. Khi triển khai trực tuyến, cần cố định thời lượng trước khi dự báo hoặc dùng thời gian đã trôi qua và huấn luyện lại. Việc sử dụng mốc cuối chưa chứng minh có rò rỉ nhãn.', 'Chu kỳ đo đĩa tạm là 25 ms ở 39 cấu hình ban đầu và 500 ms ở 12 cấu hình Spark khôi phục. Phép ghép DuckDB khôi phục ở 1 lõi thiếu thông tin chu kỳ. Khoảng đo dài có thể bỏ sót đỉnh ngắn dù RSS luôn được lấy mẫu mỗi 25 ms.')
    prose('Kiến trúc Hybrid Data Lakehouse mới nghiệm thu quản trị trên 10 phút, còn xử lý 12 giờ dùng Parquet trực tiếp. Với A_id, thống kê đích toàn Train gây rò rỉ mục tiêu nội bộ Train (target leakage). Việc tuning riêng từng bậc và thiếu kiểm định cặp LightGBM A với MA-5m giới hạn kết luận về ưu thế mô hình. Ridge chỉ thử α ≤ 100. Khi đánh giá trên validation và dự báo, mô hình chặn giá trị log trong [−20, 20] trước expm1 rồi đưa độ trễ âm về không. Trần exp(20) − 1 bảo vệ phép tính nhưng vẫn cho phép ngoại lai rất lớn. Biến window_progress giả định biết trước biên cửa sổ.')
    heading('7.3. Hướng phát triển tương lai')
    prose('Dùng cửa sổ mở rộng trong Train để tính A_id cho mỗi khối từ các khối trước, loại nhãn của chính dòng dự báo. Ở mỗi điểm chia, cần dựng lại từ điển dịch vụ, ngưỡng tăng đột biến và thống kê tiên nghiệm chỉ bằng lịch sử khả dụng. Báo cáo riêng dịch vụ mới sẽ cho biết mức phụ thuộc của mô hình vào danh tính đã gặp.',
          'Kiểm chuẩn tiếp theo cần đồng nhất chu kỳ đo đĩa, luân phiên thứ tự công cụ và ghi trạng thái bộ nhớ đệm, lưu lượng đĩa cùng RSS để tách chi phí truy vấn khỏi nhiễu giữa các phiên.')
    prose('Cần mở rộng sang nhiều cửa sổ và mức lấy mẫu để kiểm tra độ ổn định khi thay đổi độ phủ. So sánh từng bậc với cùng cấu hình, thêm kiểm định với MA-5m và baseline P95. Với Ridge, chọn ngưỡng chặn log trên validation và mở rộng lưới phạt. Thay window_progress bằng thời gian đã trôi qua. Chạy cùng truy vấn qua Iceberg và Parquet trên toàn kỳ rồi kiểm tra đọc phiên bản cũ, đổi lược đồ và giao dịch đồng thời.')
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
    refs.extend([
        'L. Page, S. Brin, R. Motwani, and T. Winograd, “The PageRank Citation Ranking: Bringing Order to the Web,” Stanford InfoLab, Tech. Rep. 1999-66, Nov. 1999.',
        'S. B. Seidman, “Network structure and minimum degree,” Social Networks, vol. 5, no. 3, pp. 269–287, 1983.',
        'F. Wilcoxon, “Individual Comparisons by Ranking Methods,” Biometrics Bulletin, vol. 1, no. 6, pp. 80–83, 1945.',
        'H. Akaike, “A New Look at the Statistical Model Identification,” IEEE Trans. Automatic Control, vol. AC-19, no. 6, pp. 716–723, Dec. 1974.',
        'F. J. Massey Jr., “The Kolmogorov-Smirnov Test for Goodness of Fit,” Journal of the American Statistical Association, vol. 46, no. 253, pp. 68–78, 1951.',
        'A. Clauset, C. R. Shalizi, and M. E. J. Newman, “Power-Law Distributions in Empirical Data,” SIAM Review, vol. 51, no. 4, pp. 661–703, 2009.',
        'Apache Software Foundation, “Apache Parquet Format and Apache Iceberg Table Format Specifications,” Official Technical Documentation. [Online]. Available: https://parquet.apache.org/docs/ and https://iceberg.apache.org/spec/.'])
    for j,s in enumerate(refs,1):
        f=para(f'[{j}] {s}',align=0).paragraph_format
        f.keep_together=True
        f.left_indent=Cm(1)
        f.first_line_indent=Cm(-1)


    heading('PHỤ LỤC A. BẢNG KẾT QUẢ CHI TIẾT')
    correlations(True)
    prose('Mỗi dòng tương ứng một cấu hình quy mô. Thời gian tính bằng giây, bộ nhớ và đĩa bằng MiB. Trong 52 cấu hình của cả hai phiên có 45 cấu hình đạt. Phiên quy mô gồm 36 cấu hình, kể cả các lượt OOM. Phiên lõi được trình bày riêng trong Chương 5.')
    benchmark_table(False)
    prose('Để đối chiếu với bảng tóm tắt, chọn đúng tác vụ rồi đọc trung vị tại cùng tỷ lệ đầu vào. Với Pandas, NA ở cột đĩa tạm biểu thị thiếu phép đo. RSS của lượt bị ngắt vẫn là quan sát hữu ích về ngưỡng dừng. Không gán thời gian bằng không cho các lượt đó khi tính tỷ số tốc độ.')
    heading('PHỤ LỤC B. TRÌNH TỰ TÁI LẬP')
    prose('Kho mã nguồn công khai tại https://github.com/tvyyyy/ie212-microservices. Chạy các bước từ thư mục gốc của kho để giữ nguyên đường dẫn tương đối.',
          'Cấu hình tập trung trong configs/. Dùng data.yaml để chọn cửa sổ và phân vùng, lakehouse.yaml để chỉ định lưu trữ, features.yaml để đặt lịch sử, experiments.yaml để thiết lập mô hình và benchmarks.yaml để giới hạn tài nguyên. Giữ seed = 1217 khi so sánh với báo cáo.',
          'Kiểm tra dung lượng trống và thiết lập môi trường theo README. Nghiệm thu mẫu bằng cách đọc lại các bảng Silver qua Iceberg REST trên MinIO. Kiểm tra mã băm tệp và nhịp đo trước khi chuyển sang toàn kỳ.',
          'Trong Docker Linux, dùng run_bronze.py với --stream-full-oss và --include-local-casper để kết hợp telemetry OSS với CASPER cục bộ. Giữ báo cáo mẫu Iceberg, chạy run_silver.py --mode calls rồi run_gold.py từ Bronze và Silver. Kiểm tra khóa và biên thời gian trước khi dựng đồ thị và huấn luyện. Script run_full_12h.sh xử lý thêm Silver telemetry và chạy kiểm chuẩn mới nên không tái tạo phiên đã công bố.',
          'Khi dựng lại dự báo, giữ nguyên biên phân chia thời gian, loại giai đoạn khởi động rồi kiểm tra các khóa Test giữa các mô hình. Đối chiếu số dòng và tổng kiểm truy vấn trước khi so sánh thời gian trong từng phiên.',
          'Để tái lập RQ3, cần bộ khởi chạy và hướng dẫn khôi phục đi kèm ngoài kho công khai, bản gốc và checkpoint trong artifacts/rq3-resume-14400/ cùng thư mục _subsets_resume_cache/ chứa Parquet telemetry ở 10%, 25% và 50%. Nếu thiếu các đầu vào này, chỉ có thể thực hiện một phiên mới.',
          'Theo mục RQ3 staged recovery trong README, kiểm tra dung lượng và cache, chạy -Plan rồi -SmokeTest với -StageNativeInputs. Xác nhận đầu vào và shuffle trên hệ thống tệp Linux cho cả năm phép ghép Spark toàn phần. Dùng -RerunAgg01Native để tiếp tục từ checkpoint, ghép 13 cấu hình khôi phục với 39 cấu hình giữ lại. Kiểm tra mã phiên công bố, số dòng và cả hai tổng kiểm trước khi dùng kết quả.',
          'Sau khi có các bảng kết quả, dùng streamlit run dashboard/app.py để xem giao diện. Trong môi trường có Microsoft Word, chạy python scripts/build_word_report.py để tạo hai bản báo cáo và tự động kiểm toán.')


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
            if title in ("MỤC LỤC","DANH MỤC BẢNG"):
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
            footer=page.get_text(clip=pymupdf.Rect(400,790,595,842)).strip()
            m=re.fullmatch(r'(\d+)',footer)
            if m:
                for label in links:
                    if label in s:
                        result.setdefault(label,m[1])
        print(len(pdf),'pages, missing',links.keys()-result.keys(),flush=True)
        return result


def build():
    import win32com.client
    links=compose()
    word=win32com.client.DispatchEx('Word.Application')
    try:
        word.Visible=False
        word.DisplayAlerts=0
        with tempfile.TemporaryDirectory() as tmp:
            first_count=None
            for path in [Path(tmp)/OUT.name,OUT]:
                doc.save(path)
                pdf=path.with_suffix('.pdf')
                handle=word.Documents.Open(os.path.abspath(path),ReadOnly=True,AddToRecentFiles=False)
                try:
                    handle.ExportAsFixedFormat(os.path.abspath(pdf),17)
                finally:
                    handle.Close(False)
                found=pages(pdf,links)
                if links.keys()!=found.keys():
                    raise RuntimeError(f'Missing page targets: {links.keys()-found.keys()}')
                with pymupdf.open(pdf) as rendered:
                    page_count=len(rendered)
                if path==OUT:
                    if page_count!=first_count:
                        raise RuntimeError(f"Page count changed: {first_count} -> {page_count}")
                    mismatched=[k for k,run in links.items() if run.text!='\t'+found.get(k,'')]
                    if mismatched:
                        raise RuntimeError(f'TOC/LOT/LOF page mismatch on final pass: {mismatched[:5]}')
                else:
                    first_count=page_count
                    for k,run in links.items():
                        run.text='\t'+found[k]
    finally:
        word.Quit()
    audit_run=subprocess.run([os.sys.executable,str(ROOT/'scripts/audit_word_report.py'),str(OUT.with_suffix('.pdf'))])
    if audit_run.returncode!=0:
        raise SystemExit(audit_run.returncode)


if __name__=='__main__':
    build()
