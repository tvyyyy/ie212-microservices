"""Independent PDF, CSV and JSON checks. Exit nonzero on any discrepancy."""
import hashlib, csv, io, json, re, subprocess, sys
from docx.oxml.ns import qn
from pathlib import Path
import pymupdf
from docx import Document
from docx.table import Table
from PIL import Image, ImageChops, ImageStat

ROOT=Path(__file__).resolve().parents[1]
RAW=ROOT/'artifacts/full12h'
if not RAW.exists():
    RAW=Path(subprocess.check_output(['git','rev-parse','--path-format=absolute','--git-common-dir'],cwd=ROOT,text=True).strip()).parent/'artifacts/full12h'


def source(name):
    return json.loads(next(RAW.glob('*/'+name+'.json')).read_bytes())


def records(name):
    with (ROOT/'reports/tables'/(name+'.csv')).open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def compact(s):
    return re.sub(r'\s+','',s).replace('−','-')


errors=[]
checked=0


def check(ok,message):
    global checked
    checked+=1
    if not ok:
        errors.append(message)


def layout(pdf):
    pages=[' '.join(p.get_text().split()) for p in pdf]
    check(36<=len(pdf)<=48,'page count')
    for s in ['TS. Hà Minh Tân','IE212.R12','Khoa Khoa học và Kỹ thuật Thông tin','Trần Ngọc Gia Huy','24520703','Nguyễn Thúy Vy','24522071','Tp. Hồ Chí Minh, 12/2026','BÁO CÁO ĐỒ ÁN CUỐI KỲ']:
        check(s.upper() in pages[0].upper(),s)
    header='IE212 - CÔNG NGHỆ DỮ LIỆU LỚN'
    for s in ['Error!','No table of','Undefined','T06','T10','T14','T16','T36','T39','T45a','T45b','T45c','full_12h_production','ThS. Hà Minh Tân','Khoa Hệ thống Thông tin',r'C:\Users',r'd:\DoAn','417M','417 triệu','scripts/','src/ie212/','artifacts/full12h/','\\']:
        check(compact(s).lower() not in compact(' '.join(pages)).lower(),'forbidden '+s)
    footer=re.compile(r'(\d+)\s*\|\s*Page')
    start=next(i for i,s in enumerate(pages) if footer.search(s))
    for i,s in enumerate(pages):
        check((header in s)==(i>0),f'header {i+1}')
        check(footer.findall(s)==([] if i<start else [str(i-start+1)]),f'footer {i+1}')
        page=pdf[i]
        check(abs(page.rect.width-595)<1 and abs(page.rect.height-842)<1,f'A4 {i+1}')
        spans=[span for block in page.get_text('dict',flags=0)['blocks']
               for line in block.get('lines',[]) for span in line['spans'] if span['text'].strip()]
        check(all('TimesNewRoman' in x['font'] for x in spans),f'font {i+1}')
    front=' '.join(pages[:start]).replace(header,'')
    body=pages[start:]
    check('CHƯƠNG 1.' in body[0],'body start')
    main=' '.join(body)
    refs=main.split('TÀI LIỆU THAM KHẢO')[-1]
    check(re.findall(r'\[(\d+)\]',refs)==[str(i) for i in range(1,14)],'bibliography')
    for i in range(1,14):
        check(f'[{i}]' in main.split('TÀI LIỆU THAM KHẢO')[0],f'citation {i}')
    indexes=['DANH MỤC BẢNG','DANH MỤC HÌNH ẢNH','MỤC LỤC']
    targets={}
    for n,key in enumerate(indexes):
        part=front.split(key)[1]
        if n<2:
            part=part.split(indexes[n+1])[0]
        for label,num in re.findall(r'(.*?)\s*\.{2,}\s*(\d+)',part):
            label=' '.join(label.split())
            check(label.startswith(('Bảng ','Hình ',('CHƯƠNG ','TÀI LIỆU',*'1234567'))[n]),'wrong list '+label)
            actual=next((i for i,s in enumerate(body,1) if label in s),None)
            check(actual==int(num),f'{label}: {num} vs {actual}')
            check(label not in targets,'duplicate '+label)
            targets[label]=actual
    for key,total in [('CHƯƠNG ',7),('Bảng ',22),('Hình ',15),('TÀI LIỆU THAM KHẢO',1)]:
        check(sum(k.startswith(key) for k in targets)==total,key)
    for c,count in enumerate([5,2,5,5,6,4,3],1):
        for j in range(count+1):
            prefix=f'{c}.{j}. ' if j else f'CHƯƠNG {c}. '
            check(sum(k.startswith(prefix) for k in targets)==1,prefix)
    doc=Document(ROOT/'docs/IE212_Bao_cao_do_an.docx')
    headings=[p.text for p in doc.paragraphs if p.style.name.startswith('Heading ')]
    check([k for k in targets if not k.startswith(('Bảng ','Hình '))]==headings,'DOCX heading order and coverage')
    check(sum(p.style.name=='Heading 3' for p in doc.paragraphs)==14,'Heading 3 count')
    print(len(pdf),'pages,',start,'front,',len(targets),'index entries')
    screen=Image.open(ROOT/'docs/assets/streamlit_dashboard_demo.png').convert('RGB')
    expected=screen.crop((380,100,screen.width,screen.height))
    page=pdf[start+targets['Hình 5.14. Giao diện trình diễn kết quả từ dữ liệu đã tính']-1]
    images=page.get_images()
    check(len(images)==1,'dashboard image count')
    pix=pymupdf.Pixmap(pdf,images[0][0])
    img=Image.frombytes('RGB',(pix.width,pix.height),pix.samples)
    check(abs(img.width/img.height-expected.width/expected.height)<.003 and
          max(ImageStat.Stat(ImageChops.difference(img,expected.resize(img.size))).mean)<3,'dashboard crop')
    figures(pdf,doc,start,targets)
    return footer.sub('',main.replace(header,''))


def figures(pdf,doc,start,targets):
    # Approved RGB rasters include Vietnamese titles, axes and all feature labels.
    # Compare decoded pixels, since Word may repack PNGs as Flate streams.
    approved={
        'luo_fig3a':('5.1','cd18a4dc33b2250df2fa8882c32bb595b35f20a3bc466dbfeb1ded84711b4445'),
        'luo_fig3b':('5.2','15830f16cf42ba68ef430a717ce42d86ff5d8e6f69696dc244247905a31905fe'),
        'luo_fig4':('5.4','66856773800fbdbdc784d5a6190e5192dc437a433bbdcc297710c794ba68c74e'),
        'rq2_feature':('5.10','52201790bc4b70efd827635bee6baaeed1570c62028b5a42bb720dc83fa81e33')}
    all_sources={
        '4.1': ROOT/'reports/figures/pipeline.png',
        '5.1': ROOT/'docs/assets/figures_vi/luo_fig3a_callgraph_size_burr_fit.png',
        '5.2': ROOT/'docs/assets/figures_vi/luo_fig3b_callgraph_depth_cdf.png',
        '5.3': ROOT/'reports/figures/luo_fig8b_comm_breakdown.png',
        '5.4': ROOT/'docs/assets/figures_vi/luo_fig4_degree_4curves.png',
        '5.5': ROOT/'reports/figures/rq1_pareto_and_convergence.png',
        '5.6': ROOT/'reports/figures/rq1_centrality_vs_latency_load.png',
        '5.7': ROOT/'reports/figures/rq2_ablation_mae_bar.png',
        '5.8': ROOT/'reports/figures/rq2_spike_regime_comparison.png',
        '5.9': ROOT/'reports/figures/rq2_ablation_ci_and_trajectory.png',
        '5.10': ROOT/'docs/assets/figures_vi/rq2_feature_importance_top15.png',
        '5.11': ROOT/'reports/figures/rq3_latency_by_fraction.png',
        '5.12': ROOT/'reports/figures/rq3_peak_rss_by_fraction.png',
        '5.13': ROOT/'reports/figures/rq3_core_scaling_speedup.png',
        '5.14': ROOT/'docs/assets/streamlit_dashboard_demo.png',
    }
    def digest(image):
        return hashlib.sha256(image.convert('RGB').tobytes()).hexdigest()
    paragraphs=doc.paragraphs
    copies=list((ROOT/'docs/assets/figures_vi').glob('*.png'))
    check(len(copies)==4,'localized figures')
    for path in copies:
        orig=Image.open(ROOT/'reports/figures'/path.name)
        img=Image.open(path)
        box=(196,40,img.width,633) if path.name.startswith('rq2') else (40,40,img.width,566)
        check(img.size==orig.size and img.crop(box).tobytes()==orig.crop(box).tobytes(),path.name)
        num,expected=next(v for k,v in approved.items() if path.name.startswith(k))
        check(digest(img)==expected,'Vietnamese labels '+num)
        check(digest(orig)!=expected,'English image mutation '+num)
    # Verify ALL 15 embedded figures in both DOCX and PDF against source rasters.
    for num,src_path in all_sources.items():
        label=next((k for k in targets if k.startswith('Hình '+num+'. ')),None)
        check(label is not None,'missing figure target '+num)
        if label is None:
            continue
        i=next(i for i,p in enumerate(paragraphs) if p.text==label)
        refs=paragraphs[i-1]._p.xpath('.//a:blip')
        blobs=[doc.part.related_parts[r.get(qn('r:embed'))].blob for r in refs]
        check(len(blobs)==1,'DOCX image count '+num)
        src_img=Image.open(src_path).convert('RGB')
        if num=='5.14':
            src_img=src_img.crop((380,100,src_img.width,src_img.height))
        if blobs:
            d_img=Image.open(io.BytesIO(blobs[0])).convert('RGB')
            check(d_img.width>=200 and d_img.height>=100,'DOCX image min size '+num)
            check(abs(d_img.width/d_img.height-src_img.width/src_img.height)<.005 and
                  max(ImageStat.Stat(ImageChops.difference(d_img,src_img.resize(d_img.size))).mean)<3,'DOCX image match '+num)
        page=pdf[start+targets[label]-1]
        caption=page.search_for('Hình '+num+'. ')[0]
        above=[x for x in page.get_image_info(xrefs=True) if x['bbox'][3]<=caption.y0+4]
        check(len(above)>=1,'PDF image missing '+num)
        if above:
            ref=max(above,key=lambda x:x['bbox'][3])['xref']
            pix=pymupdf.Pixmap(pdf,ref)
            if pix.n-pix.alpha>=4:
                pix=pymupdf.Pixmap(pymupdf.csRGB,pix)
            p_img=Image.frombytes('RGB',(pix.width,pix.height),pix.samples)
            check(p_img.width>=200 and p_img.height>=100,'PDF image min size '+num)
            check(abs(p_img.width/p_img.height-src_img.width/src_img.height)<.005 and
                  max(ImageStat.Stat(ImageChops.difference(p_img,src_img.resize(p_img.size))).mean)<3,'PDF image match '+num)
            for k,(vnum,vhash) in approved.items():
                if vnum==num:
                    check(hashlib.sha256(p_img.tobytes()).hexdigest()==vhash,'PDF exact localized hash '+num)


def structure():
    """Linearize the Word body in reading order, preserving cell and paragraph identities."""
    d=Document(ROOT/'docs/IE212_Bao_cao_do_an.docx')
    chunks=[]
    tables={}
    paragraphs=[]
    section=None
    for item in d.iter_inner_content():
        if isinstance(item,Table):
            if section is None:
                continue
            key=paragraphs[-1].split()[1].rstrip('.')
            rows=[[cell.text.strip() for cell in row.cells] for row in item.rows]
            tables[key]=rows[1:]
            for i,row in enumerate(rows):
                for j,value in enumerate(row):
                    chunks.append((f'{key} row {i} col {j+1}',compact(value)))
        else:
            if item.style.name.startswith('Heading '):
                section=item.text
            if section:
                paragraphs.append(item.text)
                chunks.append((section+' / '+item.text[:35],compact(item.text)))
    return chunks,tables,paragraphs


def discrepancy(flat,chunks):
    offset=0
    for key,value in chunks:
        if not flat.startswith(value,offset):
            return key+' expected '+value[:65]+' got '+flat[offset:offset+65]
        offset+=len(value)
    if offset!=len(flat):
        return 'extra PDF content'


# Full IEEE entries, including authors, proceedings, page ranges and identifiers.
REFERENCE_DIGESTS=[
    '705350618f4e4025fb815b9884230193ad852a8a149fe6437abf79bb6f680e04',
    'fe2ee7378621e88998d04c1044ff4f51cdb083a36f1a80ea523634ac4f9003af',
    '55ad93711fe9d01ecc70e1420fc6c492222523575d197a129621865df5cc43aa',
    '497169888d8726d0bf33941e479553b0be7043f8960d5119ae703d0c5518155b',
    'd52b36751633e04dedcb0fdc5c9f39b7b669e7210c444d7a2d519fe90d9e2774',
    'c49516b25ead0f7e17a9efef3e23cb47a262590277467f1727887f7dfc096e74',
    'ef437c318a6d3f5c6681086dee40a360eaeda4a91286863675c863ecf3fd12fd',
    'c3300e4867505fc67d2126e1ac0aa6d3075827bc4d08cee3605c409393f275a6',
    '7c88b13a6ba7587225a821abdff5dcb532e207f15beed7c3aecac50e30c40527',
    'bbcf805fc0a49efc181b35c2554775c907e039c61bf779aba8d6e5db0a2f27c3',
    '7d7d96ca361a680f0e121cf7a074d0e163e2c9ca8626e38429a8193f51d9068d',
    '93728041d1f55e4720b59061a601f7509310833aca76abd1fbcd0c9a8fb2ff3b',
    'cff2384cc9fe7a99f0755090e262d378b99020d21e9da7c212dacb82f3ddda4c',
]


def plain_tex(text):
    """Independent transcription of source passages, retaining signs and units."""
    citations={'luo2021':'[1]','huye2024':'[2]','winchester2025':'[3]','bakhtin2025':'[4]'}
    text=re.sub(r'\\cite\{([^}]+)\}',lambda m:', '.join(citations[x] for x in m[1].split(',')),text)
    text=re.sub(r'\\href\{[^}]*\}', '',text)
    text=re.sub(r'\\(?:item|textbf|textit|mathrm|mathit|texttt|text)(?![a-z])','',text)
    for key,val in [(r'\widetilde{t}_{{exec}}','T'),(r'\hat{z}','ẑ'),('L_1','L₁'),
                    ('^{-6}','⁻⁶'),('^{20}','²⁰'),(r'\,','.'),(r'\;',' '),
                    ('---','—'),('--','–'),('~',' '),(chr(96)*2,'“'),("''",'”')]:
        text=text.replace(key,val)
    symbols={'to':'→','ge':'≥','le':'≤','times':'×','approx':'≈','pm':'±','rho':'ρ',
             'alpha':'α','lambda':'λ','Delta':'Δ','mu':'μ','sigma':'σ','lfloor':'floor(',
             'rfloor':')','dots':'…','infty':'∞','cdot':'·','sum':'Σ','mid':'|','in':'thuộc'}
    text=re.sub(r'\\([a-zA-Z]+)',lambda m:symbols.get(m[1],m[1]),text)
    return re.sub(r'[{}$\\]','',text).strip()


def validate_prose(paragraphs,tables):
    tex=['']+(ROOT/'docs/main.tex').read_text('utf8').splitlines()
    def nums(text):
        return re.findall(r'[+-]?\d+(?:[.,]\d+)*(?:[eE][+-]?\d+)?',text.replace('{,}',',').replace('−','-').replace('--','–'))
    def paragraph(prefix):
        lines=[x for x in paragraphs if x.startswith(prefix)]
        check(len(lines)==1,prefix)
        return lines[0] if lines else ''
    def expect(prefix,values):
        actual=nums(paragraph(prefix))
        check(actual==values,f'{prefix}: {actual} vs {values}')

    passages={i:plain_tex(tex[i]) for i in [
        96,98,100,102,103,104,107,120,122,124,126,152,153,154,155,177,178,179,
        241,243,260,268,272,273,274,275,276,289,291,292,295,302,317,371,432,
        438,514,527,529,642,646,648,657,658,659,662]}
    for i,end in [(107,'Bốn đóng góp'),(126,' Do đó'),(241,' Sau khi'),(317,' Bảng'),
                  (371,' Như trình'),(527,' Kết quả chi tiết')]:
        passages[i]=passages[i].split(end)[0].strip()
    for i,start in [(268,'Hệ thống'),(302,'Ở tầng')]:
        passages[i]=passages[i][passages[i].index(start):]
    passages[317]=passages[317].replace('K_0.99 = ','')
    passages[646]=passages[646].replace(' tại Mục III-C','')
    for i,expected in passages.items():
        actual=paragraph(expected[:20])
        if compact(actual)!=compact(expected):
            a0,b0=compact(actual),compact(expected)
            pos=next((j for j,(x,y) in enumerate(zip(a0,b0)) if x!=y),min(len(a0),len(b0)))
            check(False,f'TeX {i}: {a0[pos:pos+50]} vs {b0[pos:pos+50]}')
        else:
            check(True,str(i))
    check(len(tables['2.1'])==5,'2.1 row count')
    for i,row in enumerate(tables['2.1'],136):
        check(row==[plain_tex(x) for x in tex[i].rstrip(' \\').split('&')],f'2.1 TeX {i}')

    for i,digest in enumerate(REFERENCE_DIGESTS,1):
        check(hashlib.sha256(paragraph(f'[{i}] ').encode()).hexdigest()==digest,f'IEEE [{i}] metadata')
    gate=(ROOT/'reports/data_quality/stage_gate_t45a.md').read_text('utf8')
    check('**Status: PASS**' in gate,'anti-leakage gate')
    names='target_label_integrity alignment_and_unique_grid call_dedup_and_mq_semantics chronological_split_boundaries train_only_warmup_isolation forbidden_issue119_expressions'
    for key in names.split():
        lines=[x for x in gate.splitlines() if x.startswith('| '+chr(96)+key+chr(96))]
        check(len(lines)==1 and [x.strip(' '+chr(96)) for x in lines[0].split('|')[2:4]]==['PASS','0'],key)
    inventory=json.loads((ROOT/'artifacts/manifest/bronze_manifest.json').read_bytes())['entries'].values()
    oss=[r for r in inventory if r['dataset'].startswith('oss_')]
    size=format(sum(r['source_size_bytes'] for r in oss)/2**30,'.2f').replace('.',',')
    check(len(oss)==38 and size=='35,89' and len(inventory)-len(oss)==200,'OSS inventory')
    check(f'{len(oss)} tệp telemetry OSS ({size} GiB nén, 721 mốc phút)' in paragraph('Cửa sổ 12 giờ'),'telemetry scope')
    expect('Cửa sổ 12 giờ',[*nums(tex[648])[:1],nums(tex[241])[4].rsplit('.',1)[0],str(len(oss)),size,nums(tex[648])[1],*nums(tex[169])[-3:],'1','2'])
    expect('MSRTQps chứa',[nums(tex[168])[-1]])
    check(nums(tex[168])[-1]+' dòng.' in paragraph('MSRTQps chứa'),'MSRTQps units')
    expect('Với mỗi dịch vụ tại phút',['1',nums(tex[268])[1]])
    expect('Ngưỡng đột biến được xác định',[nums(tex[473])[-1]])
    check('khối '+nums(tex[508])[1]+' phút ' in paragraph('Ngưỡng đột biến'),'Ngưỡng đột biến block units')
    expect('Sau khởi động, nhóm chọn',nums(tex[286])[2:])
    check('biết trước thời lượng' in paragraph('Biến tiến độ cửa sổ'),'window assumption')
    for line,prefix in [(432,'Phễu lọc Common'),(438,'Phân kỳ ngoại suy'),(514,'Ở nhánh mở rộng'),(529,'Giới hạn bộ nhớ của Pandas'),(642,'Các tham số thực nghiệm'),(657,'Về cấu trúc đồ thị'),(659,'Về hiệu năng công cụ')]:
        expect(prefix,nums(tex[line]))
    expect('Về dự báo độ trễ',nums(tex[658].replace('L_1','L₁')))
    for i,level in enumerate(['A','A_id','B','B_dynamic','C'],272):
        expect('Bậc '+level+' (',nums(tex[i]))
    expect('Hệ thống dựng lưới',nums(tex[268].split('Hệ thống')[1]))
    expect('Cổng đối soát tương đương',nums(tex[527].split(' Kết quả chi tiết')[0]))
    expect('Ở tầng quan sát',nums(tex[302].split('Ở tầng')[1]))
    expect('Khớp phân phối kích thước',[n for n in nums(tex[317].split(' Bảng')[0]) if n!='0.99'])
    expect('Tập trung tải Pareto',nums(tex[371])[:14]+['1','3'])
    a,b=nums(tex[241]),nums(tex[243])
    expect('Trong các nhóm mơ hồ',a[14:18])
    expect('Khi kiểm tra tính toàn vẹn',b[:-1]+['1'])
    quality=[
        ('Dữ liệu CASPER',a[1],a[2]),('Trùng toàn bộ',a[5]),('Ứng viên',a[6]),
        ('Chính tắc',a[7],a[8]),('Ghép thành công',a[9]),('Khôi phục đầu mút',a[10]),
        ('Mơ hồ',a[12],a[11]),('Sentinel',a[19],a[18]),('Tự gọi',a[21],a[20]),
        ('Thời lượng lỗi',a[23],a[22]),('Liên thông từ gốc',b[2],b[3]),
        ('Chưa hoàn chỉnh',b[4],b[5]),('Không còn lời gọi',b[10]),('Còn lời gọi',b[11])]
    units=['Dòng nguồn trên {} phân vùng','Bản sao được loại','Nhóm theo traceid và rpcid',
           'Lời gọi, phủ {}% nhóm','Lời gọi có cặp hai phía','Lời gọi có đối ứng rõ ràng',
           'Nhóm, gồm {} dòng',*(['Lời gọi, {}%']*3),*(['Trace, {}%']*2),
           'Trace bị loại khỏi Gold','Trace được mô tả tại Gold']
    for row,(label,value,*extra),unit in zip(tables['5.1'],quality,units,strict=True):
        check(row==[label,value,unit.format(*extra)],'5.1 '+label)
    def localized(value):
        return format(int(value),',').replace(',','.')
    # Require units and signs at each occurrence, including repeated narrative results.
    minimum,coverage,train,q,evaluation,alert=nums(tex[286])[2:]
    metrics=records('rq2_metrics_summary')
    moving=min((r for r in metrics if r['model_name'].startswith('moving_average')),
               key=lambda r:float(r['pooled_rmse']))
    minutes=nums(moving['model_name'])[0]
    expect('LGB chỉ Global',[minutes])
    expect('Độ trễ hiện tại và trung bình',['5',nums(tex[512])[-1]])
    expect('Nhóm đo số lời gọi',['1',nums(tex[317])[5]])
    expect('Với ô đầu tiên',['0','0,5'])
    expect('Tập sạch rỗng',[records('rq1_sensitivity')[4]['count_primary']])
    expect('Dashboard tổ chức',['4','1','2','3'])
    shares=re.findall(r'\d+\.\d+%',records('luo_2021_comparison')[-1]['ie212_observed'])
    pct=[v.replace('.',',') for v in shares]
    check(paragraph('Cột biểu diễn tỷ trọng')==(
        f'Cột biểu diễn tỷ trọng riêng, còn đường nối điểm cộng dồn các tầng. Ở độ sâu 1, HTTP chiếm {pct[0]}. '
        f'Từ tầng 2 trở đi, cơ cấu gồm IP(S2M) {pct[3]}, RPC {pct[5]}, HTTP {pct[2]}, IP(S2D) {pct[1]}, '
        f'MQ {pct[4]} và IP(S²) {pct[6]}. Tỷ trọng lời gọi không cho biết tỷ trọng thời gian chờ.'),'protocol shares')
    for prefix,required in [
        ('Cửa sổ 12 giờ',[nums(tex[241])[4].rsplit('.',1)[0]+' giây',nums(tex[169])[-2]+' phân vùng']),
        ('Với mỗi dịch vụ tại phút',[nums(tex[268])[1]+'%.']),
        ('Sau khởi động, nhóm chọn',[minimum+' lời gọi/phút',coverage+'% số phút train đạt '+train+' lời gọi.',
            'P'+q+' cũng phải có ít nhất '+evaluation+' lời gọi RPC','phân vị '+alert+'%']),
        ('Trong các nhóm mơ hồ',[n+' nhóm' for n in a[14:18]]),
        ('Thứ hạng theo MAE Macro',[localized(metrics[0]['spike_rows'])+' dòng']),
        ('Mỗi cặp gồm',[nums(tex[508])[0]+'% theo khối']),
        ('LGB chỉ Global',[minutes+' phút']),
        ('Độ trễ hiện tại và trung bình',['5 phút',nums(tex[512])[-1]+' vị trí']),
        ('Spark, Duck và PD',['IQR tính bằng giây','đĩa tạm tính bằng MiB']),
        ('Các cột ghi',['lời gọi mỗi giây','RT tính bằng ms']),
        ('Hình 5.9.',['quỹ đạo độ trễ thực tế và dự báo']),
        ('Bảng 5.10.',[str(len(metrics))+' cấu hình'])]:
        line=paragraph(prefix)
        for fragment in required:
            check(fragment in line,prefix+' / '+fragment)
    rho=next(r for r in records('rq1_centrality_telemetry_correlation')
             if (r['centrality_metric'],r['telemetry_metric'])==('pagerank','mean_mcr'))
    depth=source('rq1_summary')['sensitivity']['trace_completeness_variants'][1]['depth_mean']
    profile=records('rq1_bronze_trace_profile')[0]
    expected=[
        ['Luo [1]',f'Tải tập trung ở nhóm đầu. Độ sâu còn {format(depth,".4f").replace(".",",")} khi chỉ giữ trace hoàn chỉnh.',
         'Khác miền khớp và thời lượng. Độ sâu gần nhau sau lọc chưa chứng minh mẫu tương đương.'],
        ['Huye [2]',b[6]+' trace thiếu cha. CASPER giữ trọn nhóm theo mã.',
         'Tính đầy đủ của phân vùng không bảo đảm tính đầy đủ của cây.'],
        ['Winchester [3]',f'Trung bình ổn định qua các tập con của {profile["source_partitions"]} phân vùng.',
         'Chưa kiểm tra biến động đa ngày như cửa sổ '+nums(plain_tex(tex[124]))[1]+' ngày của v'+nums(plain_tex(tex[124]))[2]+'.'],
        ['Bakhtin [4]',f'PageRank và lưu lượng có ρ = {rho["spearman_rho"].replace(".",",")} trên {rho["n_matched"]} dịch vụ.',
         'Đồ thị động có trọng số khác đồ thị tĩnh của '+nums(plain_tex(tex[126]))[2]+' dự án Java Spring.']]
    for i,(row,reference) in enumerate(zip(tables['6.2'],expected,strict=True)):
        for j,(cell,want) in enumerate(zip(row,reference,strict=True)):
            check(cell==want,f'6.2 row {i+1} col {j+1}: {cell} vs {want}')
    expect('Thứ hạng theo MAE Macro',[localized(metrics[0]['spike_rows'])])
    expect('Các cột ghi',[localized(source('rq1_centrality_telemetry')['matched_service_count'])])
    expect('Thống kê tầng Bronze',[profile['source_partitions']])
    expect('Với LightGBM, ở các bước',['0',nums(tex[478])[-1]])
    tests={(r['model_name'],r['base_set'],r['extended_set']):r for r in records('rq2_ablation_tests')}
    light=tests['lightgbm','B_dynamic','C']
    ridge=tests['ridge','A_id','B']
    expect('Mỗi cặp gồm',[localized(light['n_paired_services']),nums(tex[508])[0]])
    check('] ms và p Holm bằng ' in paragraph('Với Ridge, bước'),'Ridge CI units')
    expect('Khi LightGBM chuyển từ B_dynamic sang C',[light['holm_p'].replace('.',',')])
    expect('Với Ridge, bước A_id sang B',[ridge['boot_ci95_low'],ridge['boot_ci95_high'],ridge['holm_p'].replace('.',',')])
    runs=[r for r in records('rq3_benchmark_summary') if r['engine']=='spark' and r['workload'].startswith('join') and r['cores']=='4' and float(r['fraction'])==1]
    cores=[r for r in records('rq3_benchmark_summary') if r['mode']=='core_scaling' and r['engine']=='spark' and r['workload'].startswith('join')]
    maximum=str(max(int(r['cores']) for r in cores))
    best=min(cores,key=lambda r:float(r['t_exec_median_sec']))['cores']
    expect('S là hệ số tăng tốc',[maximum,best,maximum])
    check(paragraph('Một điểm cần giữ').count(' giây ')==2 and ' dòng.' in paragraph('Một điểm cần giữ'),'paired benchmark units')
    def vn(x):
        return x.translate(str.maketrans('.,',',.'))
    expect('Một điểm cần giữ',['4',*[vn(format(float(r['t_exec_median_sec']),',.4f')) for r in runs],vn(format(int(runs[0]['row_count']),','))])


def mutation_tests(flat,chunks):
    # Exercise the same ordered comparison used on the extracted PDF. No file writes.
    cases=[('4,3230','5,3230'),('0,052836','0,002836'),('35,89','35,88'),
           ('11811.199502','11811.199503'),('4.323013','4.323014'),
           ('22,9643','22,9644'),('1.014,9528','1.014,9529'),
           ('PageRankMCR978','PageRankRT978'),('PageRankRT977','PageRankMCR977')]
    for old,new in cases:
        modified=flat.replace(old,new,1)
        check(modified!=flat and discrepancy(modified,chunks) is not None,'mutation '+old)
    swapped=flat.replace('PageRankMCR978','PageRankRT978').replace('PageRankRT977','PageRankMCR977')
    check(swapped!=flat and discrepancy(swapped,chunks) is not None,'5.8 swapped telemetry labels')


def audit(main,content=None):
    flat=compact(main)
    chunks,tables,paragraphs=content or structure()
    problem=discrepancy(flat,chunks)
    check(problem is None,problem)
    pending={k:list(v) for k,v in tables.items() if (k.startswith('5.') and k!='5.1') or k=='6.1'}

    def rowcheck(key,*values):
        actual=pending[key].pop(0)
        for j,(a,b) in enumerate(zip(actual,values,strict=True)):
            check(a==str(b).strip(),f'{key} {actual[:2]} column {j+1}: {a} vs {b}')

    headers=[
        'Đại lượng|Số lượng|Đơn vị và phạm vi',
        'Phân vùng|Dòng|Có mã trace|Trace|Liên vùng|P50|P95|P99|Tối đa',
        'Họ|Số biến|Log hợp lý|AIC|KS|Tham số','Đồ thị|Đỉnh|Cạnh|Bậc TB|Cực đại|Gini|Top 5%',
        'Tập trace|Số trace|Cỡ TB|P95|Sâu TB|Độ lệch chuẩn','Phân vùng|Số trace|Kích thước TB|Độ sâu TB',
        'Tầng|Số DV|PR giữa|MCR TB|MCR giữa|RT TB|RT giữa|CPU|RAM','Trung tâm|Telemetry|Số DV|ρ|p|p Holm',
        'Điều kiện|Dòng còn|Dòng loại|Dịch vụ còn|Dịch vụ loại','Mô hình|MAE (ms)|RMSE (ms)|sMAPE (%)',
        'Mô hình|Macro MAE|Macro RMSE|MAE đột biến|RMSE đột biến',
        *(['Cặp|ΔMAE|Cận dưới|Cận trên|p gốc|p Holm|r']*2),
        'Việc|Hệ|Tỷ lệ|Init|Trung vị|IQR|RSS|Đĩa|Dòng','Việc|Hệ|Lõi|Init|Trung vị|IQR|RSS|Đĩa|Dòng|S',
        'Đại lượng|IE212, 12 giờ|Luo, 7 ngày','Nguồn|Kết quả đối chiếu|Giới hạn suy rộng']
    for key,header in zip([f'5.{i}' for i in range(1,16)]+['6.1','6.2'],headers,strict=True):
        actual=[v for k,v in chunks if k.startswith(key+' row 0 col ')]
        check(actual==list(map(compact,header.split('|'))),key+' headers')
    validate_prose(paragraphs,tables)
    if content is None:
        mutation_tests(flat,chunks)
    def contextual(prefix,*values):
        line=' '.join(map(str,values))
        matches=[x for x in paragraphs if x.startswith(prefix)]
        check(len(matches)==1 and re.search(r'(?<!\d)'+re.escape(line)+r'(?!\d)',matches[0]),prefix+' / '+line)

    def number(x):
        return f'{x:,}'.replace(',','.')

    def equal(obj,row,keys):
        for k in keys.split():
            v=row[k]
            if k not in obj or obj[k] is None or v=='':
                check(v in ('','NA') and obj.get(k) is None,k+' missing '+v)
            elif re.fullmatch(r'-?\d+(\.\d+)?(e[+-]?\d+)?',v):
                places=len(v.split('e')[0].partition('.')[2])
                fmt='e' if 'e' in v else 'f'
                check(format(obj[k],f'.{places}{fmt}')==v,k+' '+v+' vs '+str(obj[k]))
            else:
                check(str(obj[k])==v,k+' '+v)

    g=source('rq1_summary')
    tel=source('rq1_centrality_telemetry')
    rowcheck('5.2',*records('rq1_bronze_trace_profile')[0].values())
    contextual('Khi kiểm tra tính toàn vẹn',number(g['trace_count']),'trace phân biệt')
    for x,unit in [(g['edge_count'],'dòng cạnh'),(g['centrality_metadata']['directed_edge_count'],'cặp cạnh'),(int(g['load_concentration']['total_load']),'lời gọi')]:
        contextual('Tập trung tải Pareto',number(x),unit)
    lc=g['load_concentration']
    contextual('Tập trung tải Pareto',format(lc['gini'],'.4f').replace('.',','))
    for k in ('top_1pct','top_5pct','top_10pct','top_20pct'):
        contextual('Tập trung tải Pareto',format(lc['top_shares'][k]*100,'.2f').replace('.',',')+'%')
    contextual('Các cột ghi',number(tel['matched_service_count']),'dịch vụ')
    contextual('Tập trung tải Pareto',number(tel['centrality_service_count']),'dịch vụ')
    contextual('Khi kiểm tra tính toàn vẹn',number(tel['telemetry_service_count']),'dịch vụ')
    contextual('Khớp phân phối kích thước',number(g['size_fit']['raw_count']),'trace')
    contextual('Khớp phân phối kích thước',g['size_fit']['cutoff_value'],'('+number(g['size_fit']['sample_count']))
    for label,r,m in zip(['Burr XII','LogNormal','Mũ','Lũy thừa'],records('rq1_size_distribution_fit'),g['size_fit']['models'],strict=True):
        rowcheck('5.3',label,*list(r.values())[1:5],r['params'])
        equal(m,r,'model n_params log_likelihood aic discrete_ks converged')
        equal(m['params'],dict(x.split('=') for x in r['params'].split('; ')),' '.join(m['params']))
    for i,r in enumerate(records('luo_2021_comparison')):
        if r['metric'].startswith('Communication'):
            labels=['HTTP chiếm','IP(S2D)','HTTP','IP(S2M)','MQ','RPC','IP(S²)']
            for label,v in zip(labels,re.findall(r'\d+\.\d+%',r['ie212_observed']),strict=True):
                contextual('Cột biểu diễn tỷ trọng',label,v.replace('.',','))
        else:
            rowcheck('6.1',['Burr XII, c','Burr XII, λ','Burr XII, k','Độ sâu trung bình','Độ lệch chuẩn độ sâu','Tỷ phần tải của 5% đầu'][i],r['ie212_observed'],r['luo_2021_reference'])
    sens=g['sensitivity']
    for i,r in enumerate(records('rq1_sensitivity')):
        a,b,c,d,e=list(r.values())[2:7]
        if i<2:
            vals=[a,b,c,d,*re.findall(r'0\.\d+',e)]
            keys='node_count edge_count mean_total_degree max_total_degree gini_in_calls top_5pct_in_call_share'
            obj=sens['topology_variants'][i]
        elif i<5:
            vals=[a,c,d.split('=')[1],*re.findall(r'\d+\.\d+',e)]
            keys='trace_count size_mean size_p95 depth_mean depth_std'
            obj=sens['trace_completeness_variants'][i-2]
        else:
            vals=[b,a,c,d.split('=')[1]]
            keys='partition_count trace_count size_mean depth_mean'
            obj=sens['partition_convergence']['steps'][i-5]
        if i<2:
            rowcheck('5.4',{'full_graph':'Toàn phần','stateless_only':'Bỏ db/mc'}[r['variant']],*vals)
        elif i<5:
            rowcheck('5.5',{'all_traces':'Còn lời gọi','structurally_complete':'Hoàn chỉnh','clean_traces':'Sạch'}[r['variant']],*vals)
        else:
            rowcheck('5.6',*vals)
        equal(obj,dict(zip(keys.split(),vals)),keys)
    for name,field,offset in [('tier_telemetry','tier_summary',1),('telemetry_correlation','correlations',2)]:
        for r,obj in zip(records('rq1_centrality_'+name),tel[field],strict=True):
            keys=list(r)[:9 if offset==1 else 6]
            equal(obj,r,' '.join(keys))
            if offset==1:
                tier={'top_10pct_pagerank':'Đầu','middle_40pct_pagerank':'Giữa','bottom_50pct_pagerank':'Cuối'}
                rowcheck('5.7',tier[r['tier']],*(r[k] for k in keys[1:]))
            else:
                central={'pagerank':'PageRank','in_degree':'Bậc vào','out_degree':'Bậc ra','kcore':'K-core','approx_betweenness':'Trung gian'}
                measure={'mean_rt_ms':'RT','mean_mcr':'MCR','mean_mem':'RAM','mean_cpu':'CPU','mean_host_cpu':'CPU máy','p95_minute_rt_ms':'P95 RT phút'}
                rowcheck('5.8',central[r['centrality_metric']],measure[r['telemetry_metric']],*(r[k] for k in keys[2:]))

    cohort=source('cohort_loss')
    split=source('split_boundaries')
    train=source('training_summary')
    ev=source('rq2_evaluation_summary')
    for key,val in split.items():
        contextual('Hệ thống dựng lưới',number(val))
    rowcheck('5.9','Ban đầu',cohort['total_rows'],'–',cohort['total_service_count'],'–')
    for label,keep,drop,services in [
        ('Nhãn hợp lệ','after_valid_target','invalid_target','after_valid_target'),
        ('Sau khởi động','after_exclude_warmup','warmup','after_exclude_warmup'),
        ('Lịch sử A','after_feature_set_A','missing_A','after_feature_set_A'),
        ('Đồ thị B','after_feature_set_B','missing_B','after_feature_set_B'),
        ('Đồng trú C','after_feature_set_C_common_cohort','missing_C','common_cohort')]:
        rowcheck('5.9',label,cohort[keep],cohort['dropped_'+drop],cohort[services+'_service_count'],cohort['dropped_'+drop+'_services'])
    for part,count in cohort['common_cohort_split_counts'].items():
        check(train['split_counts'][part]==count,'split '+part)
        contextual('Phễu lọc Common',number(count),'dòng',part)
    contextual('Phễu lọc Common',number(ev['stage_gate_t45b']['test_row_count']))
    check(ev['stage_gate_t45b']['passed'],'prediction keys')
    models={(m['model_name'],m['feature_set']):m for m in train['models']}
    metrics=records('rq2_metrics_summary')
    check(len(metrics)==len(models)==14,'model count')
    for fset in ('A','A_id','B','B_dynamic','C'):
        n_feat=models[('lightgbm',fset)]['n_features']
        check(models[('ridge',fset)]['n_features']==n_feat,'n_features match '+fset)
        contextual('Bậc '+fset+' (',f'{n_feat} biến')
        alpha=models[('ridge',fset)]['params']['alpha']
        check(alpha==100.0,'ridge alpha '+fset)
    contextual('Phân kỳ ngoại suy',str(int(models[('ridge','C')]['params']['alpha'])))
    check(ev['spike_threshold_source']=='validation','spike_threshold_source')
    contextual('Ngưỡng đột biến được xác định','tập validation')
    cfg_bench=(ROOT/'configs/benchmarks.yaml').read_text('utf8')
    m_mem=re.search(r'memory_limit_gb:\s*(\d+)',cfg_bench)
    check(m_mem is not None,'benchmarks.yaml memory_limit_gb')
    if m_mem:
        mem_gb=int(m_mem.group(1))
        contextual('Các tham số thực nghiệm',f'{mem_gb} GiB')
    for r,m in zip(metrics,ev['metrics_summary'],strict=True):
        equal(m,r,' '.join(list(r)[:-1]))
        key=r['model_name'],r['feature_set']
        fit=models[key]
        check(fit['test_mae']==m['pooled_mae'] and fit['test_rmse']==m['pooled_rmse'],str(key))
        name={'lightgbm':'LGB','ridge':'Ridge'}.get(key[0],key[0].replace('moving_average_','MA '))+' '+key[1].replace('baseline','').replace('B_dynamic','Bđ')
        rowcheck('5.10',name,r['pooled_mae'],r['pooled_rmse'],r['pooled_smape'])
        rowcheck('5.11',name,r['macro_mae'],r['macro_rmse'],r['spike_mae'],r['spike_rmse'])
        for k in ['test_rows','eligible_services','spike_rows']:
            contextual('Thứ hạng theo MAE Macro' if k=='spike_rows' else 'Phễu lọc Common',number(m[k]))
    for r,m in zip(records('rq2_ablation_tests'),ev['ablation_tests'],strict=True):
        equal(m,r,' '.join(list(r)[:-1]))
        contextual('Mỗi cặp gồm',number(m['n_paired_services']))
        rowcheck({'lightgbm':'5.12','ridge':'5.13'}[r['model_name']],(r['base_set']+'→'+r['extended_set']).replace('B_dynamic','Bđ'),*list(r.values())[4:10])
    ext=ev['super_service_extension']
    for k in ['super_service_count','train_rows','test_rows']:
        contextual('Ở nhánh mở rộng',number(ext[k]))
    for k in ['mean_calls_per_service_minute','binomial_p95_prob_ci_halfwidth','p95_mae_ms','p95_rmse_ms','alert_pr_auc','alert_precision','alert_recall','alert_f1','alert_positive_rate','alert_rate','alert_quantile']:
        fmt='.2f' if k=='mean_calls_per_service_minute' else '.0%' if k=='alert_quantile' else '.2%' if k.endswith('_rate') else '.4f'
        contextual('Ở nhánh mở rộng',format(ext[k],fmt).replace('.',','))
    bench=source('rq3_summary')
    checks=source('rq3_equivalence_check')
    check(checks==bench['equivalence_checks'] and all(x['passed'] and not x['mismatches'] for x in checks),'equivalence')
    contextual('Cổng đối soát tương đương',f'{len(checks)}/{len(checks)}')
    runs=bench['size_scaling_results']+bench['core_scaling_results']
    contextual('Cổng đối soát tương đương',f'{len(runs)}/{len(runs)}')
    for status in ['ok','oom']:
        contextual('Cổng đối soát tương đương',sum(r['status']==status for r in runs),'cấu hình')
    for r,m in zip(records('rq3_benchmark_summary'),runs,strict=True):
        core=r['mode']=='core_scaling'
        equal(m,r,'mode engine workload fraction cores status t_init_sec t_exec_median_sec t_exec_iqr_sec peak_rss_mb spill_mb row_count')
        if core:
            equal({'speedup':m['speedup_vs_min_cores']},r,'speedup')
        work={'aggregate_edges':'Cạnh','aggregate_metrics':'Chỉ số','join_metrics_resources_host':'Ghép'}[r['workload']]
        engine={'spark':'Spark','duckdb':'Duck','pandas':'PD'}[r['engine']]
        rowcheck('5.15' if core else '5.14',work,engine,r['cores' if core else 'fraction'],r['t_init_sec'] or '–',r['t_exec_median_sec'] or 'OOM',r['t_exec_iqr_sec'] or '–',r['peak_rss_mb'],r['spill_mb'],r['row_count'] or '–',*([r['speedup']] if core else []))
    check(not any(pending.values()),'extra rows')

def source_mutations(main):
    """Simulate matching errors in both deliverables. Require source-specific failures."""
    global checked
    chunks,tables,paragraphs=structure()
    for old,new,prefix in [('4,3230','5,3230','Về dự báo độ trễ'),
                           ('0,052836','0,002836','Khi LightGBM chuyển'),
                           ('4.323013','5.323013','5.10 '),
                           ('0.392404','0.392405','5.8 '),
                           ('9.064.512','9.064.511','5.1 '),
                           ('11811.199502','11811.199503','Với Ridge, bước'),
                           ('MCR','RT','5.8 '),
                           ('380.774.832','380.774.833','MSRTQps chứa'),
                           ('0,392404','0,792404','6.2 '),
                           ('0,052836','-0,052836','Khi LightGBM chuyển'),
                           ('khối 15 phút','khối 55 phút','Ngưỡng đột biến'),
                           ('khối 15 phút','khối 15 giây','Ngưỡng đột biến'),
                           ('MAE (ms)','MAE (s)','5.10 headers'),
                           ('13,50%','13,50 ms','5.1 Sentinel'),
                           ('4,6346','4,6347','6.2 '),
                           ('1.765.933','1.765.934','6.2 '),
                           ('0,052836','−0,052836','Khi LightGBM chuyển')]:
        altered=[(k,v.replace(compact(old),compact(new))) for k,v in chunks]
        grids={k:[[c.replace(old,new) for c in row] for row in grid] for k,grid in tables.items()}
        lines=[x.replace(old,new) for x in paragraphs]
        before=len(errors)
        count=checked
        audit(compact(main).replace(compact(old),compact(new)),(altered,grids,lines))
        detected=any(e.startswith(prefix) for e in errors[before:]) and not any(" expected " in e for e in errors[before:])
        del errors[before:]
        checked=count
        check(detected,'source mutation '+old)


if __name__=='__main__':
    with pymupdf.open(sys.argv[1] if len(sys.argv)>1 else ROOT/'docs/IE212_Bao_cao_do_an.pdf') as pdf:
        main=layout(pdf)
        audit(main)
        if not errors:
            source_mutations(main)
    for e in errors:
        print('UNMATCHED',e)
    print(checked,'checks,',len(errors),'UNMATCHED')
    sys.exit(bool(errors))
