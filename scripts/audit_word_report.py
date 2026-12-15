"""Independent PDF, CSV and JSON checks. Exit nonzero on any discrepancy."""
import math, hashlib, csv, io, json, re, subprocess, sys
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
    check(40<=len(pdf)<=56,'page count')
    for s in ['TS. Hà Minh Tân','IE212.R12','Khoa Khoa học và Kỹ thuật Thông tin','Trần Ngọc Gia Huy','24520703','Nguyễn Thúy Vy','24522071','Tp. Hồ Chí Minh, 12/2026','BÁO CÁO ĐỒ ÁN CUỐI KỲ']:
        check(s.upper() in pages[0].upper(),s)
    header='IE212 - CÔNG NGHỆ DỮ LIỆU LỚN'
    for s in ['Error!','No table of','Undefined','T06','T10','T14','T16','T36','T39','T45a','T45b','T45c','full_12h_production','ThS. Hà Minh Tân','Khoa Hệ thống Thông tin',r'C:\Users',r'd:\DoAn','417M','417 triệu','src/ie212/','artifacts/full12h/','\\']:
        check(compact(s).lower() not in compact(' '.join(pages)).lower(),'forbidden '+s)
    footers=[p.get_text(clip=pymupdf.Rect(400,790,595,842)).strip() for p in pdf]
    start=next(i for i,x in enumerate(footers) if x=='1')
    for i,s in enumerate(pages):
        check((header in s)==(i>0),f'header {i+1}')
        check(footers[i]==('' if i<start else str(i-start+1)) and not re.search(r'\bPage\b',footers[i]),f'footer {i+1}')
        page=pdf[i]
        check(abs(page.rect.width-595)<1 and abs(page.rect.height-842)<1,f'A4 {i+1}')
        spans=[span for block in page.get_text('dict',flags=0)['blocks']
               for line in block.get('lines',[]) for span in line['spans'] if span['text'].strip()]
        check(all(any(k in x['font'] for k in ('TimesNewRoman','CambriaMath','Symbol','SegoeUI','Arial')) for x in spans),f'font {i+1}')
    front=' '.join(pages[:start]).replace(header,'')
    body=[' '.join(p.get_text(clip=pymupdf.Rect(0,50,595,790)).split()) for p in list(pdf)[start:]]
    check('CHƯƠNG 1.' in body[0],'body start')
    main=' '.join(body)
    check(not re.search(r'\bT(?:0[6-9]|[1-3]\d|4[0-5])[a-c]?\b',main),'internal task IDs')
    refs=main.split('TÀI LIỆU THAM KHẢO')[-1].split('PHỤ LỤC A')[0]
    check(re.findall(r'\[(\d+)\]',refs)==[str(i) for i in range(1,21)],'bibliography')
    for i in range(1,21):
        check(f'[{i}]' in main.split('TÀI LIỆU THAM KHẢO')[0],f'citation {i}')
    indexes=['DANH MỤC BẢNG','DANH MỤC HÌNH ẢNH','MỤC LỤC']
    targets={}
    for n,key in enumerate(indexes):
        part=front.split(key)[1]
        if n<2:
            part=part.split(indexes[n+1])[0]
        for label,num in re.findall(r'(.*?)\s*\.{2,}\s*(\d+)',part):
            label=' '.join(label.split())
            check(label.startswith(('Bảng ','Hình ',('CHƯƠNG ','TÀI LIỆU','PHỤ LỤC',*'1234567'))[n]),'wrong list '+label)
            actual=next((i for i,s in enumerate(body,1) if label in s),None)
            check(actual==int(num),f'{label}: {num} vs {actual}')
            check(label not in targets,'duplicate '+label)
            targets[label]=actual
    for key,total in [('CHƯƠNG ',7),('Bảng ',29),('Hình ',15),('PHỤ LỤC ',2),('TÀI LIỆU THAM KHẢO',1)]:
        check(sum(k.startswith(key) for k in targets)==total,key)
    for c,count in enumerate([5,2,5,5,5,4,3],1):
        for j in range(count+1):
            prefix=f'{c}.{j}. ' if j else f'CHƯƠNG {c}. '
            check(sum(k.startswith(prefix) for k in targets)==1,prefix)
    doc=Document(ROOT/'docs/IE212_Bao_cao_do_an.docx')
    listing=[p.text.rsplit('\t',1) for p in doc.paragraphs if '\t' in p.text]
    check(listing==[[k,str(v)] for k,v in targets.items()],'DOCX index entries and page numbers')
    cover=doc.sections[0]._sectPr.xml
    check(cover.count('w:val="double"')>=4 and '1B365D' in cover,'cover border')
    logo=doc.inline_shapes[0]._inline.xpath('.//a:blip')[0].get(qn('r:embed'))
    check(doc.part.related_parts[logo].blob==(ROOT/'docs/assets/uit_logo.png').read_bytes(),'UIT logo')
    assignments=' '.join(c.text for c in doc.tables[2]._cells)
    for field in ['Tab tổng quan','Tab RQ1','Tab RQ2','Tab RQ3','slide','demo','kiểm toán dữ liệu','Kiểm toán số liệu']:
        check(field in assignments,'assignment '+field)
    check(assignments.count('100%')==2 and assignments.count('Hoàn thành tốt')==2,'completion')
    headings=[p.text for p in doc.paragraphs if p.style.name.startswith('Heading ')]
    check([k for k in targets if not k.startswith(('Bảng ','Hình '))]==headings,'DOCX heading order and coverage')
    check(sum(p.style.name=='Heading 3' for p in doc.paragraphs)==15,'Heading 3 count')
    print(len(pdf),'pages,',start,'front,',len(targets),'index entries')
    footer=doc.sections[1].footer.paragraphs[0]
    check(footer.alignment==2 and not footer.text and 'w:instr="PAGE"' in footer._p.xml and 'D9D9D9' in footer._p.xml,'PAGE field')
    for p in doc.paragraphs:
        if p.style.name.startswith('Heading'):
            check(bool(p.paragraph_format.page_break_before)==(p.style.name=='Heading 1'),'break '+p.text)
    for table in doc.tables[3:]:
        for row in table.rows:
            for cell in row.cells:
                cleaned_cell=re.sub(r'(?:Streamlit|PySpark|DuckDB|Pandas|LightGBM|Scikit-learn|SciPy|Matplotlib)\s+\d+\.\d+(?:\.\d+)?','',cell.text)
                for token in re.findall(r'(?<![\w.])\d+(?:\.\d+)+(?:,\d+)?(?!\w)',cleaned_cell):
                    check(bool(re.fullmatch(r'\d{1,3}(?:\.\d{3})+(?:,\d+)?',token)), 'numeric format '+token)
    check(len(doc.inline_shapes)==16,'figure count with logo')
    labels=figures(pdf,doc,start,targets)
    for index,text in labels:
        check(text in body[index],'PDF label text '+text)
        body[index]=body[index].replace(text,'',1)
    # A repeated Word header is present only in the PDF, at the top of a continuation.
    headers={compact(''.join(c.text for c in t.rows[0].cells)) for t in doc.tables[3:]}
    for i,line in enumerate(body):
        for head in headers:
            if compact(line).startswith(head):
                body[i]=compact(line)[len(head):]
                break
    return ' '.join(body)


def figures(pdf,doc,start,targets):
    # Raster provenance and the editable Word annotations are distinct checks.
    labels=[]
    cohort=source('cohort_loss')
    spikes=local(records('rq2_metrics_summary')[0]['spike_rows'])
    corrections={
        '4.1':[(56,159,'Nguồn lấy mẫu ≈ 0,5% tải thực'),(399,126,'Không dùng nhãn Test để khớp')],
        '4.2':[(104,133,f"3. Sau khởi động có {local(cohort['after_exclude_warmup'])} dòng ({local(cohort['after_exclude_warmup_service_count'])} dịch vụ)"),
               (104,197,f'• Tổng 1.730.764 dự báo · {spikes} dòng dịch vụ–phút đột biến')],
        '5.3':[(356,244,'(Liên tiến trình)')]}
    # Compare decoded pixels, since Word may repack PNGs as Flate streams.
    all_sources={
        '4.1': ROOT/'docs/assets/figures_vi/fig4_1_system_architecture.png',
        '4.2': ROOT/'docs/assets/figures_vi/fig4_2_rq2_pipeline.png',
        '5.1': ROOT/'docs/assets/figures_vi/luo_fig3a_callgraph_size_burr_fit.png',
        '5.2': ROOT/'docs/assets/figures_vi/luo_fig3b_callgraph_depth_cdf.png',
        '5.3': ROOT/'reports/figures/luo_fig8b_comm_breakdown.png',
        '5.4': ROOT/'docs/assets/figures_vi/luo_fig4_degree_4curves.png',
        '5.5': ROOT/'reports/figures/rq1_pareto_and_convergence.png',
        '5.6': ROOT/'reports/figures/rq1_centrality_vs_latency_load.png',
        '5.7': ROOT/'reports/figures/rq2_ablation_mae_bar.png',
        '5.8': ROOT/'reports/figures/rq2_spike_regime_comparison.png',
        '5.9': ROOT/'docs/assets/figures_vi/rq2_ablation_ci_and_trajectory.png',
        '5.10': ROOT/'docs/assets/figures_vi/rq2_feature_importance_top15.png',
        '5.11': ROOT/'reports/figures/rq3_latency_by_fraction.png',
        '5.12': ROOT/'reports/figures/rq3_peak_rss_by_fraction.png',
        '5.13': ROOT/'reports/figures/rq3_core_scaling_speedup.png',
    }
    paragraphs=doc.paragraphs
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
        check(blobs==[src_path.read_bytes()],'DOCX source '+num)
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
            info=max(above,key=lambda x:x['bbox'][3])
            ref=info['xref']
            notes=corrections.get(num,[])
            actual=paragraphs[i-1]._p.xpath('.//w:txbxContent//w:t/text()')
            check(actual==[s for _,_,s in notes],'Word annotations '+num)
            for x,y,text in notes:
                area=pymupdf.Rect(info['bbox'])
                positions=page.search_for(text,clip=area)
                check(len(positions)==1 and abs((positions[0].x0+positions[0].x1)/2-area.x0-x)<2
                      and abs((positions[0].y0+positions[0].y1)/2-area.y0-y)<2,
                      'PDF annotation '+num+' '+text)
                labels.append((targets[label]-1,text))
            pix=pymupdf.Pixmap(pdf,ref)
            if pix.n-pix.alpha>=4:
                pix=pymupdf.Pixmap(pymupdf.csRGB,pix)
            p_img=Image.frombytes('RGB',(pix.width,pix.height),pix.samples)
            check(p_img.width>=200 and p_img.height>=100,'PDF image min size '+num)
            check(abs(p_img.width/p_img.height-src_img.width/src_img.height)<.005 and
                  max(ImageStat.Stat(ImageChops.difference(p_img,src_img.resize(p_img.size))).mean)<3,'PDF image match '+num)
            del pix,p_img,src_img,d_img
    return labels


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
    '58d39229e12dc0edc358de0c2cb0f40cb53b7dd3ff1c3b9ff493e82eea01a78a',
    '7022cd78fe313b64def83e0068cc4f7de8ea03721f57a38994f73b8011e497b2',
    '584e88e0e2c6b99e24aab71651a85b26d033a92bc6c8048f0e64cfa4c01118a3',
    'e9a5086ab6f029d19d05e7d64469f96d0b338f0df3389b65b245382528fbf17a',
    'b1702aa88aeae06fb6240ad46a58f894dad6750d851288d4d4f3732d127893f3',
    '491b83cd5c045e1165deb5914813bbea5caa32410d9b51bf70086f751def6018',
    '224a67d277e399a14621bb38de0300467e418b2d12ccb0591db47dc35fef61b8',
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


EQUATIONS=[
    'F(x) = 1 − [1 + (x/λ)ᶜ]⁻ᵏ,  x ≥ 0,  c, λ, k > 0\np(j) = [F(j + 0,5) − F(aⱼ)] / F(K₀,₉₉ + 0,5)     (3.1)',
    'ℓ = Σⱼ nⱼ log p(j),   AIC = 2d − 2ℓ,   KS = maxⱼ |Fₙ(j) − Σᵢ≤ⱼ p(i)|     (3.2)',
    'P(v) = (1 − α)/N + α [Σᵤ₍ₛᵤ>₀₎ P(u) wᵤᵥ/sᵤ + Σᵤ₍ₛᵤ₌₀₎ P(u)/N]     (3.3)',
    'κ(v) = max {k | v ∈ H ⊆ G, minᵤ∈H degᴴ(u) ≥ k}\nGini = Σᵢ Σⱼ |xᵢ − xⱼ| / (2N Σᵢ xᵢ)     (3.4)',
    'zᵢ = log(1 + yᵢ),    L₁(f) = Σᵢ |zᵢ − f(xᵢ)|\nRidge   minᵦ,ᵦ₀  Σᵢ (zᵢ − β₀ − xᵢᵀβ)² + α ‖β‖²     (3.5)',
    'ρ = corr(rank X, rank Y),    Dₛ = MAEₛ(gốc) − MAEₛ(mở rộng)     (3.6)',
    'W = min(W⁺, W⁻),    r = (W⁺ − W⁻)/(W⁺ + W⁻)\np_Holm(i) = min {1, maxⱼ≤ᵢ [(m − j + 1) p(j)]}     (3.7)',
    'Bⱼ = (j, …, j + 15 − 1),    Δ* = Σₜ∈B* Σₛ dₛₜ / Σₜ∈B* nₜ\nCI₉₅% = [Q₀,₀₂₅(Δ*), Q₀,₉₇₅(Δ*)]     (3.8)',
]

# Protect repeated figures, signs and units even in prose outside the source excerpts.
# These regression fingerprints supplement, never replace, artifact comparisons.
def section_fingerprints(lines):
    groups={}
    for line in lines:
        if line.startswith(('CHƯƠNG ', 'PHỤ LỤC ', 'TÀI LIỆU THAM KHẢO')):
            key=line.split('.')[0]
            groups[key]=[]
        if groups and re.search(r'\d',line):
            groups[key].append(line)
    return {k:hashlib.sha256('\n'.join(v).encode()).hexdigest() for k,v in groups.items()}


REVIEWED_SECTIONS={
    'CHƯƠNG 1': '81ad1be209a7979b1f1d661250e7a18dbb985b4baad51e4b4e62a50be2433616',
    'CHƯƠNG 2': 'f675ce25dd1b8f99742c6f3e797e339619adabac694f7a76d4de919fea9ca2a0',
    'CHƯƠNG 3': '0ee89f360f2f4d94b95c6c414a83ac0deb4a4c57e5ecf562e3a56f137a741a1c',
    'CHƯƠNG 4': '16d9cb645b2670cb1eb439f48ee6e1132db3bf29384800dfe4c72feec498acb1',
    'CHƯƠNG 5': 'a1be90ebe13a7310b4669b0423e528ea9332248a3d87c653a1fa78fde79c234b',
    'CHƯƠNG 6': '09c176fac12d64a1064d09521a84d4b35296bffd89d0cacab25d54369c96cba5',
    'CHƯƠNG 7': '16850d6f15560a9119d44be0cf194c9003274307c88ea8b59b295073e065a3b3',
    'TÀI LIỆU THAM KHẢO': '5edd7c55f1dfaae6cdfd991d7c57fecede1fb81f20dc18621d92f2cb42818935',
    'PHỤ LỤC A': '9f3fadd7b57207876028eb3ef68e194327eb40b08b95a3b720ee4f9e859d0564',
    'PHỤ LỤC B': '7a35b6abea2cb359d1070228941c11d7ae0b2c93c6b26981f2c9a7c4d8eab1a4',
}
COMPARISON_TABLES={
    '3.1': [
        ['c, λ, k','c và k điều chỉnh hình dạng Burr XII, λ đặt thang kích thước. Tích ck chi phối tốc độ suy giảm đuôi liên tục.'],
        ['α','Xác suất tiếp tục bước đi PageRank hoặc hệ số phạt bình phương của Ridge, tùy mô hình.'],
        ['ρ, r','ρ đo liên hệ đơn điệu giữa hai thứ hạng. r đo mức mất cân bằng tổng hạng giữa hai chiều thay đổi.'],
        ['p_Holm','Giá trị p hiệu chỉnh theo thứ tự trong họ kiểm định.'],
        ['Gini','Mức bất bình đẳng tải đến, bằng không khi tải đồng đều.'],
        ['KS, AIC','Khoảng cách tích lũy cực đại và tiêu chí thông tin Akaike. Giá trị nhỏ hơn được ưu tiên trên cùng mẫu.'],
        ['MAE, RMSE','Trung bình sai số tuyệt đối và căn trung bình bình phương sai số, cùng đơn vị ms.'],
        ['sMAPE','Trung bình tỷ số sai số tuyệt đối trên trung bình độ lớn dự báo và quan sát, biểu diễn theo phần trăm.'],
        ['PR-AUC','Diện tích dưới đường Precision–Recall, tính bằng tổng Precision có trọng số là phần Recall tăng thêm.']],
    '4.5': [
        ['rpc','RPC','Gọi thủ tục từ xa'],['http','HTTP','Yêu cầu HTTP'],
        ['mc','IP(S2M)','Truy cập bộ nhớ đệm'],['db','IP(S2D)','Truy cập cơ sở dữ liệu'],
        ['mq','MQ','Hàng đợi thông điệp'],['userDefined','IP(S²)','Giao tiếp do ứng dụng định nghĩa']],
    '6.1': [
        ['Luo [1]', 'Dấu vết vận hành Alibaba', 'Quy mô cây gọi và cách các dịch vụ giao tiếp'],
        ['Huye [2]', 'Cấu trúc trace công khai', 'Các liên kết cha–con đáng tin đến đâu?'],
        ['Winchester [3]', 'Phụ thuộc theo thời gian', 'Mạng thay đổi thế nào giữa các cửa sổ?'],
        ['Bakhtin [4]', 'Dự án Java Spring', 'Nút nào có vai trò cấu trúc trong mã nguồn?'],
        ['IE212', 'Trace và telemetry trong 12 giờ', 'Cấu trúc liên hệ thế nào với tải và giúp dự báo đến đâu trên máy đơn?'],
    ],
    '6.2': [
        ['Luo [1]', 'Đếm dịch vụ, phân tầng giao thức và so sánh phân phối bậc.', 'Khớp hợp lý rời rạc với cùng ngưỡng cắt. Phân tích độ nhạy khi bỏ nút lưu trữ.'],
        ['Huye [2]', 'Kiểm tra sự tồn tại của tiền tố và tính nhất quán đầu mút.', 'Cách ly nhóm mơ hồ tại Silver và so sánh các tập trace tại Gold.'],
        ['Winchester [3]', 'Phân biệt mạng gộp với quan hệ có hiệu lực theo thời gian.', 'Dựng biến từ quá khứ và kiểm tra phần sai số giảm thêm sau kiểm soát định danh.'],
        ['Bakhtin [4]', 'Đánh giá vị trí bằng độ đo trung tâm.', 'Chuyển từ quan hệ tĩnh sang cạnh thực thi có trọng số và ghép telemetry.'],
    ],
    '6.4': [
        ['Iceberg REST và MinIO', 'Đọc lại 8 bảng telemetry trên mẫu 10 phút.', 'Chưa đo chi phí giao dịch khi vận hành toàn kỳ.'],
        ['Parquet ZSTD', 'Đầu vào chung trong 12 giờ.', 'Kiểm soát định dạng nhưng phụ thuộc trạng thái bộ đệm.'],
        ['DuckDB', 'Ghép trong 516,36 s trên toàn kỳ ở phiên quy mô.', 'Đĩa tạm đạt khoảng 15.497 MiB.'],
        ['PySpark', 'Cùng phép ghép mất 1.014,95 s.', 'Dùng ít đĩa tạm hơn. Chưa đo lợi ích phân tán.'],
        ['Pandas', 'Hoàn thành các tác vụ tại 10%.', 'Watchdog chặn các lượt vượt ngân sách.'],
        ['Trực quan hóa / Dashboard', 'Ứng dụng Streamlit 1.67.0 ngoại tuyến 4 tab đọc kết quả đã tổng hợp.', 'Tách khỏi phạm vi đo RQ3; không tự làm mới và không xuất tệp CSV.'],
    ],
}


def validate_prose(paragraphs,tables):
    signatures=section_fingerprints(paragraphs)
    for key,value in REVIEWED_SECTIONS.items():
        check(signatures.get(key)==value,'repeated claims '+key)
    for key,grid in COMPARISON_TABLES.items():
        check(tables.get(key)==grid,key+' comparison cells')
    for i,formula in enumerate(EQUATIONS,1):
        check(paragraphs.count(formula)==1,'formula '+str(i))
    for label,fragment in [('4.1','không dùng nhãn Test'),('4.2','Ở bước 3'),
                           ('5.3','giao tiếp liên tiến trình'),('5.5','làm tròn lên')]:
        check(any(line.startswith('Hình '+label+'. ') and fragment in following
                  for line,following in zip(paragraphs,paragraphs[1:])), 'figure note '+label)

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
        96,100,102,103,107,120,122,124,126,152,153,154,155,177,178,179,
        241,243,260,268,272,273,274,275,276,289,291,292,295,302,317,371,432,
        438,514,527,529,642,646,648]}
    for i,end in [(107,'Bốn đóng góp'),(126,' Do đó'),(241,' Sau khi'),(317,' Bảng'),
                  (371,' Như trình'),(527,' Kết quả chi tiết')]:
        passages[i]=passages[i].split(end)[0].strip()
    for i,start in [(268,'Hệ thống'),(302,'Ở tầng')]:
        passages[i]=passages[i][passages[i].index(start):]
    passages[317]=passages[317].replace('K_0.99 = ','')
    passages[646]=passages[646].replace(' tại Mục III-C','').split('Trong RQ2,')[0]+(
        'Trong RQ2, nhóm khớp mô hình trên Train, dùng Validation để chọn cấu hình và dừng sớm (early stopping), rồi đánh giá trên Test. '
        'Các thống kê ở A_id và B_dynamic được tính trên toàn bộ Train sau khởi động. Do đó, đặc trưng của một phút Train có thể chứa thông tin từ các phút Train sau đó.')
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

    for i,fragment in enumerate(['Stanford InfoLab, Tech. Rep. 1999-66, Nov. 1999.', 'Social Networks, vol. 5, no. 3, pp. 269–287, 1983.', 'Biometrics Bulletin, vol. 1, no. 6, pp. 80–83, 1945.', 'IEEE Trans. Automatic Control, vol. AC-19, no. 6, pp. 716–723, Dec. 1974.', 'vol. 46, no. 253, pp. 68–78, 1951.', 'SIAM Review, vol. 51, no. 4, pp. 661–703, 2009.', 'https://parquet.apache.org/docs/ and https://iceberg.apache.org/spec/.'],14):
        check(paragraph(f'[{i}] ').endswith(fragment),f'IEEE [{i}] metadata')
    for i,digest in enumerate(REFERENCE_DIGESTS,1):
        check(hashlib.sha256(paragraph(f'[{i}] ').encode()).hexdigest()==digest,f'IEEE [{i}] metadata')
    expect('Cửa sổ 12 giờ',[nums(tex[648])[0],nums(tex[241])[4].rsplit('.',1)[0],nums(tex[177])[0],nums(tex[648])[1],*nums(tex[169])[-3:],'1','2'])
    expect('MSRTQps chứa',[nums(tex[168])[-1]])
    check(nums(tex[168])[-1]+' dòng.' in paragraph('MSRTQps chứa'),'MSRTQps units')
    expect('Với mỗi dịch vụ tại phút',['1',nums(tex[268])[1]])
    expect('Ngưỡng đột biến được xác định',[nums(tex[473])[-1]])
    check('khối '+nums(tex[508])[1]+' phút ' in paragraph('Ngưỡng đột biến'),'Ngưỡng đột biến block units')
    expect('Sau khởi động, nhóm chọn',nums(tex[286])[2:])
    check('biết trước thời lượng' in paragraph('Biến tiến độ cửa sổ'),'window assumption')
    for line,prefix in [(432,'Phễu lọc Common'),(438,'Phân kỳ ngoại suy'),(514,'Ở nhánh mở rộng'),(529,'Giới hạn bộ nhớ của Pandas'),(642,'Các tham số thực nghiệm')]:
        expect(prefix,nums(tex[line]))

    for i,level in enumerate(['A','A_id','B','B_dynamic','C'],272):
        expect('Bậc '+level+' (',nums(tex[i]))
    expect('Hệ thống dựng lưới',nums(tex[268].split('Hệ thống')[1]))
    expect('Cổng đối soát tương đương',nums(tex[527].split(' Kết quả chi tiết')[0]))
    expect('Ở tầng quan sát',nums(tex[302].split('Ở tầng')[1]))
    expect('Khớp phân phối kích thước',[n for n in nums(tex[317].split(' Bảng')[0]) if n!='0.99'])
    expect('Tập trung tải Pareto',nums(tex[371])[:14]+['1','3'])
    a,b=nums(tex[241]),nums(tex[243])
    check(nums(paragraph('Trong các nhóm mơ hồ').replace('multiplicity_gt_2',''))==a[14:18],'reason counts')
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
    check('4 tab' in paragraph('Để phục vụ tra cứu') and 'ngoài phạm vi đo thời gian thực thi của RQ3' in paragraph('Để phục vụ tra cứu'),'streamlit 5.5.3 functional check')
    shares=re.findall(r'\d+\.\d+%',records('luo_2021_comparison')[-1]['ie212_observed'])
    pct=[v.replace('.',',') for v in shares]
    variants=source('rq1_summary')['sensitivity']['trace_completeness_variants']
    full,complete=[local(v['trace_count']) for v in variants[:2]]
    mean,filtered=[local(format(v['depth_mean'],'.4f')) for v in variants[:2]]
    check(paragraph('Hình 5.2 dùng')==(
        f'Hình 5.2 dùng toàn bộ {full} trace có độ sâu tối đa từ 1 trở lên. Các cột cho biết tỷ trọng ở từng độ sâu, đường nối biểu diễn tỷ lệ tích lũy. Độ sâu trung bình là {mean}. '
        f'Hình 5.3 chỉ phân rã giao thức trên {complete} trace hoàn chỉnh về cấu trúc (structurally_complete), có độ sâu trung bình {filtered}. Ở độ sâu 1, HTTP chiếm {pct[0]}. '
        f'Từ tầng 2 trở đi, cơ cấu gồm IP(S2M) {pct[3]}, RPC {pct[5]}, HTTP {pct[2]}, IP(S2D) {pct[1]}, '
        f'MQ {pct[4]} và IP(S²) {pct[6]}. Các tỷ lệ này không đại diện cho toàn bộ trace Gold hay tỷ trọng thời gian chờ.'),'protocol shares')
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
        ('Bảng 5.11.',[str(len(metrics))+' cấu hình'])]:
        line=paragraph(prefix)
        for fragment in required:
            check(fragment in line,prefix+' / '+fragment)
    rho=next(r for r in records('rq1_centrality_telemetry_correlation')
             if (r['centrality_metric'],r['telemetry_metric'])==('pagerank','mean_mcr'))
    depth=source('rq1_summary')['sensitivity']['trace_completeness_variants'][1]['depth_mean']
    profile=records('rq1_bronze_trace_profile')[0]
    expected=[
        ['Luo [1]',f'Toàn tập có độ sâu trung bình 6,8027 và độ lệch chuẩn 3,1614. Sau lọc structurally_complete, trung bình {format(depth,".4f").replace(".",",")} tiến gần 4,27.',
         'Độ lệch chuẩn sau lọc 0,8603 lệch xa 3,25. Không tập nào khớp cả hai moment của Luo.'],
        ['Huye [2]',b[6]+' trace thiếu cha. CASPER giữ trọn nhóm theo mã.',
         'Tính đầy đủ của phân vùng không bảo đảm tính đầy đủ của cây.'],
        ['Winchester [3]',f'Trung bình ổn định qua các tập con của {profile["source_partitions"]} phân vùng.',
         'Chưa kiểm tra biến động đa ngày như cửa sổ '+nums(plain_tex(tex[124]))[1]+' ngày của v'+nums(plain_tex(tex[124]))[2]+'.'],
        ['Bakhtin [4]',f'Đối chiếu độ đo trung tâm tĩnh. IE212 mở rộng bằng PageRank và telemetry. PageRank và lưu lượng có ρ = {rho["spearman_rho"].replace(".",",")} trên {rho["n_matched"]} dịch vụ.',
         'Đồ thị động có trọng số khác đồ thị tĩnh của '+nums(plain_tex(tex[126]))[2]+' dự án Java Spring.']]
    for i,(row,reference) in enumerate(zip(tables['6.3'],expected,strict=True)):
        for j,(cell,want) in enumerate(zip(row,reference,strict=True)):
            check(cell==want,f'6.3 row {i+1} col {j+1}: {cell} vs {want}')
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
    expect('Với Ridge, bước A_id sang B',[local(ridge['boot_ci95_low']),local(ridge['boot_ci95_high']),ridge['holm_p'].replace('.',',')])
    runs=[r for r in records('rq3_benchmark_summary') if r['engine']=='spark' and r['workload'].startswith('join') and r['cores']=='4' and float(r['fraction'])==1]
    cores=[r for r in records('rq3_benchmark_summary') if r['mode']=='core_scaling' and r['engine']=='spark' and r['workload'].startswith('join')]
    maximum=str(max(int(r['cores']) for r in cores))
    best=min(cores,key=lambda r:float(r['t_exec_median_sec']))['cores']
    expect('S là hệ số tăng tốc',[maximum,best,maximum])
    joins=[r for r in records('rq3_benchmark_summary') if r['workload'].startswith('join') and r['cores']=='4' and float(r['fraction'])==1]
    pairs=[]
    for mode in ('size_scaling','core_scaling'):
        d,p=[float(next(r['t_exec_median_sec'] for r in joins if r['mode']==mode and r['engine']==e)) for e in ('duckdb','spark')]
        pairs.extend(local(f'{x:.2f}') for x in (d,p,p/d))
    expect('Tại 4 lõi và toàn bộ',['4',*pairs,local(runs[0]['row_count'])])


def local(x):
    def replace(m):
        if m.string[:m.start()].endswith(('e-','e+')):
            return m[0]
        n,sep,digits=m[0].partition('.')
        return f'{int(n):,}'.replace(',','.')+(','+digits if sep else '')
    return re.sub(r'(?<![\w.])\d+(?:\.\d+)?(?=e[+-]|[^\w.]|$)',replace,str(x).strip())


def mutation_tests(flat,chunks):
    # Exercise the same ordered comparison used on the extracted PDF. No file writes.
    cases=[('4,3230','5,3230'),('0,052836','0,002836'),('15,39','15,38'),
           ('11.811,199502','11.811,199503'),('4,323013','4,323014'),
           ('22,9643','22,9644'),('1.014,9528','1.014,9529'),
           ('PageRankMCR978','PageRankRT978'),('PageRankRT977','PageRankMCR977')]
    for old,new in cases:
        modified=flat.replace(old,new,1)
        check(modified!=flat and discrepancy(modified,chunks) is not None,'mutation '+old)
    swapped=flat.replace('PageRankMCR978','PageRankRT978').replace('PageRankRT977','PageRankMCR977')
    check(swapped!=flat and discrepancy(swapped,chunks) is not None,'5.9 swapped telemetry labels')


def equivalent(candidate,ref):
    return candidate['row_count']==ref['row_count'] and all(
        math.isclose(candidate[k],ref[k],rel_tol=1e-6,abs_tol=1e-6)
        for k in ('checksum','secondary_checksum'))


def raw_checksum_matches(row,run):
    return row['checksum']==('' if run.get('checksum') is None else str(run['checksum']))


def quality_cells(markdown,grid,paragraphs):
    fields=dict(re.findall(r'^\| ([^|]+?) \| ([^|]+?) \|',markdown,re.M))
    def value(field):
        return local(fields[field].strip('`'))
    for idx,field in enumerate(['Raw Call Rows','Exact Duplicates Collapsed',
            'Candidate `(traceid, rpcid)` Groups','Canonical Calls','Paired Two-Sided Calls',
            'Endpoint-Repaired Paired Calls','Ambiguous Groups (Excluded)']):
        check(grid[idx][1]==value(field),'5.1 Markdown '+field)
    check(grid[0][2]=='Dòng nguồn trên '+value('Provenance: `partition_count`')+' phân vùng','5.1 partitions')
    check(grid[3][2]=='Lời gọi, phủ '+value('Canonical Group Coverage')+' nhóm','5.1 coverage')
    check(grid[6][2]=='Nhóm, gồm '+value('Ambiguous Rows (Excluded)')+' dòng','5.1 excluded rows')
    for idx,field in enumerate(['Canonical Sentinel-Endpoint Calls','Canonical Self-Loop Calls',
            'Canonical Invalid-Duration Calls','Structurally Complete Traces','Incomplete or Ambiguous Traces'],7):
        ratio=re.fullmatch(r'(\d+\.\d+%) \((\d+)/(\d+)\)',fields[field])
        total='Canonical Calls' if idx<10 else 'Total Traces'
        unit='Lời gọi, ' if idx<10 else 'Trace, '
        check(ratio is not None and ratio[3]==fields[total] and
              grid[idx][1:]==[local(ratio[2]),unit+local(ratio[1])],'5.1 Markdown '+field)
    excluded=int(fields['`no_canonical_calls`'])
    check(grid[12][1]==local(excluded) and grid[13][1]==local(int(fields['Total Traces'])-excluded),'5.1 Gold')
    section=markdown.split('### Call Ambiguity Reasons')[1].split('##')[0]
    reasons=dict(re.findall(r'`([^`]+)` \| (\d+)',section))
    check(len(reasons)==10 and sum(map(int,reasons.values()))==int(fields['Ambiguous Groups (Excluded)']),'reason totals')
    line=' '.join(p for p in paragraphs if p.startswith(('Bảng nguyên nhân','Trong các nhóm mơ hồ')))
    templates={
        'interface_conflict':'(interface_conflict) chiếm {} nhóm',
        'multiplicity_gt_2':'(multiplicity_gt_2) xuất hiện ở {} nhóm',
        'non_two_sided_multiplicity':'{} nhóm lặp không tạo thành cặp (non_two_sided_multiplicity)',
        'rpctype_conflict':'{} nhóm có xung đột giao thức (rpctype_conflict)',
        'callee':'(callee, {})','caller':'(caller, {})'}
    for field,count in reasons.items():
        key=field.split("'")[1] if "'" in field else field
        pair=templates.get(key,key+' ({})').format(local(count))
        check(len(re.findall(r'(?<![\d.])'+re.escape(pair),line))==1,'reason '+key)
    check('đúng '+value('Ambiguous Groups (Excluded)')+' nhóm' in line,'reason narrative total')


def audit(main,content=None):
    flat=compact(main)
    chunks,tables,paragraphs=content or structure()
    problem=discrepancy(flat,chunks)
    check(problem is None,problem)
    pending={k:list(v) for k,v in tables.items() if (k.startswith('5.') and k!='5.1') or k.startswith('A.')}

    def rowcheck(key,*values):
        actual=pending[key].pop(0)
        for j,(a,b) in enumerate(zip(actual,values,strict=True)):
            check(a==local(b),f'{key} {actual[:2]} column {j+1}: {a} vs {b}')

    headers=[
        'Đại lượng|Số lượng|Đơn vị và phạm vi',
        'Phân vùng|Dòng|Có mã trace|Trace|Liên vùng|P50|P95|P99|Tối đa',
        'Họ|Số biến|Log hợp lý|AIC|KS|Tham số','Phạm vi|Dịch vụ|Cạnh hoặc dòng|Đơn vị đếm','Đồ thị|Đỉnh|Cạnh|Bậc TB|Cực đại|Gini|Top 5%',
        'Tập trace|Số trace|Cỡ TB|P95|Sâu TB|Độ lệch chuẩn','Phân vùng|Số trace|Kích thước TB|Độ sâu TB',
        'Tầng|Số DV|PR giữa|MCR TB|MCR giữa|RT TB|RT giữa|CPU|RAM','Trung tâm|Telemetry|Số DV|ρ|p|p Holm',
        'Điều kiện|Dòng còn|Dòng loại|Dịch vụ còn|Dịch vụ loại','Mô hình|MAE (ms)|RMSE (ms)|sMAPE (%)',
        'Mô hình|Macro MAE|Macro RMSE|MAE đột biến|RMSE đột biến',
        *(['Cặp|ΔMAE|Cận dưới|Cận trên|p gốc|p Holm|r']*2),
        'Tác vụ|Tỷ lệ|PySpark|DuckDB|Pandas','Việc|Hệ|Lõi|Init|Trung vị|IQR|RSS|Đĩa|Dòng|S',
        'Trung tâm|Telemetry|Số DV|ρ|p|p Holm','Việc|Hệ|Tỷ lệ|Init|Trung vị|IQR|RSS|Đĩa|Dòng']
    for key,header in [('3.1','Ký hiệu|Diễn giải và cách đọc'),('4.5','rpctype|Ký hiệu|Loại tương tác'),
                       *zip([f'5.{i}' for i in range(1,17)]+['A.1','A.2'],headers,strict=True)]:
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
        rowcheck('5.3',label,r['n_params'],format(float(r['log_likelihood']),'.2f'),format(float(r['aic']),'.2f'),r['discrete_ks'],r['params'])
        equal(m,r,'model n_params log_likelihood aic discrete_ks converged')
        equal(m['params'],dict(x.split('=') for x in r['params'].split('; ')),' '.join(m['params']))
    for i,r in enumerate(records('luo_2021_comparison')):
        if r['metric'].startswith('Communication'):
            labels=['HTTP chiếm','IP(S2D)','HTTP','IP(S2M)','MQ','RPC','IP(S²)']
            for label,v in zip(labels,re.findall(r'\d+\.\d+%',r['ie212_observed']),strict=True):
                contextual('Hình 5.2 dùng',label,v.replace('.',','))
        else:
            for key in ('ie212_observed','luo_2021_reference'):
                check(local(r[key]) in ' '.join(paragraphs+sum(tables['6.3'],[])),r['metric']+key)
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
            rowcheck('5.5',{'full_graph':'Toàn phần','stateless_only':'Bỏ db/mc'}[r['variant']],*vals)
        elif i<5:
            rowcheck('5.6',{'all_traces':'Còn lời gọi','structurally_complete':'Hoàn chỉnh','clean_traces':'Sạch'}[r['variant']],*([a,'–','–','–','–'] if i==4 else vals))
        else:
            rowcheck('5.7',*vals)
        equal(obj,dict(zip(keys.split(),vals)),keys)
    for name,field,offset in [('tier_telemetry','tier_summary',1),('telemetry_correlation','correlations',2)]:
        for r,obj in zip(records('rq1_centrality_'+name),tel[field],strict=True):
            keys=list(r)[:9 if offset==1 else 6]
            equal(obj,r,' '.join(keys))
            if offset==1:
                tier={'top_10pct_pagerank':'Đầu','middle_40pct_pagerank':'Giữa','bottom_50pct_pagerank':'Cuối'}
                rowcheck('5.8',tier[r['tier']],*(r[k] for k in keys[1:]))
            else:
                central={'pagerank':'PageRank','in_degree':'Bậc vào','out_degree':'Bậc ra','kcore':'K-core','approx_betweenness':'Trung gian'}
                measure={'mean_rt_ms':'RT','mean_mcr':'MCR','mean_mem':'RAM','mean_cpu':'CPU','mean_host_cpu':'CPU máy','p95_minute_rt_ms':'P95 RT phút'}
                rowcheck('A.1',central[r['centrality_metric']],measure[r['telemetry_metric']],*(r[k] for k in keys[2:]))
                if r['telemetry_metric'] in ('mean_mcr','mean_rt_ms'):
                    rowcheck('5.9',central[r['centrality_metric']],measure[r['telemetry_metric']],*(r[k] for k in keys[2:]))

    cohort=source('cohort_loss')
    contextual('Ở bước 3',number(cohort['after_exclude_warmup']),'dòng của',
               number(cohort['after_exclude_warmup_service_count']),'dịch vụ')
    check(cohort['dropped_warmup_services']==0,'warmup service loss')
    contextual('Ở bước 3',number(cohort['after_feature_set_A_service_count']))
    contextual('Ở bước 3',local(records('rq2_metrics_summary')[0]['spike_rows']),'dòng dịch vụ–phút đột biến')
    split=source('split_boundaries')
    train=source('training_summary')
    ev=source('rq2_evaluation_summary')
    # Enforce strict chronological order and exact label binding for split boundaries
    check(split['min_target_minute'] < split['graph_warmup_end_minute'] < split['train_end_minute'] < split['val_end_minute'] < split['max_target_minute'], 'split boundary order')
    split_para = next((x for x in paragraphs if x.startswith('Hệ thống dựng lưới')), '')
    for key, val in split.items():
        contextual('Hệ thống dựng lưới', number(val))
    check(f"({number(split['min_target_minute'])}–{number(split['max_target_minute'])} ms)" in split_para, 'split full window span')
    check(f"train ({split['train_minute_count']} phút, ≤ {number(split['train_end_minute'])} ms" in split_para, 'split train_end_minute label')
    check(f"{split['warmup_minute_count']} phút đầu ≤ {number(split['graph_warmup_end_minute'])} ms" in split_para, 'split warmup_end_minute label')
    check(f"validation ({split['val_minute_count']} phút, ≤ {number(split['val_end_minute'])} ms)" in split_para, 'split val_end_minute label')
    check(f"test ({split['test_minute_count']} mốc, ≤ {number(split['max_target_minute'])} ms)" in split_para, 'split test_end_minute label')
    # Direct bindings for PageRank damping, data_dictionary value type, Streamlit version, and Ridge outlier
    damping_str = format(g['centrality_metadata']['pagerank_damping'], '.2f').replace('.', ',')
    contextual('Trong PageRank', f'α = {damping_str}')
    contextual('Về cấu trúc đồ thị', f'α = {damping_str}')
    dd_text = (ROOT/'docs/data_dictionary.md').read_text('utf8')
    check('| value | float64 |' in dd_text and any(r[:2]==['value','float64'] for r in tables.get('4.3',[])), '4.3 value float64')
    req_text = (ROOT/'requirements.txt').read_text('utf8')
    m_st = re.search(r'streamlit==([\d.]+)', req_text)
    check(m_st is not None, 'requirements streamlit version')
    if m_st:
        contextual('Để phục vụ tra cứu', f'Streamlit {m_st.group(1)}')
        contextual('Máy Acer Aspire', f'Streamlit {m_st.group(1)}')
    contextual('Wilcoxon dùng cả', '675 trên 1.187 dịch vụ')
    contextual('Wilcoxon dùng cả', '+0,0582 ms')
    contextual('Wilcoxon dùng cả', '−59.197,92 ms')
    rowcheck('5.10','Ban đầu',cohort['total_rows'],'–',cohort['total_service_count'],'–')
    for label,keep,drop,services in [
        ('Nhãn hợp lệ','after_valid_target','invalid_target','after_valid_target'),
        ('Sau khởi động','after_exclude_warmup','warmup','after_exclude_warmup'),
        ('Lịch sử A','after_feature_set_A','missing_A','after_feature_set_A'),
        ('Đồ thị B','after_feature_set_B','missing_B','after_feature_set_B'),
        ('Đồng trú C','after_feature_set_C_common_cohort','missing_C','common_cohort')]:
        rowcheck('5.10',label,cohort[keep],cohort['dropped_'+drop],cohort[services+'_service_count'],cohort['dropped_'+drop+'_services'])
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
    contextual('Các tham số thực nghiệm','6 GiB')
    contextual('Về dự báo độ trễ',format(min(float(x['pooled_mae']) for x in metrics),'.4f').replace('.',',')+' ms')
    for r,m in zip(metrics,ev['metrics_summary'],strict=True):
        equal(m,r,' '.join(list(r)[:-1]))
        key=r['model_name'],r['feature_set']
        fit=models[key]
        check(fit['test_mae']==m['pooled_mae'] and fit['test_rmse']==m['pooled_rmse'],str(key))
        name={'lightgbm':'LGB','ridge':'Ridge'}.get(key[0],key[0].replace('moving_average_','MA '))+' '+key[1].replace('baseline','').replace('B_dynamic','Bđ')
        rowcheck('5.11',name,r['pooled_mae'],r['pooled_rmse'],r['pooled_smape'])
        rowcheck('5.12',name,r['macro_mae'],r['macro_rmse'],r['spike_mae'],r['spike_rmse'])
        for k in ['test_rows','eligible_services','spike_rows']:
            contextual('Thứ hạng theo MAE Macro' if k=='spike_rows' else 'Phễu lọc Common',number(m[k]))
    for r,m in zip(records('rq2_ablation_tests'),ev['ablation_tests'],strict=True):
        equal(m,r,' '.join(list(r)[:-1]))
        contextual('Mỗi cặp gồm',number(m['n_paired_services']))
        rowcheck({'lightgbm':'5.13','ridge':'5.14'}[r['model_name']],(r['base_set']+'→'+r['extended_set']).replace('B_dynamic','Bđ'),*list(r.values())[4:10])
    ext=ev['super_service_extension']
    for k in ['super_service_count','train_rows','test_rows']:
        contextual('Ở nhánh mở rộng',number(ext[k]))
    for k in ['mean_calls_per_service_minute','binomial_p95_prob_ci_halfwidth','p95_mae_ms','p95_rmse_ms','alert_pr_auc','alert_precision','alert_recall','alert_f1','alert_positive_rate','alert_rate','alert_quantile']:
        fmt='.2f' if k=='mean_calls_per_service_minute' else '.0%' if k=='alert_quantile' else '.2%' if k.endswith('_rate') else '.4f'
        contextual('Ở nhánh mở rộng',format(ext[k],fmt).replace('.',','))
    contextual('Nhánh P95 dùng','tập C ('+str(models['lightgbm','C']['n_features'])+' biến)')
    contextual('PR-AUC =',f"PR-AUC = {ext['alert_pr_auc']:.4f} và Precision = {ext['alert_precision']:.4f}".replace('.',','))
    for prefix in ['PR-AUC =','Về dự báo độ trễ']:
        contextual(prefix,format(ext['alert_positive_rate'],'.2%').replace('.',','))
    for r in metrics:
        if r['model_name']=='ridge' and r['feature_set']=='A_id':
            for field in ('pooled_rmse','pooled_mae'):
                contextual('Wilcoxon dùng cả',local(r[field]),'ms')
    delta=next(r['pooled_delta_mae'] for r in records('rq2_ablation_tests')
               if (r['model_name'],r['base_set'],r['extended_set'])==('ridge','A','A_id'))
    contextual('Wilcoxon dùng cả',local(delta).replace('-','−'),'ms')
    bench=source('rq3_summary')
    contextual('Máy Acer',bench['host_logical_cpus'],'CPU logic (host_logical_cpus)')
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
        rowcheck('5.16' if core else 'A.2',work,engine,r['cores'] if core else format(float(r['fraction']),'.0%'),r['t_init_sec'] or '–',r['t_exec_median_sec'] or 'OOM',r['t_exec_iqr_sec'] or '–',r['peak_rss_mb'],r['spill_mb'],r['row_count'] or '–',*([r['speedup']] if core else []))
    summary=records('rq3_benchmark_summary')
    for key,label in [('aggregate_metrics','Chỉ số'),('join_metrics_resources_host','Ghép'),('aggregate_edges','Cạnh')]:
        for fraction in (0.1,1):
            by_engine={r['engine']:r['t_exec_median_sec'] or 'OOM' for r in summary if r['mode']=='size_scaling' and r['workload']==key and float(r['fraction'])==fraction}
            rowcheck('5.15',label,format(fraction,'.0%'),*(by_engine[e] for e in ['spark','duckdb','pandas']))
    raw=records('rq3_benchmark_raw')
    passed=[m for m in runs if m['status']=='ok']
    contextual('Mỗi cấu hình trong 45',len(passed),'cấu hình đạt có',len(passed[0]['run_durations_sec']),'lượt đo')
    contextual('Mỗi cấu hình trong 45',len(runs)-len(passed),'cấu hình Pandas trên 1 lõi, watchdog dừng sau 1 lượt')
    refs={(r['workload'],r['fraction']):r for r in passed
          if r['mode']=='size_scaling' and r['engine']=='duckdb'}
    check(set(refs)=={(r['workload'],r['fraction']) for r in checks},'equivalence coverage')
    for m in passed:
        ref=refs[m['workload'],m['fraction']]
        check(equivalent(m,ref),'recomputed equivalence '+str((m['mode'],m['engine'],m['workload'],m['fraction'],m['cores'])))
        if m['mode']=='size_scaling' and m['workload'].startswith('join') and m['fraction']==1:
            cell=tables['6.4'][2 if m['engine']=='duckdb' else 3]
            check(local(format(m['t_exec_median_sec'],'.2f'))+' s' in cell[1],'6.4 join time')
    index=0
    for m in runs:
        durations=m['run_durations_sec'] if m['status']=='ok' else [None]
        check(len(durations)==(3 if m['status']=='ok' else 1),'repetitions')
        for j,duration in enumerate(durations):
            r=raw[index]
            check(raw_checksum_matches(r,m),f'raw checksum row {index}')
            equal(m,r,'mode engine workload fraction cores status t_init_sec peak_rss_mb spill_mb row_count')
            equal(dict(run_index=j,duration_sec=duration),r,'run_index duration_sec')
            index+=1
    check(len([r for r in runs if r['mode']=='size_scaling'])==36,'size matrix')
    check(len([r for r in runs if r['mode']=='core_scaling'])==16,'core matrix')
    check(all(r['cores']==1 and r['mode']=='size_scaling' for r in runs if r['engine']=='pandas'),'Pandas scope')
    check(index==len(raw),'raw run count')
    quality=(ROOT/'reports/data_quality/data_quality_v1.md').read_text('utf8')
    quality_cells(quality,tables['5.1'],paragraphs)
    def count(label):
        return int(re.search(re.escape(label)+r' \| (\d+)',quality)[1])
    hardware=(ROOT/'docs/resources.md').read_text('utf8')
    for token in ['Acer Aspire AL15-41P','AMD Ryzen 7 5700U','WSL2','Ubuntu 24.04','275.42 GiB','200.00 GiB','15.39 GiB','16 CPUs','8 physical cores / 16 logical processors']:
        check(token in hardware,'resources '+token)
        if token=='15.39 GiB':
            continue
        contextual('Máy Acer',{'16 CPUs':'16 CPU logic','8 physical cores / 16 logical processors':'8 lõi vật lý và 16 luồng','Ubuntu 24.04':token}.get(token,token.replace('.',',')))
    contextual('Mỗi cấu hình trong 45','15,39 GiB')
    contextual('Mỗi cấu hình trong 45','1,15 × 6 GiB ≈ 7.066 MiB')
    contextual('Về hiệu năng công cụ','1,18–1,97 lần')
    contextual('Về hiệu năng công cụ','15.497 MiB')
    obs=records('rq1_observed_dependencies')[0]
    meta=g['centrality_metadata']
    services=meta['node_count']
    contextual('Nhóm xem dịch vụ', (services*5+99)//100,'dịch vụ')
    for j,(n,e) in enumerate([(obs['services'],obs['directed_edges']),(count('Unique Call Services'),g['edge_count']),
            (services,sens['topology_variants'][0]['edge_count']),(services,meta['directed_edge_count']),
            (count('Overlapping Services'),'–'),(tel['matched_service_count'],'–'),*( (r['n_matched'],'–') for r in records('rq1_centrality_telemetry_correlation')[:2])]):
        row=pending['5.4'].pop(0)
        check(row[1:3]==[local(n),local(e)],'5.4 row '+str(j))
    for i in range(1,9):
        check(sum(p.endswith(f'(3.{i})') for p in paragraphs)==1,'equation '+str(i))
    check(not any(pending.values()),'extra rows')

def source_mutations(main):
    """Simulate matching errors in both deliverables. Require source-specific failures."""
    global checked
    chunks,tables,paragraphs=structure()
    quality=(ROOT/'reports/data_quality/data_quality_v1.md').read_text('utf8')
    for original,changed,expected in [
            ('9064512','9064513','5.1 Markdown Exact Duplicates Collapsed'),
            ('91691','111012','reason endpoint_conflict')]:
        altered=quality.replace(original,'__swap__').replace(changed,original).replace('__swap__',changed)
        before=len(errors)
        quality_cells(altered,tables['5.1'],paragraphs)
        detected=expected in errors[before:]
        del errors[before:]
        check(detected,'Markdown mutation '+original)
    run=source('rq3_summary')['size_scaling_results'][0]
    check(not raw_checksum_matches({'checksum':'0'},run),'mutation raw checksum')
    for key in ('checksum','secondary_checksum','row_count'):
        check(not equivalent({**run,key:0},run),'mutation equivalence '+key)
    for old,new,prefix in [('PR-AUC = 0,0791','PR-AUC = 0,8791','PR-AUC ='),
                           ('tập C (76 biến)','tập C (75 biến)','Nhánh P95 dùng'),
                           ('W⁺ − W⁻','W⁻ − W⁺','formula 7'),
                           ('516,36 s','216,36 s','6.4 join time'),
                           ('L. Page','X. Page','IEEE [14]'),
                           ('3 lượt đo','7 lượt đo','Mỗi cấu hình trong'),
                           ('630.602 dòng của 1.213','630.602 dòng của 1.206','Ở bước 3'),
                           ('Hình 5.2 dùng toàn bộ 2.079.687','Hình 5.2 dùng toàn bộ 279.747','protocol shares'),
                           ('Tích ck','Tích cλ','3.1 comparison'),
                           ('RPC','XX','4.5 comparison'),
                           ('ambiguous_zero (111.012), endpoint_conflict (91.691)',
                            'ambiguous_zero (91.691), endpoint_conflict (111.012)','reason endpoint_conflict'),
                           ('4,3230','5,3230','Về dự báo độ trễ'),
                           ('275,42 GiB','275,40 GiB','Máy Acer'),
                           ('15.436','15.435','reason timestamp'),
                           ('6.507.729,36','6.507.729,37','5.3 '),
                           ('1.014,9528','1.014,9529','A.2 '),
                           ('34.847','34.846','5.4 '),
                           ('0,052836','0,002836','Khi LightGBM chuyển'),
                           ('4,323013','5,323014','5.11 '),
                           ('0,392404','0,392405','5.9 '),
                           ('9.064.512','9.064.511','5.1 '),
                           ('11.811,199502','11.811,199503','Với Ridge, bước'),
                           ('MCR','RT','5.9 '),
                           ('380.774.832','380.774.833','MSRTQps chứa'),
                           ('0,392404','0,792404','6.3 '),
                           ('0,052836','-0,052836','Khi LightGBM chuyển'),
                           ('khối 15 phút','khối 55 phút','Ngưỡng đột biến'),
                           ('khối 15 phút','khối 15 giây','Ngưỡng đột biến'),
                           ('MAE (ms)','MAE (s)','5.11 headers'),
                           ('13,50%','13,50 ms','5.1 Sentinel'),
                           ('4,6346','4,6347','6.3 '),
                           ('1.765.933','1.765.934','6.3 '),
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
