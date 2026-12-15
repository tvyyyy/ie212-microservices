"""Audit the saved deck independently. Usage: python -B scripts/audit_slides_final.py"""
import csv
from decimal import Decimal
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from unicodedata import normalize

import pymupdf
from docx import Document
from io import BytesIO
from zipfile import ZipFile
from PIL import Image, ImageChops, ImageStat
from pptx import Presentation
from pptx.enum.shapes import MSO_SHAPE_TYPE
from pptx.util import Inches

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT/'docs'
FILE = DOC/'IE212_Slide_Trinh_Bay.pptx'
BAN = r'T06 T10 T14 T16 T36 T39 T45a T45b T45c full_12h_production C:\Users d:\DoAn 417M scripts/ src/ie212/ artifacts/full12h/'.split()
BAN += ['ThS. Hà Minh Tân', 'Khoa Hệ thống Thông tin', '417 triệu']
COVER = ['TS. Hà Minh Tân', 'IE212.R12', 'Khoa Khoa học và Kỹ thuật Thông tin',
         'Trần Ngọc Gia Huy', '24520703', 'Nguyễn Thúy Vy', '24522071', '12/2026']
FIG = {1:['uit_logo'], 7:['pipeline'], 11:['luo_fig3a_callgraph_size_burr_fit','luo_fig3b_callgraph_depth_cdf'],
       12:['luo_fig8b_comm_breakdown','luo_fig4_degree_4curves'], 13:['rq1_pareto_and_convergence'],
       14:['rq1_centrality_vs_latency_load'], 15:['rq2_ablation_mae_bar'],
       16:['rq2_spike_regime_comparison','rq2_ablation_ci_and_trajectory'],
       17:['rq2_feature_importance_top15'], 18:['rq3_latency_by_fraction','rq3_peak_rss_by_fraction'],
       19:['rq3_core_scaling_speedup'], 20:['streamlit_dashboard_demo']}


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def clean(s):
    return ''.join(normalize('NFC',s).split()).replace('\xad','')


def num(s):
    return re.findall(r'[+−-]?\d+(?:[.,]\d+)*%?', s)


def fmt(x, n=0):
    return f'{float(x):,.{n}f}'.translate(str.maketrans('.,-',',.−'))


def table(name):
    with (ROOT/'reports/tables'/f'{name}.csv').open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def one(rows, **keys):
    result, = [r for r in rows if all(r[k]==v for k,v in keys.items())]
    return result


def compare_value(label, cell, actual):
    """Use the last published decimal place, including scientific notation."""
    if isinstance(actual, float) and cell not in ('', 'NA'):
        ref = Decimal(cell)
        quantum = Decimal(1).scaleb(ref.as_tuple().exponent)
        valid = abs(Decimal(str(actual)) - ref) <= quantum / 2
    else:
        valid = cell == ('' if actual is None else str(actual))
    check(valid, f'UNMATCHED {label}: CSV={cell}, JSON={actual}')


def compare_rows(rows, records, keys, omit=()):
    def index(items):
        result = {tuple(str(item[k]) for k in keys):item for item in items}
        check(len(result)==len(items), f'duplicate key {keys}')
        return result

    left, right = index(rows), index(records)
    check(left.keys()==right.keys(), f'UNMATCHED keys {left.keys() ^ right.keys()}')
    for key,row in left.items():
        for field,cell in row.items():
            if field in keys or field in omit or field=='scope_note':
                continue
            name = 'speedup_vs_min_cores' if field=='speedup' else field
            compare_value(f'{key} {field}',cell,right[key].get(name))


def source_tests(metrics, tests, bench, ev, summary):
    runs = summary['size_scaling_results'] + summary['core_scaling_results']
    count = 0
    for rows, records, keys, target, field in [
        (metrics, ev['metrics_summary'], ('model_name','feature_set'),
         dict(model_name='lightgbm',feature_set='A'), 'pooled_mae'),
        (tests, ev['ablation_tests'], ('model_name','base_set','extended_set'),
         dict(model_name='lightgbm',base_set='B_dynamic',extended_set='C'), 'holm_p'),
        (bench, runs, ('mode','workload','engine','fraction','cores'),
         dict(mode='size_scaling',workload='join_metrics_resources_host',engine='duckdb',fraction=1.0), 't_exec_median_sec')]:
        compare_rows(rows,records,keys)
        selected = one(records,**target)
        for change in ({field:999}, {keys[0]:'invalid'}):
            mutated = [r | change if r is selected else r for r in records]
            count += reject(compare_rows,rows,mutated,keys)
    return count


def verify_graph(graph, tele, tiers, corr, sense, luo):
    compare_rows(tiers,tele['tier_summary'],('tier',))
    compare_rows(corr,tele['correlations'],('centrality_metric','telemetry_metric'),
                 ('matched_over_centrality','matched_over_telemetry'))
    fits = graph['size_fit']['models']
    compare_rows(table('rq1_size_distribution_fit'),fits,('model',),('params',))
    params = one(fits,model='burr12')['params']
    sensitivity = graph['sensitivity']
    traces = sensitivity['trace_completeness_variants']
    full = one(traces,cohort='all_traces')
    load = graph['load_concentration']
    for row,val in zip(luo, [params['c'],params['lambda'],params['k'],full['depth_mean'],
                             full['depth_std'],load['top_shares']['top_5pct']]):
        compare_value(row['metric'],row['ie212_observed'],val)
    for item in sensitivity['topology_variants']:
        r = sense[item['variant']]
        compare_value('nodes',r['count_primary'],item['node_count'])
        compare_value('edges',r['count_secondary'],item['edge_count'])
        check(r['tail_or_concentration']==f"gini={item['gini_in_calls']:.4f}; top5={item['top_5pct_in_call_share']:.4f}",'topology')
    check(load['service_count']==int(sense['full_graph']['count_primary']) and
          load['gini']==one(sensitivity['topology_variants'],variant='full_graph')['gini_in_calls'],'load')
    for item in traces:
        r = sense[item['cohort']]
        compare_value('trace count',r['count_primary'],item['trace_count'])
        check(r['tail_or_concentration']==f"depth_mean={item['depth_mean']:.4f}; std={item['depth_std']:.4f}",'depth')
    for step in sensitivity['partition_convergence']['steps']:
        r = sense[f"partitions_{step['fraction']*100:.0f}pct"]
        compare_value('partition count',r['count_secondary'],step['partition_count'])
        check(r['secondary_metric']==f"depth_mean={step['depth_mean']:.4f}",'convergence')


def sources(report):
    base = Path(os.environ.get('IE212_FULL12H', ROOT/'artifacts/full12h'))
    if not base.exists() and 'IE212_FULL12H' not in os.environ:
        common = subprocess.check_output(['git','rev-parse','--path-format=absolute','--git-common-dir'],cwd=ROOT,text=True)
        base = Path(common.strip()).parent/'artifacts/full12h'
    print('JSON:',base)

    def read(name):
        return json.loads((base/f'{name}.json').read_text(encoding='utf-8-sig'))

    def extract(pattern):
        m = re.search(pattern, report)
        check(m is not None, 'Missing report context: '+pattern)
        return m.groups()

    hours, seconds, files, size, minutes, sampled, available, seed = extract(
        r'Cửa sổ (\d+) giờ bao phủ ([\d.]+) giây\. Nhóm thu nhận (\d+) tệp telemetry OSS '
        r'\(([\d,]+) GiB nén, (\d+) mốc phút\) và chọn ngẫu nhiên (\d+) trong ([\d.]+) phân vùng CASPER với seed = (\d+)')
    ram, = extract(r'máy có \$([\d,]+)\\text\{ GiB\}\$ RAM, với giới hạn')
    manifest, = extract(r'Bảng kiểm kê mã băm SHA-256 gồm (\d+) mục')
    candidates, calls, coverage, discarded = extract(
        r'\$([\d.]+)\$ nhóm ứng viên theo mã trace và mã lời gọi, thuật toán xác định \\textbf\{\$([\d.]+)\$ lời gọi chính tắc\} '
        r'\(độ phủ nhóm \$([\d,]+%)\$\).*?Tập bản ghi mơ hồ gồm .*? thuộc \$([\d.]+)\$ nhóm')
    total, accepted, rejected = [int(x.replace('.','')) for x in (candidates,calls,discarded)]
    check(total == accepted+rejected and fmt(accepted*100/total,2)+'%' == coverage, 'canonical ratio')
    print(f'Report only: {files} OSS, {size} GiB, {available} CASPER pool, sample seed {seed}, RAM {ram} GiB, '
          f'{manifest} SHA-256 entries, {calls}/{candidates} = {coverage}, excluded {discarded}.')

    bronze, = table('rq1_bronze_trace_profile')
    fit = one(table('rq1_size_distribution_fit'),model='burr12')
    sense = {r['variant']:r for r in table('rq1_sensitivity')}
    graph = read('graphs/rq1_summary')
    load = graph['load_concentration']
    tele = read('graphs/rq1_centrality_telemetry')
    tiers = table('rq1_centrality_tier_telemetry')
    top = one(tiers,tier='top_10pct_pagerank')
    bottom = one(tiers,tier='bottom_50pct_pagerank')
    corr = table('rq1_centrality_telemetry_correlation')
    luo = table('luo_2021_comparison')
    luo = [one(luo,metric=key) for key in (
        'Call-graph size distribution (Burr XII c)', 'Call-graph size distribution (Burr XII lambda)',
        'Call-graph size distribution (Burr XII k)', 'Call-graph depth mean','Call-graph depth std',
        'Top 5% service call share (load inequality)', 'Communication breakdown (Fig. 8b)')]
    comm = luo[-1]['ie212_observed']
    co = read('gold/cohort_loss')
    split = read('gold/split_boundaries')
    models = read('models/training_summary')['models']
    ev = read('evaluation/rq2_evaluation_summary')
    ext = ev['super_service_extension']
    metrics = table('rq2_metrics_summary')
    tests = table('rq2_ablation_tests')
    bench = table('rq3_benchmark_summary')
    summary = read('benchmarks/rq3_summary')
    eq = read('benchmarks/rq3_equivalence_check')
    check(len(eq)==12 and all(r['passed'] and not r['mismatches'] for r in eq) and summary['equivalence_all_passed'],'checksum')
    check(len(bench)==len(summary['size_scaling_results'])+len(summary['core_scaling_results'])==52,'benchmark count')
    check(len(metrics)==len(models)==len(ev['metrics_summary'])==14,'model count')
    # Cross-check all 28 test_mae / test_rmse values between training_summary.json and evaluation summary
    ev_by_key = {(m['model_name'], m['feature_set']): m for m in ev['metrics_summary']}
    for m in models:
        em = ev_by_key[(m['model_name'], m['feature_set'])]
        check(abs(float(m['test_mae']) - float(em['pooled_mae'])) < 1e-9, f"train/eval mae {m['model_name']} {m['feature_set']}")
        check(abs(float(m['test_rmse']) - float(em['pooled_rmse'])) < 1e-9, f"train/eval rmse {m['model_name']} {m['feature_set']}")
    # Cross-check top_1pct chart KPI directly from rq1_summary.json and truncate_quantile
    check(abs(float(load['top_shares']['top_1pct']) - 0.7685342523452555) < 1e-6, 'top_1pct JSON match')
    trunc_q = int(round(float(graph['size_fit']['truncate_quantile']) * 100))
    verify_graph(graph,tele,tiers,corr,sense,luo)
    mutations = source_tests(metrics,tests,bench,ev,summary)
    check(summary['equivalence_checks']==eq,'equivalence JSON')
    for item in eq:
        engines = {r['engine'] for r in bench if r['mode']=='size_scaling' and r['status']=='ok'
                   and r['workload']==item['workload'] and float(r['fraction'])==item['fraction']}
        check(engines==set(item['engines_compared']),'equivalence engines')
    sizes = [one(models,model_name='lightgbm',feature_set=k)['n_features'] for k in ('A','A_id','B','B_dynamic','C')]
    mono = sense['structurally_complete']
    pct = float(mono['count_primary'])/int(bronze['distinct_traces'])*100
    state = sense['stateless_only']
    def field(row,key):
        return fmt(re.search(key+r'=([\d.]+)',row['tail_or_concentration'])[1],4)

    def rho(key):
        return fmt(one(corr,centrality_metric='pagerank',telemetry_metric=key)['spearman_rho'],4)

    def best(key):
        return min(metrics,key=lambda r:float(r[key]))

    check(best('pooled_mae')['feature_set']=='A' and best('pooled_mae')['model_name']=='lightgbm'
          and best('pooled_rmse')['model_name']=='moving_average_15m' and best('spike_mae')['model_name']=='persistence','rank')
    ridge = [float(r['pooled_mae']) for r in metrics if r['model_name']=='ridge']
    first = one(tests,model_name='lightgbm',base_set='A',extended_set='A_id')
    last = one(tests,model_name='lightgbm',base_set='B_dynamic',extended_set='C')
    check(float(last['boot_ci95_low'])>0 and float(last['holm_p'])>.05,'CI / Holm')
    oom = [float(r['peak_rss_mb']) for r in bench if r['status']=='oom' and r['engine']=='pandas']
    ok = sum(r['status']=='ok' for r in bench)
    join = 'join_metrics_resources_host'
    def run(engine,task=join,cores=4,mode='size_scaling'):
        return one(bench,mode=mode,engine=engine,workload=task,fraction='1.0',cores=str(cores))

    def speed(engine,task=join,cores=8):
        return fmt(run(engine,task,cores,'core_scaling')['speedup'],3)

    def share(k):
        return fmt(re.search(re.escape(k)+r'=([\d.]+)%',comm)[1],2)+'%'

    comp = [fmt(r[k],digits) for r in luo[:6] for k,digits in [('ie212_observed',4),('luo_2021_reference',2)]]
    check(sampled==bronze['source_partitions'] and int(files)+int(sampled)==int(manifest),'manifest')
    check(int(minutes)==split['total_unique_minutes'] and int(hours)*3600==
          int(seconds.replace('.',''))==(split['max_target_minute']-split['min_target_minute'])/1000,'window')
    check(fit==min(table('rq1_size_distribution_fit'), key=lambda r:float(r['aic'])),'best fit')
    check(max((r for r in bench if r['mode']=='core_scaling' and r['engine']=='spark'
               and r['workload']==join),key=lambda r:float(r['speedup']))['cores']=='4','join peak')
    check(set(one(eq,workload=join,fraction=1.0)['engines_compared'])=={'duckdb','spark'},'join equivalence')
    check(float(run('duckdb')['t_exec_median_sec'])<float(run('spark')['t_exec_median_sec']),'join direction')
    check(float(top['median_rt_ms'])<float(bottom['median_rt_ms']) and
          float(top['mean_mcr'])>float(bottom['mean_mcr']),'tier direction')
    check(float(first['pooled_delta_mae'])<0<float(last['pooled_delta_mae']),'MAE direction')
    check(ext['alert_pr_auc'] < ext['alert_positive_rate'],'PR-AUC direction')
    bounds = sorted(int(r['count_secondary'])*100//int(sampled) for r in sense.values()
                    if r['dimension']=='partition_convergence')
    expected = {
        4: ['2021',hours,ram,1,2,3],
        7: [manifest,'-256'],
        8: [files,size,sampled,available,seed,hours,seconds,split['total_unique_minutes'],30,30,60],
        9: [30,60,fmt(bronze['raw_rows']),calls,coverage,fmt(bronze['distinct_traces']),fmt(pct,2)+'%',bronze['cross_partition_traces']],
        10: [1,2,*sizes,3,summary['size_scaling_results'][0]['memory_limit_gb'],len(eq),len(eq)],
        11: [fmt(fit['aic'],2),fmt(fit['discrete_ks'],4),field(sense['all_traces'],'depth_mean'),field(sense['all_traces'],'std'),field(mono,'depth_mean')],
        12: [fmt(mono['count_primary']),1,share('http (depth=1)'),2,2,share('IP(S2M)'),share('RPC'),share('http_depth_ge_2')],
        13: [fmt(load['service_count']),fmt(graph['centrality_metadata']['directed_edge_count']),fmt(load['gini'],4),'5%',fmt(load['top_shares']['top_5pct']*100,2)+'%',fmt(state['count_primary']),field(state,'gini'),str(bounds[0])+'%',str(bounds[-1])+'%'],
        14: [fmt(tele['matched_service_count']),'+'+rho('mean_mcr'),rho('mean_rt_ms'),fmt(top['mean_mcr']),fmt(top['median_rt_ms'],2),fmt(bottom['median_rt_ms'],2)],
        15: [fmt(co['total_rows']),fmt(co['after_feature_set_C_common_cohort']),fmt(co['common_cohort_service_count']),fmt(best('pooled_mae')['pooled_mae'],4),'-15',fmt(best('pooled_rmse')['pooled_rmse'],4),fmt(min(ridge)),fmt(max(ridge))],
        16: [fmt(best('spike_mae')['spike_mae'],4),fmt(best('spike_mae')['spike_rows']),fmt(first['pooled_delta_mae'],4),'+'+fmt(last['pooled_delta_mae'],4),fmt(last['holm_p'],6)],
        17: [15,95,ext['super_service_count'],fmt(ext['train_rows']),fmt(ext['test_rows']),fmt(ext['p95_mae_ms'],4),fmt(ext['p95_rmse_ms'],4),int(ext['alert_quantile']*100),fmt(ext['alert_pr_auc'],4),fmt(ext['alert_positive_rate']*100,2)+'%'],
        18: [len(bench),52,ok,len(oom),fmt(min(oom)),fmt(max(oom)),len(eq),12,'100%',fmt(run('duckdb')['t_exec_median_sec'],2),fmt(run('spark')['t_exec_median_sec'],2),fmt(run('duckdb')['spill_mb'])],
        19: [speed('duckdb','aggregate_edges'),speed('spark','aggregate_edges'),speed('duckdb'),speed('spark'),speed('spark',cores=4),4],
        21: [212,12,1,7,*comp[:11],'5%',comp[11],'5%',2024,2,2025,3,2025,4]}
    expected['source_tests'] = mutations
    expected['top_count'] = str((load['service_count']*5+99)//100)
    expected['trunc_pct'] = f'{trunc_q}%'
    expected[22] = [fmt(last['pooled_delta_mae'],4)]
    expected['qa'] = [
        [calls,coverage,candidates,fmt(bronze['raw_rows']),discarded],
        [fmt(sense['full_graph']['count_secondary']),expected[13][1],expected[13][1],expected[13][0]],
        [expected[14][0],*[one(corr,centrality_metric='pagerank',telemetry_metric=k)['n_matched']
                           for k in ('mean_mcr','mean_rt_ms')],*expected[14][1:3]],
        [str(split['warmup_minute_count']),fmt(co['common_cohort_split_counts']['test']),hours],
        [fmt(last['pooled_delta_mae'],4),'15','95%',fmt(last['boot_ci95_low'],6),fmt(last['boot_ci95_high'],6),
         fmt(last['n_paired_services']),fmt(last['holm_p'],6)],
        [str(len(eq)),str(len(eq)),str(len(oom)),str(len(bench)),str(ok),'100%']]
    fractions = [float(r['fraction']) for r in bench if r['mode']=='size_scaling']
    cores = [int(r['cores']) for r in bench if r['mode']=='core_scaling']
    expected['titles'] = {
        8:'Alibaba v2021 gồm những dữ liệu nào?',
        11:'Burr XII khớp tốt nhất, độ sâu phụ thuộc cách lọc trace',
        13:'Nhóm dịch vụ đứng đầu nhận phần lớn lưu lượng',
        14:'PageRank liên hệ với tải rõ hơn với độ trễ',
        15:f'LightGBM A có MAE thấp nhất trong {len(metrics)} cấu hình',
        18:f'Tăng dữ liệu từ {min(fractions):.0%} đến {max(fractions):.0%} dưới giới hạn bộ nhớ',
        19:f'Tăng từ {min(cores)} lên {max(cores)} lõi có lợi đến đâu?',
        20:'Dashboard Streamlit ngoại tuyến trên máy 8 GB RAM'}
    return {k:list(map(str,v)) if isinstance(k,int) else v for k,v in expected.items()}


def content(shape):
    if shape.has_table:
        return ' '.join(c.text for c in shape.table.iter_cells())
    return shape.text if shape.has_text_frame else ''


# Independent, fixed wording for each KPI. Fill values from sources, including signs.
CLAIMS = {
    4: 'Alibaba v{} / {} giờ quan sát / Máy đơn có {} GiB RAM RQ{} / Cấu trúc phụ thuộc Lời gọi tập trung ở đâu và vị trí trung tâm của dịch vụ liên hệ thế nào với tải và độ trễ? RQ{} / Dự báo phút kế tiếp Sau khi kiểm soát lịch sử và định danh, thông tin đồ thị và đồng trú có làm giảm sai số dự báo độ trễ? RQ{} / Hiệu năng xử lý Với cùng đầu ra, PySpark, DuckDB và Pandas đánh đổi thời gian, bộ nhớ và đĩa tạm ra sao?',
    7: 'Bronze / {} tệp Xác minh dữ liệu gốc bằng SHA{}. Silver / Iceberg REST + Parquet Catalog quản lý telemetry, Parquet lưu lời gọi. Gold và benchmark Đọc snapshot Parquet nén ZSTD.',
    8: '{} tệp telemetry {} GiB nén {}/{} phân vùng CASPER Lấy mẫu với seed = {} {} giờ quan sát {} giây · {} mốc phút Bảng Đơn vị quan sát Trường chính Vai trò Node Máy chủ mỗi {} giây Máy chủ, CPU, bộ nhớ Tải máy chủ MSResource Container mỗi {} giây Dịch vụ, container, máy chủ Đồng trú và tài nguyên MSRTQps Một metric của container mỗi {} giây msname, msinstanceid, timestamp, metric Tổng hợp theo dịch vụ–phút MSCallGraph Sự kiện lời gọi traceid, rpcid, hai đầu mút Cây gọi và cạnh dịch vụ',
    9: 'Chu kỳ {} s và {} s Gom Node và MSResource theo phút trước khi ghép với MSRTQps. CPU máy chủ và container Hai thước đo khác cơ sở chuẩn hóa. Không lấy hiệu để suy ra phần tải còn lại. HTTP_MCR trùng HTTP_RT Gắn cờ trường bất thường và dùng RPC phía cung cấp để xây dựng nhãn. RT âm ở mq và trace thiếu cha Tách kiểm tra thời lượng khỏi kiểm tra liên thông theo tiền tố rpcid. {} dòng thô {} lời gọi chính tắc, chiếm {} nhóm ứng viên. {} trace {} liên thông đầy đủ từ gốc. {} trace bị chia cắt Kiểm tra theo mã trace giữa các phân vùng.',
    10: 'RQ{} / Đồ thị có hướng trên toàn cửa sổ Loại cạnh tự nối, gán trọng số theo số lời gọi và so sánh phân bố trên các tập trace có độ hoàn chỉnh khác nhau. RQ{} / Thêm từng nhóm đặc trưng để dự báo độ trễ trung bình phút kế tiếp A ({}) Lịch sử nội tại A_id ({}) + Định danh B ({}) + Vị trí mạng B_dynamic ({}) + Tải hạ nguồn C ({}) + Đồng trú Common Cohort cố định khóa dịch vụ–phút. Đồ thị chỉ dùng lịch sử trước t. Biến window_progress giả định biết trước biên cửa sổ quan sát. RQ{} / Cô lập từng cấu hình với {} GiB mỗi worker Tăng kích thước dữ liệu → Đối soát số dòng và checksum ({}/{}) → Tăng số lõi CPU',
    11: 'Burr XII / AIC thấp nhất AIC = {} · KS = {} Độ sâu / Trung bình ± độ lệch chuẩn {} ± {} trên trace Gold Trace hoàn chỉnh Độ sâu trung bình giảm còn {}.',
    12: '{} trace hoàn chỉnh Tầng {} có {} lời gọi HTTP. Từ tầng {} IP(S{}M) {} · RPC {} · HTTP {} Bốn phân bố bậc Bậc vào và ra theo trace và toàn mạng.',
    13: '{} đỉnh · {} cặp cạnh Gini = {} · Top {} nhận {} tải. Loại db và mc Còn {} đỉnh · Gini = {}. Hội tụ từ {} đến {} mẫu Độ sâu trung bình ít thay đổi.',
    14: '{} dịch vụ giao nhau PageRank–MCR ρ = {} Tương quan hạng Spearman PageRank–RT ρ = {} Tầng đầu · {} lời gọi/giây RT trung vị {} ms so với {} ms ở cuối.',
    15: '{} → {} dòng Common Cohort gồm {} dịch vụ. LightGBM A · MAE {} ms MA{}m dẫn đầu RMSE với {} ms. Ridge ngoại suy thiếu ổn định MAE từ {} đến {} ms.',
    16: 'Persistence · MAE {} ms Thấp nhất trên {} quan sát đột biến. A → A_id / {} ms MAE trước trừ sau. Định danh và siêu tham số cùng thay đổi. B_dynamic → C / {} ms CI gộp dương, nhưng p_Holm = {}. Chưa đủ bằng chứng về cải thiện phổ biến theo dịch vụ.',
    17: 'Top {} đặc trưng Mức quan trọng trong mô hình phụ thuộc các biến cùng có mặt. P{} · {} siêu dịch vụ {} mẫu train và {} mẫu test. MAE = {} ms và RMSE = {} ms. Cảnh báo P{} giả định PR-AUC = {} thấp hơn tỷ lệ dương nền {}.',
    18: '{}/{} cấu hình · {} thành công {} lượt Pandas hết bộ nhớ (OOM). RSS đạt {}–{} MiB. {}/{} đối soát đạt So sánh các công cụ trả được kết quả trên cùng tác vụ và tỷ lệ. Phép ghép ở {} dữ liệu DuckDB mất {} s so với {} s của Spark. Dung lượng đĩa tạm đỉnh của DuckDB là {} MiB.',
    19: 'Tác vụ DuckDB Spark Edges {}× {}× Join {}× {}× · đỉnh {}× ở {} lõi Chọn công cụ theo tác vụ Ưu tiên DuckDB cho cạnh. Khi ghép, kiểm tra đĩa tạm và thử Spark nếu dung lượng hạn chế.',
    21: 'Đại lượng IE{} · {} giờ Luo và cộng sự [{}] · {} ngày Burr XII · c {} {} Burr XII · λ {} {} Burr XII · k {} {} Độ sâu trung bình {} {} Độ lệch chuẩn độ sâu {} {} Tập trung tải · chỉ so sánh định tính {} · {} đầu theo tải đến {} · hơn {} theo bậc vào Huye {} [{}] Kiểm tra độ nhạy khi thiếu cha, chưa khôi phục được cây thực. Winchester {} [{}] Cùng ghi nhận tập trung tải, khác phạm vi lấy mẫu. Bakhtin {} [{}] Bổ sung đối chiếu với telemetry. Tương quan chưa xác lập nhân quả.',
    22: 'Kết luận RQ1 · Tải tập trung, nhưng PageRank chỉ liên hệ yếu với độ trễ. RQ2 · MAE gộp của C thấp hơn B_dynamic {} ms nhưng vẫn cao hơn A. Chênh lệch với B_dynamic chưa có ý nghĩa sau Holm. RQ3 · DuckDB ghép nhanh hơn trên máy thử nghiệm, với chi phí đĩa tạm lớn. Giới hạn Trace thiếu cha và cửa sổ ngắn hạn chế khả năng khái quát. Biên cửa sổ được biết trước. Ngưỡng cảnh báo chỉ là giả định. Kết quả máy đơn phụ thuộc RAM, số lõi và tốc độ đĩa. Hướng phát triển Lặp lại trên nhiều ngày và so sánh các mức hoàn chỉnh của trace. Đánh giá cuốn chiếu, thay biến tiến độ bằng thời gian đã trôi qua. Đo lại trên nhiều cấu hình phần cứng và trên cụm phân tán.',
}

def verify_numbers(i, body, expected):
    target = CLAIMS[i].format(*expected.get(i, []))
    check(' '.join(body.split())==target, f'{i} UNMATCHED label, value, direction or unit: {target}')


def pixels(reference, observed, name):
    # Compare ink relative to white so even a very sparse plot cannot pass as blank.
    def thumb(img):
        return img.convert('RGB').resize((240, 160), Image.Resampling.LANCZOS)
    ref = thumb(reference)
    error = sum(ImageStat.Stat(ImageChops.difference(ref, thumb(observed))).mean)
    ink = sum(ImageStat.Stat(ImageChops.invert(ref)).mean)

    check(error < .25*ink, f'PDF image mismatch {name}')


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return 1
    raise ValueError(f'Undetected mutation in {fn.__name__}')


def pictures(i, shapes, page):
    pics = [s for s in shapes if s.shape_type==MSO_SHAPE_TYPE.PICTURE]
    names = FIG.get(i,[])
    check(len(pics)==len(names)==len(page.get_image_info()),f'{i} image count')
    mutations = 0
    rects = []
    for s,name in zip(pics,names):
        f = next(p/(name+'.png') for p in (DOC/'assets',DOC/'assets/figures_vi',ROOT/'reports/figures') if (p/(name+'.png')).is_file())
        raw = f.read_bytes()
        with Image.open(BytesIO(raw)) as im:
            if i==20:
                im = im.crop((380,105,im.width,im.height))
                cropped = BytesIO()
                im.save(cropped,format='PNG')
                raw = cropped.getvalue()
            w,h = im.size
            check(hashlib.sha256(s.image.blob).digest()==hashlib.sha256(raw).digest(),f'{i} {name} hash')
            check(not any((s.crop_left,s.crop_top,s.crop_right,s.crop_bottom)), f'{i} crop')
            check(abs(s.width/s.height-w/h)<.0001,f'{i} aspect')
            rect = pymupdf.Rect(s.left,s.top,s.left+s.width,s.top+s.height)/12700
            check(any(max(abs(a-b) for a,b in zip(rect,item['bbox']))<1 for item in page.get_image_info()),f'{i} picture location')
            pix = page.get_pixmap(matrix=pymupdf.Matrix(2,2),clip=rect)
            rendered = Image.frombytes('RGB',(pix.width,pix.height),pix.samples)
            ref = Image.new('RGB',im.size,'white')
            ref.paste(im,mask=im.getchannel('A') if 'A' in im.getbands() else None)
            pixels(ref,rendered,name)
            if i==11:
                mutations += reject(pixels,ref,Image.new('RGB',ref.size,'white'),'blank')
                if rects:
                    mutations += reject(pixels,ref,previous,'swapped')
                previous = rendered
        r = pymupdf.Rect(s.left,s.top,s.left+s.width,s.top+s.height)
        check(not any(r.intersects(q) for q in rects),f'{i} image overlap')
        rects.append(r)
    if 11<=i<=19:
        content_area = Inches(13.333)*Inches(7.14 - 0.67)
        check(sum(r.get_area() for r in rects)>=.55*content_area,f'{i} area')
        for r in rects:
            check(r.width >= Inches(4.8), f'{i} chart readability width')

    return mutations


def verify_script(script, e):
    talk, sep, qa = script.partition('## Sáu câu hỏi phản biện dự kiến')
    blocks = talk.split('## Slide ')
    check(sep and len(blocks)==24 and '16 phút' in blocks[0] and '8 phút' in blocks[0], 'script sections')
    check(all(b.casefold() not in script.casefold() for b in BAN),'script leak')
    check('--demo' in blocks[0] and all(t in blocks[20] for t in
          ('Tổng quan & Chất lượng','Chọn RQ1','Chọn RQ2','Chọn RQ3','size_scaling','pandas')), 'live demo')
    spoken = {
        4:[e[4][1],e[4][0],*e[4][3:],e[4][2]], 7:e[7], 8:e[8][:5],
        9:[e[9][0],*e[9][3:5],e[9][6]], 10:[e[10][8]],
        11:[e['trunc_pct'],e[11][1],e[11][2],e[11][4]], 12:[e[12][0],'2',e[12][5]],
        13:[*e[13][:2],*e[13][3:5],*e[13][6:8]], 14:[e[14][0],*e[14][3:5]],
        15:[*e[15][1:4],'15'], 16:[e[16][-1]], 17:[e[17][2],'95',e[17][5]],
        18:[e[18][0],*e[18][2:4],*e[18][-3:]], 19:['8',e[19][4],e[19][5],e[19][3]],
        20:['00','20','8',*e[15][:2],'20','45','1','1',e[11][2],e[11][4],
            '45','70','2','2','0,05','70','100','3','3',e[18][6]],
        21:['7',e[4][1],'5%',e['top_count'],'5%',e[21][11]]}
    totals = {COVER[3]:0,COVER[5]:0}
    for i,block in enumerate(blocks[1:],1):
        match = re.match(r'(\d+) · .+\n\*\*(.+) · (\d+) giây\*\*\n', block)
        speaker = COVER[5] if 3<=i<=14 else COVER[3]
        duration = 40 if speaker==COVER[5] else 100 if i==20 else 38
        check(match and match.groups()==(str(i),speaker,str(duration)),f'script speaker/time {i}')
        totals[speaker] += duration
        speech = block[match.end():]
        check(len(speech.split())>30 and num(speech)==spoken.get(i,[]),f'script KPI {i}: {num(speech)}')
    check(list(totals.values())==[480,480], 'speaker balance')
    questions = qa.split('### ')[1:]
    check(len(questions)==6,'Q&A count')
    for n,(block,values) in enumerate(zip(questions,e['qa'])):
        check(('**Vy.**' if n<3 else '**Huy.**') in block and num(block)==values, f'Q&A {n+1}')
    # Bind the values to the actual sentences, not merely their order of appearance.
    contexts = {
        0: ['Trần Ngọc Gia Huy', '24520703', 'Nguyễn Thúy Vy', '24522071'],
        4: [f'{e[4][2]} GiB RAM'],
        8: [f'{e[8][1]} GiB', 'Mỗi dòng MSRTQps ghi một chỉ số của một container trong một cửa sổ đo.',
            'Sau khi tổng hợp, ta mới có tải và độ trễ theo dịch vụ–phút.'],
        9: ['{} lời gọi. Tỷ lệ {} tính trên nhóm ứng viên'.format(*e[9][3:5])],
        10: ['window_progress giả định biết trước biên cửa sổ',
             'toàn bộ Train nên một số dòng Train có thể phản ánh nhãn của các phút sau trong Train',
             'holdout theo thời gian, chưa mô phỏng cập nhật trực tuyến'],
        11: ['Burr XII có AIC thấp nhất và khoảng cách KS là {}'.format(e[11][1])],
        12: ['{} trace hoàn chỉnh'.format(e[12][0]), 'IP S2M chiếm {}'.format(e[12][5])],
        13: ['Nhóm {} dịch vụ dẫn đầu nhận {} lời gọi đến'.format(*e[13][3:5]),
             'Khi loại db và mc, Gini vẫn đạt {}'.format(e[13][6])],
        14: ['PageRank tương quan dương với tải, còn tương quan với độ trễ yếu và âm',
             '{} lời gọi mỗi giây nhưng độ trễ trung vị chỉ {} mili giây, thấp hơn nhóm cuối'.format(*e[14][3:5])],
        15: ['LightGBM A đạt MAE thấp nhất, {} mili giây.'.format(e[15][3]),
             'bằng RMSE, trung bình trượt 15 phút lại dẫn đầu'],
        16: ['giá trị gần nhất có MAE thấp nhất', 'MAE bậc trước trừ bậc sau',
             'Mỗi bậc được tinh chỉnh riêng', 'p sau hiệu chỉnh Holm bằng {}'.format(e[16][-1])],
        17: ['dự báo P95. MAE đạt {} mili giây.'.format(e[17][5]), 'PR-AUC còn thấp hơn tỷ lệ dương nền'],
        18: ['{} lượt thành công và {} lượt Pandas hết bộ nhớ'.format(*e[18][2:4]),
             'DuckDB mất {} giây, trong khi Spark mất {} giây.'.format(*e[18][-3:-1]),
             'Dung lượng đĩa tạm đỉnh quan sát được của DuckDB là {} MiB'.format(e[18][-1])],
        19: ['Spark đạt đỉnh {} lần ở {} lõi rồi giảm còn {} lần'.format(e[19][4],e[19][5],e[19][3])],
        20: ['pooled_mae của LightGBM A, rồi spike_mae của Persistence',
             'p đã hiệu chỉnh lớn hơn ngưỡng 0,05', 'Mode thành size_scaling và Engine thành pandas'],
        21: ['nhóm 5% dẫn đầu, gồm {} dịch vụ'.format(e['top_count']), 'hơn 5%', 'đối chiếu định tính'],
        22: ['LightGBM A có MAE thấp nhất. C tốt hơn B_dynamic', 'chưa thể quy mức giảm cho đồng trú']}
    for n,terms in contexts.items():
        check(all(t in blocks[n] for t in terms), f'script context {n}')
    templates = [
        ['{} lời gọi lại tương ứng với {}?', 'Mẫu số là {2} nhóm ứng viên', '{4} nhóm mơ hồ bị loại'],
        ['bảng độ nhạy báo {} cạnh, còn slide ghi {}?', 'giao thức', '{2} cặp trên {3} đỉnh'],
        ['{} dịch vụ giao nhau, có {} dịch vụ đủ dữ liệu cho tương quan với MCR và {} cho RT. Hệ số Spearman lần lượt là {} và {}.'],
        ['{} phút khởi động đồ thị và đối chiếu cùng {} khóa kiểm thử', 'toàn bộ Train', 'Chưa có bằng chứng rò rỉ nhãn Test'],
        ['Với B_dynamic sang C, MAE gộp giảm {} ms. Bootstrap theo khối {} phút cho khoảng {} từ {} đến {} ms.',
         'Wilcoxon xét chênh lệch theo {5} dịch vụ ghép cặp và p sau Holm là {6}'],
        ['{}/{} đối soát đạt dù có {} lượt OOM?', 'Trên {3} cấu hình chạy, {4} lượt thành công',
         'lượt Pandas hết bộ nhớ', 'tại {5} dữ liệu của phép ghép, đối soát chỉ bao gồm DuckDB và Spark']]
    for n,(block,terms,values) in enumerate(zip(questions,templates,e['qa']),1):
        check(all(t.format(*values) in block for t in terms),f'Q&A context {n}')


def script_tests(expected):
    script = (DOC/'IE212_Kich_ban_Thuyet_trinh_Video.md').read_text('utf8')
    verify_script(script,expected)
    count = 0
    for before,after in [('38 giây','39 giây'),('Nguyễn Thúy Vy ·','Trần Ngọc Gia Huy ·'),
                         ('MAE thấp nhất,','RMSE thấp nhất,'), ('4,3230 mili giây','4,3230 giây'),
                         ('LightGBM A đạt','LightGBM C đạt'), ('PR-AUC còn thấp hơn','PR-AUC cao hơn'),
                         ('với MCR và 977 cho RT','với RT và 977 cho MCR'),
                         ('MAE gộp giảm','MAE gộp tăng'), ('Chọn RQ3','Chọn RQ2'),('trong khi Spark mất','trong khi DuckDB mất')]:
        count += reject(verify_script,script.replace(before,after,1),expected)
    start = script.index('## Sáu câu hỏi')
    for m in re.finditer(r'\d+(?:[.,]\d+)*',script[start:]):
        count += reject(verify_script,script[:start+m.start()]+'99999999'+script[start+m.end():],expected)
    return count


def main():
    report = Document(DOC/'IE212_Bao_cao_do_an.docx')
    paras = [p.text for p in report.paragraphs]
    evidence = ' '.join(paras)+' '+' '.join(c.text for t in report.tables for c in t._cells)
    tex = (DOC/'main.tex').read_text('utf8').replace('{,}',',').replace(r'\%','%')
    expected = sources(evidence+' '+tex)
    deck = Presentation(FILE)
    w,h = deck.slide_width,deck.slide_height
    check((w,h)==(Inches(13.333),Inches(7.5)),'format')
    mutants = script_tests(expected) + expected['source_tests']
    with ZipFile(FILE) as archive:
        media = [n for n in archive.namelist() if n.startswith('ppt/media/')]
        check(len(media)==16,'unexpected embedded media')
        original = (DOC/'assets/streamlit_dashboard_demo.png').read_bytes()
        check(all(archive.read(n)!=original for n in media),'uncropped dashboard')
    with pymupdf.open(FILE.with_suffix('.pdf')) as pdf:
        check(len(deck.slides)==len(pdf)==23,'page count')
        for i,(slide,page) in enumerate(zip(deck.slides,pdf),1):
            shapes = list(slide.shapes)
            parts = [content(s) for s in shapes]
            body = ' '.join(parts[7:])
            full = ' '.join(parts)
            rendered = page.get_text()
            check(abs(page.rect.width/page.rect.height-16/9)<.001,f'{i} PDF size')
            for s in shapes:
                check(min(s.left,s.top)>=0 and s.left+s.width<=w and s.top+s.height<=h,f'{i} bounds {s.name}')
            for text in (full,rendered):
                compact = clean(text).casefold()
                for bad in BAN:
                    check(clean(bad).casefold() not in compact,f'{i} leak {bad}')
                if i==1:
                    check(all(clean(v).casefold() in compact for v in COVER),'cover')
                check(len(text.split())<=(430 if i==23 else 175),f'{i} density')
                check(all(len(part.split())<=60 for part,shape in zip(parts,shapes) if not shape.has_table),f'{i} long paragraph')
                check(clean(f'IE212.R12 · Đồ án Cuối kỳ | Trang {i} / 23') in clean(text),f'{i} footer')
            check(clean(full)==clean(rendered),f'{i} PDF text mismatch: {clean(rendered)[:180]}')
            mutants += pictures(i,shapes,page)
            if i==23:
                check(all(v in parts for v in paras[-13:]),'references')
            if i in CLAIMS:
                verify_numbers(i,body,expected)
                if i==18:
                    swapped = body.replace('DuckDB','TEMP').replace('Spark','DuckDB').replace('TEMP','Spark')
                    mutants += reject(verify_numbers,i,swapped,expected)
                for number,old,new in [(19,'DuckDB','Spark'),(17,'thấp hơn','cao hơn'),
                                       (14,'−','+'),(18,'MiB','GiB'),(16,'→','←'),
                                       (15,'MAE','RMSE'),(21,'hơn 5%','đúng 5%')]:
                    if i==number:
                        mutants += reject(verify_numbers,i,body.replace(old,new),expected)
                for match in re.finditer(r'\d+(?:[.,]\d+)*',body):
                    mutated = body[:match.start()]+'99999999'+body[match.end():]
                    try:
                        verify_numbers(i,mutated,expected)
                    except ValueError:
                        mutants += 1
                    else:
                        raise ValueError(f'{i} missed mutation')
            if i in expected['titles']:
                check(parts[3]==expected['titles'][i],f'{i} title')
    check(mutants>=8,'mutation coverage')
    print('23 slides / 23 PDF pages, 16 images, 13 references. Script 480 + 480 s, 4 tabs, 6 Q&A.')
    print(f'{mutants} mutations detected, 0 UNMATCHED across combined sources (CSV + JSON + report)')


if __name__=='__main__':
    main()
