"""Audit the saved deck independently. Usage: python -B scripts/audit_slides_final.py"""
import csv
from decimal import Decimal
import hashlib
import json
import os
import sys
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
sys.path.insert(0,str(ROOT/'scripts'))
DOC = ROOT/'docs'
FILE = DOC/'IE212_Slide_Trinh_Bay.pptx'
BAN = r'T06 T10 T14 T16 T36 T39 T45a T45b T45c full_12h_production C:\Users d:\DoAn 417M scripts/ src/ie212/ artifacts/full12h/'.split()
BAN += ['ThS. Hà Minh Tân', 'Khoa Hệ thống Thông tin', '417 triệu']
COVER = ['TS. Hà Minh Tân', 'IE212.R12', 'Khoa Khoa học và Kỹ thuật Thông tin',
         'Trần Ngọc Gia Huy', '24520703', 'Nguyễn Thúy Vy', '24522071', '12/2026']
FIG = {1:['uit_logo'], 7:['fig4_1_system_architecture'], 9:['fig4_2_rq2_pipeline'],
       12:['luo_fig3a_callgraph_size_burr_fit','luo_fig3b_callgraph_depth_cdf'],
       13:['luo_fig8b_comm_breakdown','luo_fig4_degree_4curves'],14:['rq1_pareto_and_convergence'],
       15:['rq1_centrality_vs_latency_load'],16:['rq2_ablation_mae_bar'],
       17:['rq2_spike_regime_comparison','rq2_ablation_ci_and_trajectory'],
       18:['rq2_feature_importance_top15'],
       19:['rq3_latency_by_fraction','rq3_peak_rss_by_fraction','rq3_core_scaling_speedup'],
       20:['streamlit_4tabs_grid']}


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

    hours, seconds, files, minutes, sampled, available, seed = extract(
        r'Cửa sổ (\d+) giờ bao phủ ([\d.]+) giây\. Nhóm thu nhận (\d+) tệp telemetry OSS .*?(\d+) mốc phút.*?(\d+) trong ([\d.]+) phân vùng CASPER với seed = (\d+)')
    manifest, = extract(r'SHA-256 của (\d+) tệp')
    ram, = extract(r'máy có ([\d,]+) GiB RAM')
    candidates, = extract(r'Ứng viên\|([\d.]+)\|Nhóm theo')
    discarded, = extract(r'Mơ hồ\|([\d.]+)\|Nhóm')
    calls = fmt(int(candidates.replace('.',''))-int(discarded.replace('.','')))
    coverage = fmt(int(calls.replace('.',''))*100/int(candidates.replace('.','')),2)+'%'
    check(calls in report and coverage in report,'canonical coverage')
    # Read visually from the Bronze input block in the embedded Word diagram.
    diagram=(DOC/'assets/figures_vi/fig4_1_system_architecture.png').read_bytes()
    check(hashlib.sha256(diagram).hexdigest()=='500fb3ad29e878114093658755b99e1d9981c83c7ae25d3025044e101cb5d3e3','recheck diagram labels')
    with ZipFile(DOC/'IE212_Bao_cao_do_an.docx') as z:
        check(any(z.read(n)==diagram for n in z.namelist() if n.startswith('word/media/')),'Word diagram')
    size='35,89'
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
    obs, = table('rq1_observed_dependencies')
    vertices = fmt(load['service_count'])
    edges = fmt(graph['centrality_metadata']['directed_edge_count'])
    degree = fmt(2*graph['centrality_metadata']['directed_edge_count']/load['service_count'],4)
    check(degree==fmt(sense['full_graph']['mean_metric'],4),'degree')
    def rt(metric):
        return one(corr,centrality_metric=metric,telemetry_metric='mean_rt_ms')
    def elapsed(engine,mode):
        return float(run(engine,mode=mode)['t_exec_median_sec'])
    times = [fmt(elapsed(e,m),2) for m in ('core_scaling','size_scaling') for e in ('duckdb','spark')]
    ratios = [fmt(elapsed('spark',m)/elapsed('duckdb',m),2) for m in ('core_scaling','size_scaling')]
    top_count = (load['service_count']*5+99)//100
    share5 = fmt(load['top_shares']['top_5pct']*100,2)+'%'
    cohort = fmt(co['after_feature_set_C_common_cohort'])
    counts=co['common_cohort_split_counts']
    test=fmt(counts['test'])
    check(sum(counts.values())==co['after_feature_set_C_common_cohort']
          and all(int(r['test_rows'])==counts['test'] for r in metrics),'Test population')
    check(sum(split[k+'_minute_count'] for k in ('train','val','test'))==split['total_unique_minutes']
          and split['graph_warmup_end_minute']<=split['train_end_minute']
          and split['warmup_minute_count']*60000==split['graph_warmup_end_minute'],'nested warmup')
    sets=read('features/feature_manifest')['feature_sets']
    added=set(sets['B'])-set(sets['A_id'])
    flags=added & {'is_unseen_in_graph'}
    check(flags and added-flags=={'in_degree','out_degree','total_degree','undirected_degree',
          'approx_betweenness','pagerank','kcore'},'graph features')
    complete = field(mono,'depth_mean'),field(mono,'std')
    check(split['val_minute_count']==split['test_minute_count']==108,'split')
    check('streamlit==1.67.0' in (ROOT/'requirements.txt').read_text(encoding='utf8'),'dashboard version')
    improved,paired,median,samples,outlier = extract(
        r'A_id cải thiện ở (\d+) trên ([\d.]+) dịch vụ với trung vị ΔMAE bằng ([+\d,]+) ms, '
        r'nhưng riêng một dịch vụ ngoại lai có (\d+) mẫu đóng góp ([−\d.,]+) ms')
    check(paired==fmt(one(tests,model_name='ridge',base_set='A',extended_set='A_id')['n_paired_services']),'Ridge pairs')
    canonical_v,canonical_e=extract(r'Chính tắc\|([\d.]+)\|([\d.]+)\|Dòng cạnh Gold')
    intersection,=extract(r'Giao telemetry\|([\d.]+)\|')
    missing,=extract(r'Huye \[2\]\|([\d.]+) trace thiếu cha')
    total_rt,=extract(r'MSRTQps chứa ([\d.]+) dòng')
    warm,services=extract(r'Sau khởi động\|([\d.]+)\|[\d.]+\|([\d.]+)\|')
    check(co['after_valid_target_service_count']==co['after_exclude_warmup_service_count'],'warm-up cohort')
    check((warm,services)==(fmt(co['after_exclude_warmup']),fmt(co['after_exclude_warmup_service_count'])),'funnel')
    passed,reps,failed,stopped=extract(r'trong (\d+) cấu hình đạt có (\d+) lượt đo\. Với (\d+) cấu hình Pandas trên 1 lõi, watchdog dừng sau (\d+) lượt')
    check(int(passed)==ok and int(failed)==len(oom),'repetition counts')
    precision=fmt(ext['alert_precision'],4)
    check('Precision = '+precision in report and ext['alert_precision']<ext['alert_positive_rate'],'precision')
    authors=[extract(r'\['+str(i)+r'\] [A-Z]\. ([A-Za-z]+),')[0] for i in range(1,5)]
    check('–'.join(ratios)+' lần' in report,'Word speedup')
    expected = {
        1:'212 12 12 2026 24520703 24522071',
        2:'7 1 2 3 4 5 6 7 100% 1 100% 95 2 3',
        3:[1,hours,2021,seconds,minutes,files,size,sampled,available,seed,ram,7,5700,6,10,hours,top_count,'5%',95,ext['super_service_count'],1,2,3,1],
        4:'2 01 02 03',
        5:'3 1 21 412 426 2 24 3 2504.13141 2025 4 2025 12 12',
        6:['4.1',2021,30,30,60,fmt(int(total_rt.replace('.',''))/1e6,1),fmt(int(bronze['raw_rows'])/1e6,2),30,60,2],
        7:['4.2',manifest,-256,8,10,hours,1,3],
        8:['4.3',1,1,2,2,'0,85',f'{trunc_q}%',1,1],
        9:['4.4',2,split['train_minute_count'],split['warmup_minute_count'],split['val_minute_count'],fmt(co['total_rows']),cohort,*sizes],
        10:['4.5',2,3,2,1,100,'−20',20,95,sizes[-1],ext['super_service_count'],2,fmt(last['n_paired_services']),15,3,6,ok,reps,len(oom),10,'100%',len(eq),12,1,8],
        11:['5.1',hours,fmt(obs['services']),fmt(obs['directed_edges']),canonical_v,canonical_e,vertices,fmt(sense['full_graph']['count_secondary']),vertices,edges,degree,intersection,fmt(tele['matched_service_count']),one(corr,centrality_metric='pagerank',telemetry_metric='mean_mcr')['n_matched'],rt('pagerank')['n_matched'],fmt(bronze['raw_rows']),candidates,discarded,calls,coverage,fmt(bronze['distinct_traces']),bronze['cross_partition_traces'],fmt(pct,2)+'%'],
        12:['5.2',1,len(table('rq1_size_distribution_fit')),fmt(fit['aic'],2),fmt(fit['discrete_ks'],4),field(sense['all_traces'],'depth_mean'),field(sense['all_traces'],'std'),fmt(sense['all_traces']['count_primary']),*complete,fmt(mono['count_primary'])],
        13:['5.3',1,fmt(mono['count_primary']),1,share('http (depth=1)'),2,2,share('IP(S2M)'),share('RPC'),share('http_depth_ge_2'),vertices],
        14:['5.4',1,vertices,edges,fmt(load['gini'],4),'5%',top_count,share5,field(state,'gini'),fmt(state['count_primary']),bounds[0],f'{bounds[-1]}%'],
        15:['5.5',1,'+'+rho('mean_mcr'),fmt(tele['matched_service_count']),one(corr,centrality_metric='pagerank',telemetry_metric='mean_mcr')['n_matched'],fmt(top['mean_mcr']),fmt(top['median_rt_ms'],2),fmt(bottom['median_rt_ms'],2),rt('pagerank')['n_matched'],rho('mean_rt_ms'),fmt(rt('in_degree')['spearman_rho'],4),'+'+fmt(rt('out_degree')['spearman_rho'],4),'+'+fmt(rt('kcore')['spearman_rho'],4),fmt(rt('approx_betweenness')['p_holm'],4)],
        16:['5.6',2,len(metrics),fmt(best('pooled_mae')['pooled_mae'],4),-15,fmt(best('pooled_rmse')['pooled_rmse'],4),improved,paired,median,samples,outlier],
        17:['5.7',2,fmt(best('spike_mae')['spike_mae'],4),fmt(best('spike_mae')['spike_rows']),'+'+fmt(last['pooled_delta_mae'],4),fmt(last['holm_p'],6),'5%'],
        18:['5.8',2,95,15,ext['super_service_count'],95,sizes[-1],20,fmt(ext['test_rows']),95,fmt(ext['p95_mae_ms'],4),fmt(ext['p95_rmse_ms'],4),int(ext['alert_quantile']*100),fmt(ext['alert_pr_auc'],4),precision,fmt(ext['alert_positive_rate']*100,2)+'%'],
        19:['5.9',3,10,'100%',1,8,4,*times[:2],4,*times[2:],8,speed('duckdb','aggregate_edges'),speed('spark','aggregate_edges'),len(bench),52,ok,len(oom),fmt(min(oom)),fmt(max(oom)),len(eq),12,4,*ratios,fmt(run('duckdb')['spill_mb']),speed('spark',cores=4),4,speed('spark'),8],
        20:['5.10',212,1,*comp[:6],complete[0],comp[7],complete[1],comp[9],1,2,missing,3,4,'1.67.0',3,1,2,3],
        21:['6.1',manifest,fmt(pct,2)+'%','5%',share5,cohort,test,*ratios,4,len(oom),10,hours,-5,hours,'0,5%'],
        22:'6.2 01 02 03 -5 95 04'}
    expected={i:v.split() if isinstance(v,str) else list(map(str,v)) for i,v in expected.items()}
    # Spoken order differs from the slides. Bind every occurrence, including denominators.
    def take(i,*positions):
        return [expected[i][k] for k in positions]

    expected['speech']={
        2:take(2,9,11,12,13),3:take(3,1,2,5,7,16,18,19),4:['60'],6:take(6,2,4),7:expected[7][1:6],
        8:take(8,6),9:expected[9][2:6]+[warm,services,cohort],
        10:take(10,8,9,12,13,14,23,24,23,15,16,17,18),
        11:['100']+take(11,19,6,7,9,10,22),12:take(12,4,5,8),
        13:take(13,2,7),14:take(14,5,7,9,8),15:take(15,3,4,8,2,5,6,7),
        16:take(16,2,3)+[expected[16][4].lstrip('-'),improved,paired,median.lstrip('+'),samples,outlier.lstrip('−')],
        17:take(17,3,2)+[expected[17][4].lstrip('+')]+take(17,5,6),
        18:take(18,4,5,7,8,10,12,13,14,15),19:take(19,17,18,21,6,7,8,10,11,24,25,26,28,30),
        20:take(20,9,10,11,12)+take(7,4,7),21:take(21,5,6,14,15,13),22:take(22,4,5)}
    expected['answers']=[
        take(11,19,22,15,16,17,18)+take(12,10)+take(11,20),
        take(11,7,10,7,9)+['2']+take(11,9,8,10),
        take(15,3,2,4,8,9,10,11,12,13),expected[16][6:],
        take(17,4)+['95%',fmt(last['boot_ci95_low'],6),fmt(last['boot_ci95_high'],6)]+take(10,13,12)+take(17,5),
        take(19,24,25,6,8,7,11,10,21,22,26)]
    expected['authors']=authors
    expected['warm']=(warm,services)
    expected['pipeline']={
        'train':f"Train · {split['train_minute_count']} mốc, gồm {split['warmup_minute_count']} phút khởi động",
        'structure':f'+ {len(added-flags)} độ đo cấu trúc và {len(flags)} cờ dịch vụ chưa xuất hiện trong đồ thị',
        'spikes':expected[17][3]+' quan sát dịch vụ–phút đột biến',
        'test':f'{len(metrics)} cấu hình cùng dự báo trên {test} khóa Test'}
    return expected,mutations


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


# Reviewed at 1920 x 1080. Fail closed if the source or the rendered pixels
# change, including overlays outside the PPTX text layer. Reinspect after a
# renderer upgrade. The pipeline and dashboard are reflowed in memory only.
REVIEWED = {
    9: ('1fcaa28b6de63a2c6c962a26e0abee2f59940ebe9d2bfe053f9772251eb8aa84',
        '4b88dce5d71a46e41a7c3e9eff3abec8d580c3a4839d1ed23ff7de1523a37b59'),
    20: ('fb31d8c95875409109b7f60e9a112464ce4dab795665624f12c37b4a0678d215',
         'a97df31a0379f8fd334e251da97a540a7b23d52c8d9927d4207c8e85333dcc8a')}


def reviewed_pixels(i,rendered):
    check(hashlib.sha256(rendered.tobytes()).hexdigest()==REVIEWED[i][1],f'PDF visual review required {i}')


def check_count(rendered,expected):
    # Template recognition: stage 2 and stage 3 must display identical digits.
    check(expected==('630.602','1.213'),'recheck funnel template')
    def digits(x,y):
        w,h=rendered.size
        region=rendered.crop((round(x*w/2850),round(y*h/1399),
                              round((x+97)*w/2850),round((y+34)*h/1399)))
        return region.convert('L').point(lambda v: 255 if v<150 else 0).resize((48,16))
    ref=digits(936,666)
    actual=digits(968,821)
    check(ImageStat.Stat(ref).mean[0]>40 and ImageStat.Stat(ImageChops.difference(ref,actual)).mean[0]<22,
          'stage 3 service digits differ from valid-target cohort')


def check_labels(name,rendered):
    # Selected small text lines (fractions of each chart), measured after COM.
    regions={
        'fig4_1_system_architecture':(.025,.29,.195,.33),
        'luo_fig4_degree_4curves':(.542,.776,.741,.807),
        'luo_fig8b_comm_breakdown':(.119,.137,.22,.174),
        'rq3_latency_by_fraction':(.315,.934,.775,.985),
        'rq3_peak_rss_by_fraction':(.315,.934,.775,.985),
        'rq3_core_scaling_speedup':(.10,.10,.218,.14),
        'streamlit_4tabs_grid':(.52,.705,.977,.812)}
    if name in regions:
        roi=rendered.crop(tuple(round(v*rendered.size[k%2]) for k,v in enumerate(regions[name]))).convert('L')
        ink=roi.point(lambda x:255 if x<155 else 0).getbbox()
        check(ink and ink[3]-ink[1]>=9 and roi.getextrema()[0]<130,f'PDF labels {name}')


def pictures(i, shapes, page,expected):
    pics = [s for s in shapes if s.shape_type==MSO_SHAPE_TYPE.PICTURE]
    names = FIG.get(i,[])
    check(len(pics)==len(names)==len(page.get_image_info()),f'{i} image count')
    mutations = 0
    rects = []
    for s,name in zip(pics,names):
        f = next(p/(name+'.png') for p in (DOC/'assets',DOC/'assets/figures_vi',ROOT/'reports/figures') if (p/(name+'.png')).is_file())
        raw = f.read_bytes()
        if i in REVIEWED:
            check(hashlib.sha256(raw).hexdigest()==REVIEWED[i][0],f'changed source {name}')
        if i in (7,9,19,20):
            from build_slides_final import display
            with Image.open(BytesIO(raw)) as source:
                if i==9:
                    from build_slides_final import pipeline_labels
                    def validate_labels(labels):
                        check(labels==expected['pipeline'],'UNMATCHED pipeline labels')
                    validate_labels(pipeline_labels())
                    for key,bad in [('spikes','11.133 phút đột biến'),('structure','8 chỉ số trung tâm NetworKit'),
                                    ('train','180 phút khởi động rồi Train 505 phút')]:
                        mutations+=reject(validate_labels,pipeline_labels() | {key:bad})
                    view=display(name,source,expected['pipeline'])
                else:
                    view=display(name,source)
                if view is not source:
                    buf=BytesIO()
                    view.save(buf,'PNG')
                    raw=buf.getvalue()
                view.close()
        with Image.open(BytesIO(raw)) as im:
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
            if i in REVIEWED:
                actual=page.get_pixmap(matrix=pymupdf.Matrix(2,2),clip=pymupdf.Rect(page.get_image_info()[0]['bbox']))
                region=Image.frombytes('RGB',(actual.width,actual.height),actual.samples)
                reviewed_pixels(i,region)
                if i==9:
                    check_count(region,expected['warm'])
                    with Image.open(f) as original:
                        mutations+=reject(check_count,original,expected['warm'])
                region.paste('white',(10,10,120,35))
                mutations+=reject(reviewed_pixels,i,region)
            check_labels(name,rendered)
            if i==12:
                mutations += reject(pixels,ref,Image.new('RGB',ref.size,'white'),'blank')
                if rects:
                    mutations += reject(pixels,ref,previous,'swapped')
                previous = rendered
        r = pymupdf.Rect(s.left,s.top,s.left+s.width,s.top+s.height)
        check(not any(r.intersects(q) for q in rects),f'{i} image overlap')
        rects.append(r)
    for j,r in enumerate(rects):
        minimum = {1:1,7:9.8,9:9,12:5.9,13:8.4 if j else 4.4,17:4.9,
                   19:6.3 if j==2 else 3.2,20:7}.get(i,7)
        check(r.width>=Inches(minimum),f'{i} undersized chart')
    return mutations


def word():
    doc=Document(DOC/'IE212_Bao_cao_do_an.docx')
    paragraphs=[p.text for p in doc.paragraphs]
    refs=[s for s in paragraphs if re.match(r'^\[\d+\] ',s)]
    check(len(refs)==20 and all(s.startswith(f'[{i}] ') for i,s in enumerate(refs,1)),'references')
    rows=['|'.join(c.text for c in r.cells) for t in doc.tables for r in t.rows]
    return ' '.join(paragraphs+rows),refs


def verify_script(script,expected):
    for instruction in ('Artifacts directory','artifacts/full12h','200 dịch vụ','627.414 dòng','12/12','scope_note','T45a/T45b'):
        check(instruction in script.split('## Slide 1 ·')[0],'demo preparation '+instruction)
    parts=script.split('## Sáu câu phản biện dự kiến')
    check(len(parts)==2,'questions')
    talks=re.split(r'(?m)^## Slide ',parts[0])[1:]
    check(len(talks)==23,'talk count')
    totals={'Trần Ngọc Gia Huy':0,'Nguyễn Thúy Vy':0}
    cursor=0
    for i,talk in enumerate(talks,1):
        m=re.match(r'(\d+) · .+\n\*\*(.+?) · (\d+):(\d+)–(\d+):(\d+) · (\d+) giây\*\*\n(.+)',talk,re.S)
        check(m and int(m[1])==i and m[2] in totals,f'talk {i}')
        a,b,c,d,duration=map(int,m.groups()[2:7])
        check(cursor==60*a+b and cursor+duration==60*c+d and b<60 and d<60 and duration>0,f'time {i}')
        cursor+=duration
        totals[m[2]]+=duration
        if i==20:
            for tab in ('tổng quan','RQ1','RQ2','RQ3'):
                check('Tab '+tab in talk,'demo '+tab)
        check(m[2]==('Nguyễn Thúy Vy' if 3<=i<=15 else 'Trần Ngọc Gia Huy'),f'speaker {i}')
        words=re.sub(r'^\*.*$','',m[8],flags=re.M)
        check(len(words.split())>=duration,f'sparse {i}')
        check(not any(token in words for token in BAN),f'speech leak {i}')
        check(num(words)==expected['speech'].get(i,[]),f'UNMATCHED speech {i} {num(words)}')
        claims={
            5:expected['authors']+['so sánh sai số giữa các bậc đặc trưng'],
            6:['Trên mẫu','HTTP_MCR và HTTP_RT trùng giá trị','Silver gắn cờ mọi bản ghi'],
            8:['userDefined sang IP(S²) là quy ước','hiệu CDF'],
            9:['dòng của '+expected['warm'][1]+' dịch vụ','B_dynamic và C','nhãn toàn Train'],
            10:['cấu hình đạt có','watchdog ngắt','vượt ngưỡng RSS'],
            13:['trace hoàn chỉnh'],15:['PageRank và bậc vào tương quan âm yếu','bậc ra và K-core tương quan dương yếu'],
            16:['cả bốn bậc mở rộng của LightGBM đều chưa giảm MAE so với A',
                'đứng đầu với '+expected[16][3]+' mili giây','trung bình trượt 15 phút lại tốt nhất','LightGBM A dùng lịch sử và biến thời gian','Ridge','/'.join(expected[16][6:8])+' dịch vụ cải thiện','trung vị dương','mẫu đóng góp âm'],
            17:['quan sát dịch vụ–phút đột biến',expected[17][2]+' mili giây','Khoảng bootstrap theo khối nằm phía dương','Từ B_dynamic sang C','p sau Holm','Chưa đủ bằng chứng'],
            18:['LightGBM C dự báo phân vị 95','20 lời gọi RPC','4.463 dòng Test','MAE đạt '+expected[18][10]+' mili giây','Average Precision','Precision','đều thấp hơn'],
            19:[expected[19][26]+' MiB đĩa tạm ở phiên quy mô','phiên lõi DuckDB mất','giây của Spark','DuckDB nhanh hơn'],
            20:expected['authors'],21:[expected[21][6]+' dòng thuộc Test. LightGBM A có MAE Test thấp nhất','B_dynamic, C','nhãn toàn Train'],22:['temporal cross-fitting','B_dynamic và C']}
        check(all(t in words for t in claims.get(i,[])),f'speech context {i}')
    check(cursor==960 and set(totals.values())=={480},'speaker totals')
    questions=re.split(r'(?m)^### \d+\. ',parts[1])[1:]
    check(len(questions)==6,'QA count')
    for i,(q,values) in enumerate(zip(questions,expected['answers']),1):
        check(num(q)==values,f'UNMATCHED answer {i} {num(q)}')
        check(not any(token in q for token in BAN),f'answer leak {i}')
    for q,keys in zip(questions,[
        ['nhóm ứng viên','nhóm mơ hồ','lời gọi chính tắc','Tỷ lệ liên thông dùng'],
        ['cạnh','Bậc tổng','cặp có hướng'],
        ['PageRank–MCR','PageRank '+expected[15][9],'bậc vào '+expected[15][10],
         'bậc ra '+expected[15][11],'K-core '+expected[15][12],'Trung gian có p_Holm'],
        ['Ridge A → A_id','/'.join(expected[16][6:8]),'trung vị ΔMAE','mẫu đóng góp'],
        ['LightGBM B_dynamic → C','khoảng bootstrap','Wilcoxon','p_Holm'],
        ['DuckDB','Phiên lõi','phiên quy mô','đĩa tạm của DuckDB']]):
        check(all(k in q for k in keys),'QA values')


def verify_text(i,body,expected):
    # [14] cites L. Page, whose surname must be preserved verbatim.
    if i==23:
        body=re.sub(r'L\.\s+Page,','',body).replace('https://parquet.apache.org/docs/','')
    check(not any(x in body for x in BAN) and not re.search(r'(?i)\bpage\b|\bT\d{2}[a-z]?\b|[A-Z]:\\|(?:docs|reports|scripts)/',body),f'leak {i}')
    if i<23:
        check(num(body)==['212','12',str(i),'23']+expected[i],f'UNMATCHED {i} {num(body)} vs {expected[i]}')
    terms={1:COVER,2:['Tab tổng quan','Tab RQ1','Tab RQ2','Tab RQ3'],
           6:['Mẫu có HTTP_MCR = HTTP_RT. Silver gắn cờ cả hai loại chỉ số.'],
           5:['So sánh sai số giữa các bậc đặc trưng']+[f'[{j}] {author} et al.' for j,author in enumerate(expected['authors'],1)],
           8:['quy ước của nhóm','CDF cơ sở','hiệu CDF','chuẩn hóa'],
           9:['A_id','B_dynamic, C dùng nhãn toàn Train','window_progress'],
           10:['cấu hình đạt có','Watchdog ngắt','cấu hình Pandas khi vượt ngưỡng RSS'],
           13:['trace hoàn chỉnh','IP(S2M) chiếm','RPC','HTTP'],
           15:['PageRank liên hệ','PageRank–MCR','Nhóm PageRank cao nhất','âm yếu ở PageRank ('+expected[15][9]+') và bậc vào ('+expected[15][10]+')',
               'dương yếu Bậc ra ρ = '+expected[15][11]+' và K-core ρ = '+expected[15][12],
               'Trung gian không có ý nghĩa với p_Holm'],
           16:['LightGBM A có MAE thấp nhất','Trên Common Cohort, A_id, B, B_dynamic và C đều không giảm MAE của LightGBM so với A.',
               'MAE · '+expected[16][3]+' ms','RMSE thấp nhất, đạt '+expected[16][5]+' ms',
               'Trung vị ΔMAE là '+expected[16][8]+' ms',expected[16][10]+' ms vào ΔMAE gộp','MA-15m có RMSE thấp nhất','Ridge A → A_id','lịch sử nội tại và biến thời gian','/'.join(expected[16][6:8])],
           17:['Persistence · '+expected[17][2]+' ms MAE thấp nhất trên '+expected[17][3]+' quan sát dịch vụ–phút đột biến',
               'B_dynamic → C ΔMAE = '+expected[17][4]+' ms','chưa đạt'],
           18:[expected[18][4]+' siêu dịch vụ Nhánh P95 dùng LightGBM C ('+expected[18][6]+' biến) trên phút đích có ≥ '+expected[18][7]+' RPC ('+expected[18][8]+' dòng Test)',
               'Sai số dự báo P95 MAE = '+expected[18][10]+' ms RMSE = '+expected[18][11]+' ms',
               'PR-AUC (Average Precision) = '+expected[18][13]+' và Precision = '+expected[18][14]+' đều thấp hơn tỷ lệ dương nền '+expected[18][15]],
           19:['Đỉnh RSS (MiB)','RSS '+expected[19][19]+'–'+expected[19][20]+' MiB',
               expected[19][26]+' MiB đĩa tạm ở phiên quy mô',
               'phiên lõi '+expected[19][7]+' s '+expected[19][8]+' s',
               'quy mô '+expected[19][10]+' s '+expected[19][11]+' s','● DuckDB ■ PySpark ▲ Pandas','Toàn bộ dữ liệu DuckDB PySpark Ghép','DuckDB nhanh hơn','PySpark ghép','phiên lõi','quy mô','Tăng tốc cạnh'],
           20:['Burr XII IE212 Luo [1]','Theo tiêu chí của Huye [2], nhóm ghi nhận '+expected[20][15]+' trace thiếu cha','Winchester [3]','Bakhtin [4]'],
           21:['Common Cohort có '+expected[21][5]+' dòng. Trên '+expected[21][6]+' dòng Test, thêm đồ thị và đồng trú chưa giảm MAE so với LightGBM A.',
               'rò rỉ nội bộ Train','B_dynamic, C','chưa kiểm định','âm yếu với PageRank và bậc vào','dương yếu với bậc ra và K-core'],
           22:['temporal cross-fitting','A_id và chuẩn hóa hạ nguồn của B_dynamic, C']}
    if i in (5,15,19,20):
        labels={5:expected['authors'],15:['PageRank','MCR','bậc vào','bậc ra','K-core','Trung gian'],
                19:['DuckDB','PySpark','Pandas'],20:expected['authors']}
        occurrences={5:[1]*4,15:[4,2,1,1,1,1],19:[3,3,3],20:[1]*4}
        for label,count in zip(labels[i],occurrences[i]):
            check(clean(body).casefold().count(clean(label).casefold())==count,f'{i} label {label}')
    check(all(clean(t) in clean(body) for t in terms.get(i,[])),f'claims {i}')


# Reviewed PowerPoint renders at 1440 x 810, in slide order. Reinspect any
# changed page before updating its fingerprint, including after renderer changes.
PAGE_SHA256 = (
    '8d1826d9042029fbd76758a767e8e428c3bbe7dd2b1d2223d3ff26d82af87c5c',
    '691dfcc3bfae829ab8b5c5399c2df28446cc48727e3ea00b49746ebbc72dcf38',
    '08e03ccf1d9e74868cc8c0123925c1880cd63226288471bc0f0f041dc2b45787',
    'ac8df84864c73adee74b7a02beb59947f5ba6304e730725f0b3ccb03737c978a',
    '29d418b52a98cb510ac572c12fa59877dd52226035994655e7e15616dc8b7212',
    '39ae752e4bac3f68495586f6edca42bdc5c69ade3c386465bd41e7c3a8d569d7',
    '299466e5db89a7ee057a30d4dc94c38adbe3dbeb9ca3f7761367a5b5f680b91f',
    '837503d6549450a2260d60c150f6256adbc3cb07d342b57e4900c315d6bbf1f0',
    'c1b57ea01ff971b0d354baf4d21f0ab6ee614bfc93025eae822cfe00be5b3b71',
    '939588e65dd8a47f310cd1311dab94aae476b5eb133e9a3ca6f1073f19f8b3a6',
    '69df8a07ba467c72a861b66afc71ad9851b60c422e51669fd896fcbde2f391ac',
    'fb0b683d914d58255795302671795c4bd204c58a0c7176f9fe316ea544f7a2c0',
    '73d1e80b912572e2796d40eaa5aa47d4e1792106c299f91c25da237d1e133b4e',
    '5e47b6cf5a8324b819446ba504782c4a3714e16ab3934d56f4770a33eea5e6c5',
    '9e94965b5990fde242d8c4d2cc7a05f9c77448d40ab54bea8f7758e4e35a0b0f',
    '139e5fbe47ea34f9db0b630b414ad58fdfcac763583cebcaf24cb3f185441469',
    'b6b0008939fb9f6b159af6c437527fbcaa5bec691f07d91cd452568113a85f35',
    '15c2b6f42003af524aba757d9b9b2610585979877333e2edf23be89a35e192cc',
    '92e9bdfdac44fde8de24c4ee031444a43fcc05871c7c3437e4cc11e608a01825',
    'cd50b5f8cf70309c143f922cdced05cb4502709994e9298a281d674ad4e891c6',
    '668392d37c1858dd6f302dbf75143b3ed190da3ffc0fdac507c6330546d9d06c',
    'ba7d56fa2bb5f08a0f183859e788d655a3c8d6a872c5706d35cb6d75ade1ae1a',
    '9dae2c103b9c0b832340861a7438c9a5dd88a75f33ceda8ea65042cf0850ee73',
)


def verify_pdf(i,page,body):
    # Compare the complete ordered text, including text outside expected frames.
    check(clean(page.get_text())==clean(body),f'UNMATCHED PDF text {i}')
    pix=page.get_pixmap(matrix=pymupdf.Matrix(1.5,1.5),annots=True)
    check(hashlib.sha256(pix.samples).hexdigest()==PAGE_SHA256[i-1],f'PDF render changed {i}')


def pdf_mutations(page,body):
    count=0
    for action in ('cover','leak'):
        with pymupdf.open() as copy:
            copy.insert_pdf(page.parent,from_page=page.number,to_page=page.number)
            target=copy[0]
            if action=='cover':
                rect=target.search_for('LightGBM A')[0]
                target.draw_rect(rect,color=None,fill=(1,1,1),overlay=True)
                check(clean(target.get_text())==clean(body),'cover must preserve text layer')
            else:
                target.insert_text((12,520),'T45a Page 999')
                check('T45a Page 999' in target.get_text(),'missing injected text')
            count+=reject(verify_pdf,16,target,body)
    return count


def geometry(i,shapes,page):
    frame=page.rect
    words=page.get_text('words')
    occupied=[]
    for s in shapes:
        rect=pymupdf.Rect(s.left,s.top,s.left+s.width,s.top+s.height)/12700
        check(rect.x0>=0 and rect.y0>=0 and rect.x1<=frame.width+.2 and rect.y1<=frame.height+.2,f'overrun {i}')
        if s.has_text_frame and s.text:
            for p in s.text_frame.paragraphs:
                for r in p.runs:
                    check(r.font.name=='Segoe UI' and r.font.size.pt>=(9 if i==23 else 11),f'font {i}')
            area=pymupdf.Rect(rect.x0-2,rect.y0-3,rect.x1+2,rect.y1+3)
            local=''.join(w[4] for w in words if area.contains(pymupdf.Point((w[0]+w[2])/2,(w[1]+w[3])/2)))
            check(clean(s.text) in clean(local),f'PDF frame {i}: {s.text[:70]} / {local[:70]}')
        elif s.shape_type!=MSO_SHAPE_TYPE.PICTURE:
            continue
        for prev in occupied:
            check((rect & prev).get_area()<.5,f'overlap {i} {rect} {prev}')
        occupied.append(rect)


def main():
    report,refs=word()
    expected,mutations=sources(report)
    script=(DOC/'IE212_Kich_ban_Thuyet_trinh_Video.md').read_text(encoding='utf8')
    verify_script(script,expected)
    for old,new in [('675/1.187','674/1.187'),('00:35','00:34'),('Tab RQ3','Tab X'),
                     ('chưa giảm MAE','đã giảm MAE'),('LightGBM C dự báo','Ridge A dự báo'),
                     ('MiB đĩa tạm ở phiên','GiB đĩa tạm ở phiên')]:
        mutations+=reject(verify_script,script.replace(old,new),expected)
    for section,old,new in [('## Slide 16 ·','675/1.187','107/1.187'),
                            ('### 1.','279.747','999.999'),('### 4.','675/1.187','107/1.187'),
                            ('## Slide 15 ·','âm yếu','dương yếu'),('### 3.','PageRank','K-core')]:
        prefix,tail=script.split(section,1)
        mutations+=reject(verify_script,prefix+section+tail.replace(old,new,1),expected)
    ppt=Presentation(FILE)
    check(abs(ppt.slide_width/ppt.slide_height-16/9)<.0001,'aspect')
    with pymupdf.open(FILE.with_suffix('.pdf')) as pdf:
        check('PowerPoint' in pdf.metadata['producer'],'PDF export')
        check(len(pdf)==len(ppt.slides)==23,'count')
        images=0
        for i,(slide,page) in enumerate(zip(ppt.slides,pdf),1):
            check(abs(page.rect.width/page.rect.height-16/9)<.001,'PDF aspect')
            shapes=list(slide.shapes)
            body=' '.join(s.text for s in shapes if s.has_text_frame and s.text)
            check(f'IE212.R12 · Đồ án Cuối kỳ | {i} / 23' in body,'footer')
            verify_text(i,body,expected)
            if i==23:
                check(all(clean(s) in clean(body) for s in refs),'Word bibliography')
            else:
                # Mutate a real value inside the claim rather than appending a token.
                token=list(re.finditer(r'[+−-]?\d+(?:[.,]\d+)*%?',body))[-1]
                mutations+=reject(verify_text,i,body[:token.start()]+'9999'+body[token.end():],expected)
                if i==19:
                    mutations+=reject(verify_text,i,body.replace('DuckDB PySpark','PySpark DuckDB'),expected)
                for old,new in {5:[('Luo','Jones')],15:[('PageRank','K-core'),('âm yếu','dương yếu'),
                                ('−0,0926','+0,0926'),('bậc vào','bậc ra')],
                                16:[('LightGBM A','LightGBM C'),('không giảm','đã giảm')],
                                18:[('LightGBM C','Ridge A'),('ms','s')],
                                19:[('MiB','GiB'),('MiB đĩa','GiB đĩa'),('DuckDB','PySpark'),('PySpark','DuckDB')]}.get(i,[]):
                    mutations+=reject(verify_text,i,body.replace(old,new,1),expected)
            verify_pdf(i,page,body)
            if i==16:
                mutations+=pdf_mutations(page,body)
            geometry(i,shapes,page)
            mutations+=pictures(i,shapes,page,expected)
            images+=len(page.get_image_info())
        check(images==17,'image total')
    print(f'PASS | 23 PPTX / 23 PDF | 17 images | 20 references | 480 + 480 s | {mutations} mutations detected | 0 UNMATCHED')


if __name__=='__main__':
    main()
