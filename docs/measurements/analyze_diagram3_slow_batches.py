"""느린 배치를 저장된 원자료(태스크 지표, 생성기 1초 행, docker stats, ClickHouse system 로그)로 분석한다. 새 측정은 하지 않고 읽기 전용 조회만 한다."""
import gzip
import json
import re
import statistics
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

MAIN = Path('/home/kang/projects/log-etlm-2')
HERE = Path(__file__).resolve().parent
ENV = dict(re.findall(r'^([A-Z_]+)=(.*)$', (MAIN / '.env').read_text(), re.M))
PEAK_IDS = range(61, 120)
OS_METRICS = ['OSUserTimeNormalized', 'OSSystemTimeNormalized', 'OSIOWaitTimeNormalized', 'OSStealTimeNormalized',
              'OSSoftIrqTimeNormalized', 'LoadAverage1']
# 대상: 이름, 원자료 폴더, Spark 컨테이너 이름, 느린 배치, 판정 요약에 쓰는 단계 시간 출처
TARGETS = [
    {'name': 'd3_steady1', 'dir': HERE / '2026-12-08-diagram3-steady', 'container': None, 'batches': [97, 70], 'tasks': False},
    {'name': 'd3_steady2', 'dir': HERE / '2026-12-08-diagram3-steady2', 'container': 'log-etlm-diagram3-steady2', 'batches': [66], 'tasks': True},
    {'name': 'base_1207_steady', 'dir': MAIN / 'docs/measurements/2026-12-07-jdbc-decomp-steady', 'container': 'log-etlm-2-spark-1',
     'batches': [61, 62, 93, 95, 97, 100], 'tasks': True},
]


def q(sql):
    """관리자 계정으로 ClickHouse를 읽기 전용 조회한다."""
    req = urllib.request.Request(f"http://127.0.0.1:{ENV['CLICKHOUSE_HTTP_HOST_PORT']}/?default_format=JSONEachRow", data=sql.encode(),
                                 headers={'X-ClickHouse-User': ENV['CLICKHOUSE_USER'], 'X-ClickHouse-Key': ENV['CLICKHOUSE_PASSWORD']})
    return [json.loads(x) for x in urllib.request.urlopen(req).read().decode().splitlines()]


def ts(s):
    """'YYYY-MM-DD HH:MM:SS.mmm' 또는 ISO 문자열을 naive UTC datetime으로 바꾼다."""
    return datetime.fromisoformat(s.replace('GMT', '').replace('Z', '').replace(' ', 'T')[:26])


def med(v):
    return round(statistics.median(v), 1) if v else None


def load_run(t):
    """Spark run_id, 생성기 id, 배치별 진행 행을 읽는다."""
    d = t['dir']
    if (d / 'result.json').exists():
        r = json.loads((d / 'result.json').read_text())
        return r['spark_run_id'], r['generator_ids'], {p['batch_id']: p for p in r['progress']}
    ids = dict(l.split(' ', 1) for l in (d / 'ids.txt').read_text().splitlines())
    a = json.loads((d / 'analyze.json').read_text())
    rows = {b['b']: {'batch_id': b['b'], 'input': b['n'], 'trigger': b['trig'], 'classify': b['cls'], 'jdbc': b['ow'], 'dlq': b['dw']} for b in a['batches']}
    return ids['spark_run_id'].strip(), ids['generator_run_ids'].strip().split(','), rows


def batch_rows(run_id):
    """ops.spark_query_progress에서 배치 시작 시각(UTC), 트리거 시간을 가져온다."""
    return {r['batch_id']: r for r in q(f"SELECT batch_id, toString(trigger_at) trigger_at, trigger_execution_ms, num_input_rows FROM ops.spark_query_progress WHERE run_id='{run_id}'")}


def task_summary(tasks):
    """한 stage의 태스크 목록을 요약한다(시간 ms)."""
    dur = [x['duration'] for x in tasks]
    run = [x['executorRunTime'] for x in tasks]
    cpu = [x['executorCpuTime'] / 1e6 for x in tasks]
    return {'tasks': len(tasks), 'dur': sorted(dur), 'max_over_median': round(max(dur) / statistics.median(dur), 2),
            'sched_delay_max': max(x['schedulerDelay'] for x in tasks), 'run_sum': sum(run), 'cpu_sum': round(sum(cpu)),
            'cpu_over_run': round(sum(cpu) / max(sum(run), 1), 2), 'gc_sum': sum(x['jvmGcTime'] for x in tasks), 'gc_max': max(x['jvmGcTime'] for x in tasks),
            'deser_max': max(x['executorDeserializeTime'] for x in tasks), 'records_read': [x['recordsRead'] for x in tasks],
            'shuffle_read': [x['shuffleRecordsRead'] for x in tasks], 'bytes_read': [x['bytesRead'] for x in tasks]}


def jobs_by_batch(d):
    """jobs.json의 description('batch = N')으로 배치별 job을 묶는다(제출 순)."""
    out = {}
    for j in json.loads((d / 'jobs.json').read_text()):
        m = re.search(r'batch = (\d+)', j.get('description') or '')
        if m and j.get('stageIds') not in ('[]', [], None):
            out.setdefault(int(m.group(1)), []).append(j)
    for v in out.values():
        v.sort(key=lambda j: int(j['jobId']))
    return out


def stage_profile(d):
    """배치별 job 순서(위치)마다 stage 요약을 만든다. 반환: {배치: [(jobId, jobName, 요약)]}"""
    tasks = [json.loads(l) for l in (d / 'tasks.jsonl').read_text().splitlines() if l.strip()]
    by_job = {}
    for x in tasks:
        by_job.setdefault(x['jobId'], {}).setdefault(x['stageId'], []).append(x)
    jobs = jobs_by_batch(d)
    prof = {}
    for b, js in jobs.items():
        rows = []
        for j in js:
            for st in by_job.get(int(j['jobId']), {}).values():
                rows.append({'job': int(j['jobId']), 'name': st[0]['stageName'][:30], 'job_ms': round((ts(j['completionTime']) - ts(j['submissionTime'])).total_seconds() * 1000), **task_summary(st)})
        prof[b] = rows
    return prof


def window_metrics(start, end, gen_ids, peak_range, container, docker):
    """배치 구간의 생성기 1초 합계, 호스트 OS 지표, docker CPU, ClickHouse INSERT 시간을 모은다."""
    lo, hi = start - timedelta(seconds=2), end + timedelta(seconds=1)
    f = lambda x: x.strftime('%Y-%m-%d %H:%M:%S')  # noqa: E731
    gen = "run_id IN (" + ",".join(f"'{g}'" for g in gen_ids) + ")"
    prod = q(f"SELECT toString(toStartOfSecond(interval_start)) t, sum(generated) g, sum(acked) a FROM ops.producer_stats WHERE {gen} AND interval_start BETWEEN '{f(lo)}' AND '{f(hi)}' GROUP BY t ORDER BY t")
    mets = {}
    for m in OS_METRICS:
        w = q(f"SELECT avg(value) w, max(value) mx FROM system.asynchronous_metric_log WHERE metric='{m}' AND event_time BETWEEN '{f(start)}' AND '{f(end)}'")[0]
        p = q(f"SELECT avg(value) a, quantile(.95)(value) p95 FROM system.asynchronous_metric_log WHERE metric='{m}' AND event_time BETWEEN '{f(peak_range[0])}' AND '{f(peak_range[1])}'")[0]
        mets[m] = {'window_avg': round(w['w'], 2), 'window_max': round(w['mx'], 2), 'peak_avg': round(p['a'], 2), 'peak_p95': round(p['p95'], 2)}
    ins = q(f"SELECT count() n, round(avg(query_duration_ms)) avg, max(query_duration_ms) max FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND event_time BETWEEN '{f(start)}' AND '{f(hi)}'")[0]
    ins_peak = q(f"SELECT round(avg(query_duration_ms)) avg, round(quantile(.95)(query_duration_ms)) p95, max(query_duration_ms) max FROM system.query_log WHERE type='QueryFinish' AND query_kind='Insert' AND event_time BETWEEN '{f(peak_range[0])}' AND '{f(peak_range[1])}'")[0]
    out = {'generated_per_sec': [(r['t'][11:19], int(r['g'])) for r in prod], 'os_metrics': mets, 'ch_insert_window': ins, 'ch_insert_peak': ins_peak}
    if docker:
        cpu = {}
        for t, name, v in docker:
            if lo <= t <= hi:
                cpu.setdefault(name, []).append(v)
        allp = {}
        for t, name, v in docker:
            if peak_range[0] <= t <= peak_range[1]:
                allp.setdefault(name, []).append(v)
        out['docker_cpu_pct'] = {n: {'window_avg': round(statistics.fmean(v)), 'window_max': round(max(v)), 'peak_median': round(statistics.median(allp[n])),
                                     'peak_p95': round(sorted(allp[n])[int(len(allp[n]) * .95)])} for n, v in cpu.items() if n in allp}
    return out


def read_docker(d):
    """docker stats 로그를 (UTC 시각, 컨테이너, CPU%) 목록으로 읽는다."""
    p = d / 'docker_stats.txt'
    if not p.exists():
        return None
    rows = []
    for l in p.read_text(errors='ignore').splitlines():
        m = re.match(r'^(\d{4}-\d\d-\d\dT[\d:.]+) .*?(log-etlm[\w-]+) +([\d.]+)%', l)
        if m:
            rows.append((ts(m.group(1)), m.group(2), float(m.group(3))))
    return rows


def peak_corr(gens, peak_range, bt, rows, docker, container):
    """피크 배치 59개 각각의 구간(시작~끝)에서 생성기 최소 초당 건수, 호스트 사용자 CPU, Spark 컨테이너 CPU를 구해 트리거 시간과 순위 상관을 낸다."""
    f = lambda x: x.strftime('%Y-%m-%d %H:%M:%S')  # noqa: E731
    gen = "run_id IN (" + ",".join(f"'{g}'" for g in gens) + ")"
    prod = {ts(r['t']): int(r['g']) for r in q(f"SELECT toString(toStartOfSecond(interval_start)) t, sum(generated) g FROM ops.producer_stats WHERE {gen} AND interval_start BETWEEN '{f(peak_range[0])}' AND '{f(peak_range[1] + timedelta(seconds=20))}' GROUP BY t")}
    osu = {ts(r['t']): r['v'] for r in q(f"SELECT toString(event_time) t, value v FROM system.asynchronous_metric_log WHERE metric='OSUserTimeNormalized' AND event_time BETWEEN '{f(peak_range[0])}' AND '{f(peak_range[1] + timedelta(seconds=20))}'")}
    pts = []
    for b in PEAK_IDS:
        if b not in bt:
            continue
        st = ts(bt[b]['trigger_at'])
        en = st + timedelta(milliseconds=int(bt[b]['trigger_execution_ms']))
        gs = [v for t, v in prod.items() if st - timedelta(seconds=1) <= t <= en]
        us = [v for t, v in osu.items() if st <= t <= en]
        sc = [v for t, n, v in (docker or []) if n == container and st <= t <= en]
        kf = [v for t, n, v in (docker or []) if n == 'log-etlm-2-kafka-1' and st <= t <= en]
        pts.append({'kafka_cpu_avg': statistics.fmean(kf) if kf else None, 'batch': b, 'trigger': int(bt[b]['trigger_execution_ms']), 'gen_min': min(gs) if gs else None, 'os_user_avg': statistics.fmean(us) if us else None,
                    'spark_cpu_avg': statistics.fmean(sc) if sc else None})
    out = {'n': len(pts)}
    for key in ('gen_min', 'os_user_avg', 'spark_cpu_avg', 'kafka_cpu_avg'):
        v = [(p['trigger'], p[key]) for p in pts if p[key] is not None]
        if len(v) > 10:
            out[key] = {'spearman_with_trigger': round(statistics.correlation([a for a, _ in v], [b for _, b in v], method='ranked'), 2),
                        'median': round(statistics.median(b for _, b in v), 1)}
    # 생성기 최소 초당 건수가 7,000 미만인 배치 수와 그 배치의 트리거 중앙값
    low = [p for p in pts if p['gen_min'] is not None and p['gen_min'] < 7000]
    out['gen_min_below_7000'] = {'n': len(low), 'batches': [p['batch'] for p in low], 'trigger_median': med([p['trigger'] for p in low])}
    out['top5_trigger'] = [{k: (round(v, 1) if isinstance(v, float) else v) for k, v in p.items()} for p in sorted(pts, key=lambda p: -p['trigger'])[:5]]
    return out


def main():
    """대상별로 느린 배치와 대조 배치(피크 중 느린 배치를 뺀 나머지)의 stage 단위 차이를 계산해 저장한다."""
    result = {}
    for t in TARGETS:
        run_id, gens, rows = load_run(t)
        bt = batch_rows(run_id)
        peak_start = ts(bt[61]['trigger_at']) - timedelta(seconds=5)
        peak_range = (peak_start, peak_start + timedelta(seconds=300))
        slow_ids = t['batches']
        peak_rows = [rows[i] for i in PEAK_IDS if i in rows]
        ctl = [r for r in peak_rows if r['batch_id'] not in slow_ids and r['batch_id'] != 61]
        out = {'spark_run_id': run_id, 'control_n': len(ctl),
               'control_phase_median_ms': {k: med([r[k] for r in ctl]) for k in ('input', 'trigger', 'classify', 'jdbc', 'dlq')}, 'batches': {}}
        prof = stage_profile(t['dir']) if t['tasks'] else {}
        docker = read_docker(t['dir']) if t['container'] else None
        ctl_by_pos = {}
        for b in PEAK_IDS:
            if b in prof and b not in slow_ids and b != 61:
                for i, s in enumerate(prof[b]):
                    ctl_by_pos.setdefault(i, []).append(s)
        for b in slow_ids:
            r, tr = rows[b], bt[b]
            start = ts(tr['trigger_at'])
            end = start + timedelta(milliseconds=int(tr['trigger_execution_ms']))
            item = {'trigger_at_utc': tr['trigger_at'], 'input': int(tr['num_input_rows']),
                    'phases_ms': {k: round(r[k], 1) for k in ('trigger', 'classify', 'jdbc', 'dlq')},
                    'window': window_metrics(start, end, gens, peak_range, t['container'], docker)}
            sp = t['dir'] / 'storage.jsonl'
            if sp.exists():  # Spark UI REST 폴링(0.5초 주기) 간격: 드라이버가 멈추면 간격이 늘어난다
                at = [ts(json.loads(l)['at'][:26]) for l in sp.read_text().splitlines()]
                gaps = [(y - x).total_seconds() for x, y in zip(at, at[1:])]
                inw = [g for g, x in zip(gaps, at) if start <= x <= end]
                item['ui_poll_gap_s'] = {'window_max': round(max(inw), 2), 'run_max': round(max(gaps), 2), 'run_median': round(statistics.median(gaps), 2)}
            if b in prof:
                item['stages'] = []
                for i, s in enumerate(prof[b]):
                    c = ctl_by_pos.get(i, [])
                    item['stages'].append({**s, 'control_median': {'job_ms': med([x['job_ms'] for x in c]), 'max_task': med([max(x['dur']) for x in c]),
                                                                   'run_sum': med([x['run_sum'] for x in c]), 'cpu_sum': med([x['cpu_sum'] for x in c]),
                                                                   'gc_sum': med([x['gc_sum'] for x in c]), 'sched_delay_max': med([x['sched_delay_max'] for x in c])}})
            c = out['control_phase_median_ms']
            item['ratio_to_control_median'] = {k: round(r[k] / c[k], 2) for k in ('trigger', 'classify', 'jdbc', 'dlq')}
            out['batches'][b] = item
        out['peak_corr'] = peak_corr(gens, peak_range, bt, rows, docker, t['container'])
        result[t['name']] = out
    (HERE / '2026-12-08-diagram3-slow-batches.json').write_text(json.dumps(result, ensure_ascii=False, indent=1) + '\n')
    for name, o in result.items():
        print('==', name, o['control_phase_median_ms'])
        print('   corr', json.dumps(o['peak_corr']))
        for b, it in o['batches'].items():
            w = it['window']
            print('-- batch', b, it['trigger_at_utc'], it['input'], it['phases_ms'], 'ratio', it['ratio_to_control_median'])
            print('   gen/s', w['generated_per_sec'])
            print('   os', {k: (v['window_avg'], v['peak_avg'], v['peak_p95']) for k, v in w['os_metrics'].items()})
            print('   ins', w['ch_insert_window'], 'peak', w['ch_insert_peak'], 'docker', w.get('docker_cpu_pct'))
            for s in it.get('stages', []):
                print('   stage', s['job'], s['name'], 'job', s['job_ms'], 'dur', s['dur'], 'mom', s['max_over_median'], 'sd', s['sched_delay_max'], 'run/cpu', s['run_sum'], s['cpu_sum'], 'gc', s['gc_sum'], s['gc_max'], 'rec', s['records_read'], 'sh', s['shuffle_read'], 'ctl', s['control_median'])


main()
