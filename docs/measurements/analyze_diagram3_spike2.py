"""다이어그램 3 스파이크 1, 2차를 입력 건수로 정규화해 A1, A2, B1, B2, B3와 비교한다."""
import json
import math
import statistics
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MAIN = Path('/home/kang/projects/log-etlm-2/docs/measurements')
KEYS = ('classify', 'jdbc', 'dlq')


def stat(values):
    """평균과 정렬 순위 p95를 반환한다."""
    values = sorted(x for x in values if x is not None)
    return {'avg': round(statistics.fmean(values), 1), 'p95': round(values[math.ceil(len(values) * .95) - 1], 1), 'n': len(values)}


def dt(value):
    """UTC 시각 문자열을 시간대 없는 시각으로 변환한다."""
    return datetime.fromisoformat(value.replace('Z', '+00:00')).replace(tzinfo=None)


def count_offsets(lines):
    """토픽 파티션의 오프셋 합계를 계산한다."""
    return sum(int(line.rsplit(':', 1)[1]) for line in lines)


def run(name):
    """한 실행의 평가 구간 지표, 건당 시간, 출력 검증을 계산한다."""
    data = json.loads((ROOT / f'docs/measurements/{name}/result.json').read_text())
    start = dt(data['gen_start'])
    rows = [r for r in data['progress'] if start + timedelta(seconds=300) <= dt(r['trigger_at']) < start + timedelta(seconds=450) and r['input']]
    big = [r for r in rows if r['input'] > 40000]
    topics = {t: count_offsets(data['offsets_after'][t]) - count_offsets(data['offsets_before'][t]) for t in data['offsets_before']}
    raw, dlq = (topics[t] for t in sorted(topics, key=lambda t: t.startswith('dlq')))
    return {'selected_batches': len(rows), 'per_input_batches': len(big), 'input': stat([r['input'] for r in rows]),
            'trigger': stat([r['trigger'] for r in rows]), **{k: stat([r[k] for r in rows]) for k in KEYS},
            'per_input_us': {k: stat([1000 * r[k] / r['input'] for r in big]) for k in KEYS},
            'checks': {'generated': sum(p['generated'] for p in data['producer']), 'acked': sum(p['acked'] for p in data['producer']), 'failed': sum(p['failed'] for p in data['producer']),
                       'raw_topic_offsets': raw, 'spark_input_rows': sum(r['input_rows'] for r in data['progress']), 'orders': data['orders'],
                       'spark_order_rows': sum(r['order_rows'] for r in data['progress']), 'dlq_topic_offsets': dlq, 'spark_dlq_rows': sum(r['dlq_rows'] for r in data['progress']),
                       'failed_attempts': len(data['failed_attempts']), 'generator_exit': data['generator_exit'], 'status': data['status']}}


def old(path):
    """A/B 분석 결과에서 같은 형식의 지표를 읽는다."""
    s = json.loads(path.read_text())['spike']
    return {'input': s['input'], 'trigger': s['trigger'], **{k: s[k] for k in KEYS}, 'per_input_us': s['per_input_us']}


def main():
    """전체 비교표와 실행 간 편차를 JSON으로 저장한다."""
    runs = {n: old(MAIN / f'2026-12-07-hybrid-ab/{n}/analysis.json') for n in ('A1', 'A2', 'B1', 'B2')}
    runs['B3'] = old(MAIN / '2026-12-08-hybrid-repartition/B3/analysis.json')
    runs['D3-1'] = run('2026-12-08-diagram3-spike')
    runs['D3-2'] = run('2026-12-08-diagram3-spike2')
    for r in runs.values():
        p = r['per_input_us']
        r['per_input_us']['total'] = {'avg': round(sum(p[k]['avg'] for k in KEYS), 1), 'p95': round(sum(p[k]['p95'] for k in KEYS), 1)}
    spread = {}
    for a, b in (('A1', 'A2'), ('B1', 'B2'), ('D3-1', 'D3-2')):
        spread[f'{a}/{b}'] = {m: {'a': x, 'b': y, 'diff_pct_of_mean': round(abs(x - y) / ((x + y) / 2) * 100, 1)} for m, (x, y) in {
            'trigger_avg': (runs[a]['trigger']['avg'], runs[b]['trigger']['avg']), 'trigger_p95': (runs[a]['trigger']['p95'], runs[b]['trigger']['p95']),
            'input_avg': (runs[a]['input']['avg'], runs[b]['input']['avg']),
            **{f'{k}_us_avg': (runs[a]['per_input_us'][k]['avg'], runs[b]['per_input_us'][k]['avg']) for k in (*KEYS, 'total')}}.items()}
    base = {k: round(statistics.fmean(runs[n]['per_input_us'][k]['avg'] for n in ('A1', 'A2')), 1) for k in (*KEYS, 'total')}
    d3 = {k: round(statistics.fmean(runs[n]['per_input_us'][k]['avg'] for n in ('D3-1', 'D3-2')), 1) for k in (*KEYS, 'total')}
    out = {'runs': runs, 'spread': spread, 'mean_per_input_us': {'A': base, 'D3': d3, 'D3_vs_A_pct': {k: round((d3[k] / base[k] - 1) * 100, 1) for k in base}}}
    (ROOT / 'docs/measurements/2026-12-08-diagram3-spike2.json').write_text(json.dumps(out, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
