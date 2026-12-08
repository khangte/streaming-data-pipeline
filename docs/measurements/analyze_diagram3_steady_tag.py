"""다이어그램 3 steady 실행을 PRD 06과 같은 구간 기준으로 분석한다."""
import json
import math
import statistics
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
import sys
TAG = sys.argv[1]
OUT = ROOT / f'docs/measurements/2026-12-08-diagram3-{TAG}'


def stat(values):
    """평균과 정렬 순위 p95, p99를 계산한다."""
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    return {'n': len(values), 'avg': round(statistics.fmean(values), 1),
            'p95': round(values[math.ceil(len(values) * .95) - 1], 1),
            'p99': round(values[math.ceil(len(values) * .99) - 1], 1)}


def main():
    """기존 판정기와 배치 원자료를 결합해 결과를 저장한다."""
    data = json.loads((OUT / 'result.json').read_text())
    module_path = ROOT / 'docs/measurements/analyze_profile.py'
    source = module_path.read_text().replace('(ROOT / ".env").read_text()', "Path('/home/kang/projects/log-etlm-2/.env').read_text()")
    module = {'__file__': str(module_path), '__name__': 'diagram3_profile_analysis'}
    exec(compile(source, str(module_path), 'exec'), module)
    report = module['analyze'](str(ROOT / 'apps/log_generator/profiles/steady.csv'), data['generator_ids'], data['spark_run_id'])
    t0 = datetime.fromisoformat(report['t0_utc'])
    peak = next(s for s in report['segments'] if s['label'] == 'peak')
    batches = [b for b in report['batches'] if 300 <= b['offset_sec'] - 5 and b['offset_sec'] <= 600]
    batch_ids = [b['batch_id'] for b in batches]
    by_id = {row['batch_id']: row for row in data['progress']}
    selected = [by_id[b] for b in batch_ids if b in by_id]
    by_batch = {b['batch_id']: b for b in report['batches']}
    unrecovered = []
    for b in batches:
        if b['backlog'] > 0:
            following = by_batch.get(b['batch_id'] + 1)
            if following is None or following['backlog'] != 0:
                unrecovered.append({'batch': b['batch_id'], 'next': following})
    query = module['q']
    ids = ','.join(str(i) for i in batch_ids) or '-1'
    event_time = f"toDateTime64('{t0.isoformat(sep=' ')}',3,'UTC')"
    strict_e2e = query(f"SELECT count() AS rows, round(quantileExact(0.99)(d),3) AS p99, round(max(d),3) AS max, countIf(d>10) AS over10 FROM (SELECT dateDiff('millisecond',event_timestamp,ingested_at)/1000 AS d FROM silver.order_events WHERE spark_run_id='{data['spark_run_id']}' AND spark_batch_id IN ({ids}) AND event_timestamp >= {event_time} + INTERVAL 300 SECOND AND event_timestamp < {event_time} + INTERVAL 600 SECOND)")[0]
    for segment in report['segments']:
        acked_eps = segment['acked_eps']
        segment['judgement']['generation'] = (segment['judgement']['generation'] and acked_eps is not None
                                               and abs(acked_eps - segment['target_eps']) <= segment['target_eps'] * .05)
    peak['strict_batch_e2e_sec'] = strict_e2e
    peak['actual_next_batch_not_recovered'] = unrecovered
    peak['judgement']['backlog'] = peak['judgement']['backlog'] and not unrecovered
    output = {'profile_report': report, 'peak_actions_ms': {key: stat([b[key] for b in selected]) for key in ('input', 'trigger', 'classify', 'jdbc', 'dlq')}, 'selected_batch_ids': batch_ids, 'spark_batch_totals': {key: sum(row[key] for row in data['progress']) for key in ('input_rows', 'order_rows', 'excluded_rows', 'dlq_rows')}, 'orders': data['orders'], 'generator_final': data['generator_final'], 'generator_exit': data['generator_exit'], 'failed_attempts': data['failed_attempts'], 'query_runs': data['query_runs'], 'offsets_before': data['offsets_before'], 'offsets_after': data['offsets_after']}
    (ROOT / f'docs/measurements/2026-12-08-diagram3-{TAG}.json').write_text(json.dumps(output, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({'peak': peak, 'actions': output['peak_actions_ms'], 'totals': output['spark_batch_totals'], 'orders': output['orders'], 'failed_attempts': len(output['failed_attempts'])}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
