"""다이어그램 3 스파이크 원자료와 B1, B2를 같은 평가 구간으로 집계한다."""
import json
import math
import statistics
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'docs/measurements/2026-12-08-diagram3-spike'


def stats(values):
    """평균과 정렬 순위 p95를 반환한다."""
    values = sorted(x for x in values if x is not None)
    if not values:
        return None
    return {'avg': round(statistics.fmean(values), 1), 'p95': round(values[math.ceil(len(values) * .95) - 1], 1), 'n': len(values)}


def dt(value):
    """UTC 시각 문자열을 시간대로 변환한다."""
    return datetime.fromisoformat(value.replace('Z', '+00:00')).replace(tzinfo=None)


def count_offsets(lines):
    """토픽 파티션의 오프셋 합계를 계산한다."""
    return sum(int(line.rsplit(':', 1)[1]) for line in lines)


def main():
    """평가 구간 지표와 전체 건수를 JSON으로 저장한다."""
    data = json.loads((OUT / 'result.json').read_text())
    start = dt(data['gen_start'])
    rows = [row for row in data['progress'] if start + timedelta(seconds=300) <= dt(row['trigger_at']) < start + timedelta(seconds=450) and row['input']]
    output = {'status': data['status'], 'spark_run_id': data['spark_run_id'], 'selected_batches': len(rows), 'spike': {k: stats([row[k] for row in rows]) for k in ('trigger', 'classify', 'jdbc', 'dlq')}, 'batch_totals': {k: sum(row[k] for row in data['progress']) for k in ('input_rows', 'order_rows', 'excluded_rows', 'dlq_rows')}, 'orders': data['orders'], 'failed_attempts': data['failed_attempts'], 'producer': data['producer'], 'generator_final': data['generator_final'], 'generator_exit': data['generator_exit'], 'topic_counts': {topic: count_offsets(data['offsets_after'][topic]) - count_offsets(data['offsets_before'][topic]) for topic in data['offsets_before']}}
    output['target_5000ms_pass'] = bool(rows) and output['spike']['trigger']['p95'] <= 5000
    output['baselines'] = {}
    for name in ('B1', 'B2'):
        baseline = json.loads((ROOT / f'docs/measurements/2026-12-07-hybrid-ab/{name}/analysis.json').read_text())
        output['baselines'][name] = {k: baseline['spike'][k] for k in ('trigger', 'classify', 'jdbc', 'dlq')}
    (ROOT / 'docs/measurements/2026-12-08-diagram3-spike.json').write_text(json.dumps(output, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
