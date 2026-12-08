"""V2V3 스파이크 실행을 평가 구간(생성 시작 후 300~450초)으로 분석한다. 사용: analyze_v23_spike.py <이름>..."""
import json
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from analyze_diagram3_spike2 import KEYS, ROOT, dt, run, stat


def main():
    """각 실행의 스파이크 구간 통계와 검증 항목을 저장한다."""
    out = {}
    for tag in sys.argv[1:]:
        r = run(f'2026-12-08-{tag}')
        data = json.loads((ROOT / f'docs/measurements/2026-12-08-{tag}/result.json').read_text())
        start = dt(data['gen_start'])
        rows = [x for x in data['progress'] if start + timedelta(seconds=300) <= dt(x['trigger_at']) < start + timedelta(seconds=450) and x['input']]
        r['over_5000ms'] = sum(x['trigger'] > 5000 for x in rows)
        r['max_trigger'] = max(x['trigger'] for x in rows)
        r['memory_peak'] = data.get('memory_peak')
        r['host_before'] = data['host_before']['loadavg']
        r['started_at'], r['finished_at'] = data['started_at'], data.get('finished_at')
        r['run_id'] = data['spark_run_id']
        out[tag] = r
    (ROOT / 'docs/measurements/2026-12-08-v23-spike.json').write_text(json.dumps(out, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
