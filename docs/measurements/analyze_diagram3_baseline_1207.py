"""2026-12-07 기존 로직 steady 실행의 7,500 EPS 피크 구간을 PRD 06 기준으로 재집계한다(저장 원자료와 ClickHouse 읽기 전용 조회)."""
import json
import math
import statistics
from pathlib import Path

MAIN = Path('/home/kang/projects/log-etlm-2')
SRC = MAIN / 'docs/measurements/2026-12-07-jdbc-decomp-steady'
OUT = Path(__file__).resolve().parents[2] / 'docs/measurements/2026-12-08-diagram3-steady-baseline.json'
GEN_IDS = ['3cd90d3908f7409fa14a6e2e2d54007a', 'ae370fe1b3524a3fa51530a333c706ae']
SPARK_ID = 'bae49624-4fb9-4992-af6a-dd8fd1a47bb5'


def stat(values):
    """평균, p95, p99, 최대를 정렬 순위 방식으로 계산한다."""
    v = sorted(x for x in values if x is not None)
    r = lambda i: round(v[math.ceil(len(v) * i) - 1], 1)  # noqa: E731
    return {'n': len(v), 'avg': round(statistics.fmean(v), 1), 'p95': r(.95), 'p99': r(.99), 'max': round(v[-1], 1)}


def main():
    """analyze_profile 구간 판정에 12-07 batch별 단계 시간을 결합한다."""
    path = Path(__file__).with_name('analyze_profile.py')
    src = path.read_text().replace('(ROOT / ".env").read_text()', f"Path('{MAIN}/.env').read_text()")
    mod = {'__file__': str(path), '__name__': 'baseline'}
    exec(compile(src, str(path), 'exec'), mod)
    rep = mod['analyze'](str(Path(__file__).resolve().parents[2] / 'apps/log_generator/profiles/steady.csv'), GEN_IDS, SPARK_ID)
    peak = next(s for s in rep['segments'] if s['label'] == 'peak')
    ids = [b['batch_id'] for b in rep['batches'] if 300 <= b['offset_sec'] - 5 and b['offset_sec'] <= 600]
    an = {b['b']: b for b in json.loads((SRC / 'analyze.json').read_text())['batches']}
    sel = [an[i] for i in ids if i in an]
    acts = {'input': 'n', 'trigger': 'trig', 'classify': 'cls', 'jdbc': 'ow', 'dlq': 'dw'}
    out = {'source': str(SRC), 'spark_run_id': SPARK_ID, 'generator_ids': GEN_IDS, 't0_utc': rep['t0_utc'],
           'peak_segment': peak, 'batch_ids': ids, 'batches_found_in_analyze': len(sel),
           'actions_ms': {k: stat([b[v] for b in sel]) for k, v in acts.items()},
           'over_3500': [{'batch': b['b'], 'trig': b['trig'], 'cls': round(b['cls'], 1), 'ow': round(b['ow'], 1), 'dw': round(b['dw'], 1), 'n': b['n']} for b in sel if b['trig'] > 3500],
           'trigger_without_61_62': stat([b['trig'] for b in sel if b['b'] not in (61, 62)]),
           'all_96_trigger': stat([b['trig'] for b in an.values()]),
           'segments_summary': [{k: s.get(k) for k in ('label', 'target_eps', 'batches', 'trigger_ms')} for s in rep['segments']]}
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({k: out[k] for k in ('batches_found_in_analyze', 'actions_ms', 'over_3500', 'all_96_trigger')}, ensure_ascii=False, indent=1))
    print(json.dumps(peak, ensure_ascii=False)[:1500])


main()
