"""다이어그램 3 실행 결과를 PRD 06 기준으로 분석한다. 사용: analyze_diagram3_profile.py <이름> <프로파일 csv 이름> [출력 json 이름]."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TAG, PROFILE = sys.argv[1], sys.argv[2]
OUT = ROOT / f'docs/measurements/2026-12-08-diagram3-{TAG}'


def main():
    """기존 판정기를 실행해 구간 판정과 회복 시간을 저장한다."""
    data = json.loads((OUT / 'result.json').read_text())
    path = ROOT / 'docs/measurements/analyze_profile.py'
    source = path.read_text() if False else Path('/home/kang/projects/log-etlm-2/docs/measurements/analyze_profile.py').read_text()
    source = source.replace('(ROOT / ".env").read_text()', "Path('/home/kang/projects/log-etlm-2/.env').read_text()")
    module = {'__file__': str(path), '__name__': 'diagram3_profile_analysis'}
    exec(compile(source, str(path), 'exec'), module)
    report = module['analyze'](str(ROOT / 'apps/log_generator/profiles' / PROFILE), data['generator_ids'], data['spark_run_id'])
    out = ROOT / 'docs/measurements' / (sys.argv[3] if len(sys.argv) > 3 else f'2026-12-08-diagram3-{TAG}-analysis.json')
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({k: report[k] for k in report if k != 'batches'}, ensure_ascii=False, indent=1)[:6000])


if __name__ == '__main__':
    main()
