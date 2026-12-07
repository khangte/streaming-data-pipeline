"""실행 중인 Spark UI REST에서 완료 스테이지의 태스크 실행 시간 분포를 모아 파티션 편중을 본다.

사용: python3 docs/measurements/spark_task_skew.py <태스크 수> > out.json
- 태스크 수가 원본 파티션 수와 같은 스테이지(Kafka 읽기 스테이지)만 본다.
- 스테이지마다 executorRunTime 최소·중앙·최대를 taskSummary로 받아 최대/중앙 비율을 낸다.
- Spark UI가 보관한 스테이지(기본 1,000개)까지만 남아 있다.
"""

import json
import statistics
import sys
import urllib.request

BASE = "http://127.0.0.1:4040/api/v1/applications"


def get(path: str):
    """Spark UI REST JSON 응답을 돌려준다."""
    with urllib.request.urlopen(f"{BASE}{path}") as r:
        return json.load(r)


def main() -> None:
    tasks = int(sys.argv[1])
    app = get("")[0]["id"]
    stages = [s for s in get(f"/{app}/stages?status=complete") if s["numTasks"] == tasks]
    ratios, rows = [], []
    for s in stages:
        summ = get(f"/{app}/stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0,0.5,1")
        lo, mid, hi = summ["executorRunTime"]
        rows.append({"stage": s["stageId"], "name": s["name"][:60], "min_ms": lo, "median_ms": mid, "max_ms": hi})
        if mid > 0:
            ratios.append(hi / mid)
    print(json.dumps({
        "stages": len(rows), "tasks_per_stage": tasks,
        "max_over_median": {"median": round(statistics.median(ratios), 2) if ratios else None,
                            "p90": round(sorted(ratios)[int(len(ratios) * 0.9)], 2) if ratios else None},
        "min_over_max_median": round(statistics.median(r["min_ms"] / r["max_ms"] for r in rows if r["max_ms"]), 2) if rows else None,
        "rows": rows,
    }, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
