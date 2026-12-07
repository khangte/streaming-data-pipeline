"""파티션별 입력 건수 비율과 단계별 파티션 backlog 최댓값을 집계한다(PRD 02 '파티션 수와 메시지 키 측정').

사용: python3 docs/measurements/partition_summary.py <profile.csv> <생성기 run_id[,run_id]> <Spark run_id>
- 배치별 파티션 입력 건수 = 이번 end_offsets[p] − 직전 배치 end_offsets[p]. 첫 배치는 기준으로만 쓴다.
- 구간 경계는 analyze_profile.py와 같다(생성기 첫 1초 구간 시작 + 누적 duration_sec).
관리자 계정으로 ClickHouse HTTP에 조회만 한다.
"""

import csv
import json
import sys

from analyze_profile import q  # 같은 디렉터리의 조회 도우미를 재사용한다


def main() -> None:
    profile, gen_ids, spark_id = sys.argv[1], sys.argv[2].split(","), sys.argv[3]
    gen = ",".join(f"'{g}'" for g in gen_ids)
    t0 = q(f"SELECT toString(min(interval_start)) t FROM ops.producer_stats WHERE run_id IN ({gen})")[0]["t"]
    segments, start = [], 0
    with open(profile) as f:
        for row in csv.DictReader(f):
            end = start + int(row["duration_sec"])
            segments.append((row["label"], start, end))
            start = end

    # t는 생성기 시작(t0)부터의 초다.
    rows = q(f"""SELECT dateDiff('millisecond', toDateTime64('{t0}', 3, 'UTC'), trigger_at) / 1000 t,
                        trigger_execution_ms, end_offsets, latest_offsets
                 FROM ops.spark_query_progress WHERE run_id = '{spark_id}' ORDER BY batch_id""")
    prev, batches = None, []
    for r in rows:
        end = {int(k): v for k, v in r["end_offsets"].items()}
        latest = {int(k): v for k, v in r["latest_offsets"].items()} or end
        if prev is not None:
            batches.append({"t": r["t"], "ms": r["trigger_execution_ms"],
                            "input": {p: end[p] - prev.get(p, end[p]) for p in end},
                            "backlog": {p: latest.get(p, end[p]) - end[p] for p in end}})
        prev = end

    parts = sorted({p for b in batches for p in b["input"]})
    total = {p: sum(b["input"][p] for b in batches) for p in parts}
    all_in = sum(total.values()) or 1
    result = {"spark_run_id": spark_id, "generator_run_ids": gen_ids, "t0": t0, "partitions": len(parts),
              "input_by_partition": total,
              "input_share": {p: round(total[p] / all_in, 4) for p in parts}, "segments": []}
    for label, s, e in segments:
        seg = [b for b in batches if s <= b["t"] < e]
        if not seg:
            continue
        result["segments"].append({
            "label": label, "batches": len(seg),
            "trigger_avg_ms": round(sum(b["ms"] for b in seg) / len(seg)),
            "trigger_max_ms": max(b["ms"] for b in seg),
            "input_share": {p: round(sum(b["input"][p] for b in seg) / (sum(sum(b["input"].values()) for b in seg) or 1), 4)
                            for p in parts},
            "backlog_max": {p: max(b["backlog"][p] for b in seg) for p in parts},
            "backlog_total_max": max(sum(b["backlog"].values()) for b in seg),
        })
    print(json.dumps(result, ensure_ascii=False, indent=1, default=str))


if __name__ == "__main__":
    main()
