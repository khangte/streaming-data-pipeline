"""배치 단계 시간과 JDBC 쓰기 분해를 한 JSON으로 만든다(PRD 03 'JDBC 쓰기 시간 분해와 스파이크 배치 단계 시간 측정 계획').

사용: python3 docs/measurements/analyze_jdbc_decomp.py <run_jdbc_decomp.sh 출력 디렉터리> <Spark run_id> <from_utc> <to_utc>
- 입력: 출력 디렉터리의 jobs.json, tasks.jsonl(collect_spark_tasks.py). ClickHouse는 조회만 한다.
- 단계 시간은 spark_batch_phases.phases를, 서버 INSERT 시간은 system.query_log의 spark_writer INSERT를 쓴다.
- 쓰기 job의 태스크와 서버 INSERT는 job 구간 안에서 입력 바이트 순위와 written_rows 순위로 짝지어 비교한다(태스크 recordsRead는 캐시 컬럼 배치 수라 행 수가 아니다).
"""

import json
import statistics
import sys
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

from analyze_profile import q
from spark_batch_phases import ms, phases, ts


def pct(values: list[float], p: float) -> float:
    """정렬 순위 방식(올림) 백분위수."""
    v = sorted(values)
    return round(v[min(len(v) - 1, max(0, -(-int(len(v) * p * 1000) // 1000) - 1))], 1) if v else None


def stat(values: list[float]) -> dict:
    """평균, p50, p95, 최대."""
    values = [x for x in values if x is not None]
    if not values:
        return {}
    return {"avg": round(statistics.fmean(values), 1), "p50": round(statistics.median(values), 1),
            "p95": pct(values, 0.95), "max": round(max(values), 1), "n": len(values)}


def main() -> None:
    out_dir, run_id, start, end = Path(sys.argv[1]), *sys.argv[2:5]
    jobs = json.loads((out_dir / "jobs.json").read_text())
    tasks = [json.loads(line) for line in (out_dir / "tasks.jsonl").read_text().splitlines()]
    rows = phases(jobs, run_id, start, end)
    result = {"window": [start, end], "batches_n": len(rows)}
    result["phases_ms"] = {k: stat([r.get(k) for r in rows]) for k in
                           ("n", "trig", "cls", "ow", "dw", "cb", "pre_cb_ms", "cb_to_first_job", "agg_span",
                            "gap_agg_to_orders", "orders_save_job", "gap_orders_to_dlq", "dlq_save_job",
                            "cb_end_to_trig_end", "driver_total")}

    # 쓰기 job(배치별 첫 save)과 태스크
    by_batch = defaultdict(list)
    for j in jobs:
        d = j.get("description") or ""
        if f"runId = {run_id}" in d and "batch = " in d and j["name"].startswith("save at") and j.get("completionTime"):
            by_batch[int(d.rsplit("batch = ", 1)[1])].append(j)
    task_by_job = defaultdict(list)
    for t in tasks:
        task_by_job[t["jobId"]].append(t)
    ins = q(f"""SELECT toString(query_start_time_microseconds,'UTC') s, toString(event_time_microseconds,'UTC') e,
        query_duration_ms d, written_rows w, written_bytes wb, length(query) ql,
        ProfileEvents['NetworkReceiveElapsedMicroseconds'] nr, ProfileEvents['ReadCompressedBytes'] rcb,
        ProfileEvents['RealTimeMicroseconds'] rt, ProfileEvents['UserTimeMicroseconds'] ut, ProfileEvents['SystemTimeMicroseconds'] st
        FROM system.query_log WHERE user='spark_writer' AND type='QueryFinish' AND query_kind='Insert'
        AND query LIKE 'INSERT INTO silver.order_events%' AND event_time >= toDateTime('{start[:19].replace('T', ' ')}', 'UTC') - 10
        AND event_time <= toDateTime('{end[:19].replace('T', ' ')}', 'UTC') + 30 ORDER BY query_start_time_microseconds""")
    for i in ins:
        i["s"], i["e"] = ts(i["s"]), ts(i["e"])
    meta = q(f"""SELECT substring(query,1,40) k, query_duration_ms d FROM system.query_log
        WHERE user='spark_writer' AND type='QueryFinish' AND query_kind='Select' AND query LIKE '%FROM silver.order_events WHERE 1=0'
        AND event_time >= toDateTime('{start[:19].replace('T', ' ')}', 'UTC') AND event_time <= toDateTime('{end[:19].replace('T', ' ')}', 'UTC')""")

    # 배치 앞 job 3개(지표 집계). 첫 job이 Kafka 읽기, 분류 UDF, 캐시 적재를 함께 실행한다.
    all_by_batch = defaultdict(list)
    for j in jobs:
        d = j.get("description") or ""
        if f"runId = {run_id}" in d and "batch = " in d and j.get("completionTime"):
            all_by_batch[int(d.rsplit("batch = ", 1)[1])].append(j)
    agg = defaultdict(list)
    for r in rows:
        for k, j in enumerate(sorted(all_by_batch.get(r["b"], []), key=lambda j: j["jobId"])[:3]):
            tk = task_by_job.get(j["jobId"], [])
            if not tk:
                continue
            agg[f"agg_job{k}_ms"].append(ms(ts(j["submissionTime"]), ts(j["completionTime"])))
            agg[f"agg_job{k}_tasks"].append(len(tk))
            agg[f"agg_job{k}_max_task_run_ms"].append(max(t["executorRunTime"] or 0 for t in tk))
            agg[f"agg_job{k}_sum_task_run_ms"].append(sum(t["executorRunTime"] or 0 for t in tk))
            agg[f"agg_job{k}_sum_task_jvm_cpu_ms"].append(sum(t["executorCpuTime"] or 0 for t in tk) / 1e6)
            agg[f"agg_job{k}_sum_gc_ms"].append(sum(t["jvmGcTime"] or 0 for t in tk))
    result["agg_jobs"] = {k: stat(v) for k, v in agg.items()}

    pairs, unmatched, stage_rows = [], 0, []
    for r in rows:
        saves = sorted(by_batch.get(r["b"], []), key=lambda j: j["jobId"])
        if not saves:
            continue
        job = saves[0]
        js, je = ts(job["submissionTime"]), ts(job["completionTime"])
        ts_ = task_by_job.get(job["jobId"], [])
        if not ts_:
            continue
        runs = [t["executorRunTime"] for t in ts_ if t["executorRunTime"] is not None]
        durs = [t["duration"] for t in ts_ if t["duration"] is not None]
        job_ms = ms(js, je)
        slow = max(ts_, key=lambda t: t["duration"] or 0)
        stage_rows.append({"b": r["b"], "job_ms": job_ms, "tasks": len(ts_), "max_task_ms": max(durs), "min_task_ms": min(durs),
                           "job_minus_max_task": job_ms - max(durs), "max_over_median_run": max(runs) / max(1, statistics.median(runs)),
                           "bytes_max_over_min": max(t["bytesRead"] or 0 for t in ts_) / max(1, min(t["bytesRead"] or 0 for t in ts_)),
                           "slowest_is_most_bytes": slow["bytesRead"] == max(t["bytesRead"] or 0 for t in ts_),
                           "task_sum_run": sum(runs), "task_sum_cpu_ms": sum(t["executorCpuTime"] or 0 for t in ts_) / 1e6,
                           "task_sum_gc": sum(t["jvmGcTime"] or 0 for t in ts_), "task_sched_delay_max": max(t["schedulerDelay"] or 0 for t in ts_)})
        window = [i for i in ins if js - timedelta(seconds=1) <= i["s"] <= je + timedelta(seconds=1)]
        # recordsRead는 캐시 컬럼 배치 수라 행 수가 아니다. 입력 바이트(bytesRead) 순위와 INSERT 행 수 순위로 짝짓는다(INSERT 수가 태스크 수와 같을 때만).
        if len(window) == len(ts_):
            stage_rows[-1].update({'rows_max': max(i['w'] for i in window), 'rows_min': min(i['w'] for i in window),
                                   'rows_max_over_min': max(i['w'] for i in window) / max(1, min(i['w'] for i in window)),
                                   'insert_ms_max': max(i['d'] for i in window), 'insert_ms_sum': sum(i['d'] for i in window)})
        if len(window) != len(ts_):
            unmatched += len(ts_)
            continue
        for t, hit in zip(sorted(ts_, key=lambda t: t["bytesRead"] or 0), sorted(window, key=lambda i: i["w"])):
            tl = ts(t["launchTime"])
            pairs.append({"b": r["b"], "rows": hit["w"], "task_duration": t["duration"], "task_run": t["executorRunTime"],
                          "task_cpu_ms": (t["executorCpuTime"] or 0) / 1e6, "task_gc": t["jvmGcTime"], "server_ms": hit["d"],
                          "net_recv_ms": hit["nr"] / 1000, "server_rt_ms": hit["rt"] / 1000, "server_cpu_ms": (hit["ut"] + hit["st"]) / 1000,
                          "written_bytes": hit["wb"], "query_len": hit["ql"], "recv_bytes_compressed": hit["rcb"],
                          "client_side_ms": t["executorRunTime"] - hit["d"],
                          "insert_start_after_launch_ms": ms(tl, hit["s"]),
                          "insert_end_before_task_end_ms": ms(hit["e"], tl + timedelta(milliseconds=t["duration"]))})
    result["write_job"] = {k: stat([s[k] for s in stage_rows]) for k in
                           ("job_ms", "max_task_ms", "min_task_ms", "job_minus_max_task", "max_over_median_run", "bytes_max_over_min", "rows_max", "rows_min", "rows_max_over_min", "insert_ms_max", "insert_ms_sum", "task_sum_run", "task_sum_cpu_ms", "task_sum_gc", "task_sched_delay_max")}
    result["write_job"]["slowest_task_has_most_bytes_ratio"] = round(
        statistics.fmean(1 if s["slowest_is_most_bytes"] else 0 for s in stage_rows), 3)
    result["paired_task_vs_insert"] = {k: stat([p[k] for p in pairs]) for k in
                                       ("rows", "task_duration", "task_run", "task_cpu_ms", "task_gc", "server_ms", "net_recv_ms",
                                        "server_rt_ms", "server_cpu_ms", "written_bytes", "query_len", "client_side_ms",
                                        "insert_start_after_launch_ms", "insert_end_before_task_end_ms")}
    result["paired_task_vs_insert"]["pairs"] = len(pairs)
    result["paired_task_vs_insert"]["unmatched_tasks"] = unmatched
    result["all_inserts_in_window"] = {k: stat([i[k] for i in ins]) for k in ("d", "w", "wb")} | {"n": len(ins)}
    result["metadata_select_where_1_0_ms"] = stat([m["d"] for m in meta])
    (out_dir / "analyze.json").write_text(json.dumps({**result, "batches": rows, "stage_rows": stage_rows, "pairs": pairs}, ensure_ascii=False, indent=1, default=str))
    print(json.dumps(result, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
