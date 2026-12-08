"""혼합 검증 A/B 결과를 ClickHouse와 Spark REST 원자료로 재현한다."""

import gzip
import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path

from analyze_jdbc_decomp import stat
from analyze_profile import q
from spark_batch_phases import ms, ts


def clock_ms(value):
    """Spark UI 시간 문자열과 단위를 밀리초로 바꾼다."""
    match = re.search(r"([\d,.]+)\s*(ms|s|min|h)\b", value)
    if not match:
        return None
    return float(match[1].replace(",", "")) * {"ms": 1, "s": 1000, "min": 60000, "h": 3600000}[match[2]]


def python_nodes(executions):
    """Python SQL 노드의 행 수와 워커 시간에서 실제 실행 비용을 추출한다."""
    rows = []
    for execution in executions:
        for node in execution["nodes"]:
            if node["nodeName"] not in {"ArrowEvalPython", "BatchEvalPython"}:
                continue
            metrics = {m["name"]: m["value"] for m in node["metrics"]}
            count = int(metrics.get("number of output rows", "0").replace(",", "") or "0")
            times = {}
            for label, value in metrics.items():
                if not label.startswith("time to "):
                    continue
                lines = value.splitlines()
                display = lines[-1]
                total = clock_ms(display)
                span = re.search(r"\(([^,]+), ([^,]+), (.+?) \(stage", display)
                times[label] = {"sum_ms": total, "max_ms": clock_ms(span[3]) if span else total, "raw": value}
            rows.append({"execution": execution["id"], "node": node["nodeId"], "rows": count, "times": times})
    return rows


def stage_metrics(stage, tasks):
    """태스크 메트릭을 stage별 최대값, 합계, 파티션 편차로 구분한다."""
    valid = [t for t in tasks if t["status"] == "SUCCESS" and t["duration"] is not None
             and t["executorRunTime"] is not None]
    if not valid:
        return None
    start = min(ts(t["launchTime"]) for t in valid)
    end = max(ts(t["launchTime"]) + timedelta(milliseconds=t["duration"]) for t in valid)
    execution = [t["executorRunTime"] for t in valid]
    wall = sorted(t["duration"] for t in valid)
    ranked = sorted(valid, key=lambda t: t["bytesRead"] or 0)
    bytes_read = [t["bytesRead"] or 0 for t in ranked]
    slowest = max(valid, key=lambda t: t["duration"])
    return {
        "stage": stage,
        "task_count": len(valid),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "task_span_ms": ms(start, end),
        "task_duration_max_ms": max(wall),
        "task_duration_max_over_median": max(wall) / max(1, statistics.median(wall)),
        "task_run_max_ms": max(execution),
        "task_run_sum_ms": sum(execution),
        "task_cpu_ms": sum(t["executorCpuTime"] or 0 for t in valid) / 1e6,
        "task_gc_sum_ms": sum(t["jvmGcTime"] or 0 for t in valid),
        "task_gc_max_ms": max(t["jvmGcTime"] or 0 for t in valid),
        "task_sched_max_ms": max(t["schedulerDelay"] or 0 for t in valid),
        "cache_read_bytes": sum(bytes_read),
        "cache_bytes_by_rank": bytes_read,
        "task_ms_by_cache_rank": [t["duration"] for t in ranked],
        "slowest_reads_most_bytes": slowest["bytesRead"] == max(bytes_read),
        "source_records": sum(t["recordsRead"] or 0 for t in valid if t["bytesRead"] == 0),
        "shuffle_records": sum(t["shuffleRecordsRead"] or 0 for t in valid),
    }


def fetch_db(path, run_id, gen_start, gen_end):
    """지속성 저장소의 행을 원자료 JSON으로 남긴다."""
    target = path / "clickhouse.json"
    if target.exists():
        return json.loads(target.read_text())
    rows = q(f"""SELECT p.batch_id, p.trigger_at, p.trigger_execution_ms AS trigger,
        p.num_input_rows AS input, p.end_offsets, p.latest_offsets,
        a.callback_started_at, a.classification_ms AS classify, a.orders_write_ms AS jdbc,
        a.dlq_write_ms AS dlq, a.callback_total_ms AS callback,
        a.input_rows AS classified_input, a.order_rows, a.excluded_rows, a.dlq_rows
        FROM ops.spark_query_progress p INNER JOIN ops.spark_batch_attempts a
        ON a.run_id=p.run_id AND a.batch_id=p.batch_id
        WHERE p.run_id='{run_id}' AND a.status='succeeded' ORDER BY p.batch_id""")
    inserts = q(f"""SELECT query_id, toString(query_start_time_microseconds,'UTC') AS start,
          toString(event_time_microseconds,'UTC') AS end, query_duration_ms AS server_ms,
          written_rows, written_bytes, ProfileEvents['UserTimeMicroseconds']+ProfileEvents['SystemTimeMicroseconds'] AS cpu_us,
          ProfileEvents['NetworkReceiveElapsedMicroseconds'] AS network_wait_us
        FROM system.query_log WHERE type='QueryFinish' AND user='spark_writer' AND query_kind='Insert'
          AND query LIKE 'INSERT INTO silver.order_events%'
          AND event_time >= toDateTime('{gen_start:%Y-%m-%d %H:%M:%S}', 'UTC')
          AND event_time <= toDateTime('{gen_end + timedelta(seconds=32):%Y-%m-%d %H:%M:%S}', 'UTC')
        ORDER BY query_start_time_microseconds""")
    errors = q(f"""SELECT * FROM ops.spark_batch_attempts WHERE run_id='{run_id}' AND status!='succeeded' ORDER BY batch_id""")
    stalls = q(f"""SELECT * FROM ops.host_stalls WHERE detected_at BETWEEN '{gen_start}' AND '{gen_end}' ORDER BY detected_at""")
    orders = q(f"""SELECT count() AS n, uniqExact(tuple(kafka_partition,kafka_offset)) AS distinct_offsets
                    FROM silver.order_events WHERE spark_run_id='{run_id}'""")[0]
    gen_ids = sorted(set(re.findall(r'"run_id":\s*"([0-9a-f]{32})"', (path / "gen.err").read_text())))
    producer = q(f"""SELECT run_id,target_eps,count() AS intervals,sum(generated) AS generated,
          sum(acked) AS acked, sum(failed) AS failed
         FROM ops.producer_stats WHERE run_id IN ({','.join(repr(s) for s in gen_ids)})
         GROUP BY run_id,target_eps ORDER BY run_id,target_eps""") if gen_ids else []
    data = {"progress": rows, "inserts": inserts, "failed_attempts": errors, "host_stalls": stalls,
            "orders": orders, "producer": producer}
    target.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    return data


def summarize_job(job, tasks, inserts):
    """job 구간 및 stage 관측값을 연결하고 쓰기 INSERT를 배치에 귀속한다."""
    start, end = ts(job["submissionTime"]), ts(job["completionTime"])
    stage_rows = [row for sid in job["stageIds"]
                  if (row := stage_metrics(sid, tasks.get((job["jobId"], sid), []))) is not None]
    matched = [row for row in inserts if start <= ts(row["start"]) <= end] if inserts else []
    return {"id": job["jobId"], "name": job["name"].split(" at ")[0], "start": start.isoformat(), "end": end.isoformat(),
            "wall_ms": ms(start, end), "planned_stages": job["stageIds"], "stages": stage_rows, "inserts": matched}


def summarize_run(path):
    """한 실행의 모든 배치와 평가 구간 집계를 만든다."""
    ids = dict(l.split(maxsplit=1) for l in (path / "ids.txt").read_text().splitlines())
    run_id = ids["spark_run_id"]
    gen_start, gen_end = ts(ids["gen_start"]), ts(ids["gen_end"])
    db = fetch_db(path, run_id, gen_start, gen_end)
    jobs = defaultdict(list)
    for job in json.loads((path / "jobs.json").read_text()):
        desc = job["description"] or ""
        if run_id in desc and (match := re.search(r"batch = (\d+)$", desc)):
            jobs[int(match[1])].append(job)
    tasks = defaultdict(list)
    for line in (path / "tasks.jsonl").read_text().splitlines():
        task = json.loads(line)
        tasks[task["jobId"], task["stageId"]].append(task)
    sql = defaultdict(list)
    with gzip.open(path / "sql.jsonl.gz", "rt") as stream:
        for line in stream:
            execution = json.loads(line)
            if (match := re.search(r"batch = (\d+)$", execution["description"] or "")) and execution["successJobIds"]:
                sql[int(match[1])].append(execution)
    storage = []
    for line in (path / "storage.jsonl").read_text().splitlines():
        sample = json.loads(line)
        storage.append((ts(sample["at"]).replace(tzinfo=None), sample["rdds"]))
    previous_offsets = None
    rows = []
    for source in db["progress"]:
        prev, previous_offsets = previous_offsets, source["end_offsets"]
        if not source["input"]:
            continue
        batch = source["batch_id"]
        ordered = sorted(jobs[batch], key=lambda job: job["jobId"])
        save_jobs = [job["jobId"] for job in ordered if job["name"].startswith("save at")]
        job_rows = [summarize_job(job, tasks, db["inserts"] if save_jobs and job["jobId"] == save_jobs[0] else [])
                    | {"sql_executions": [e["id"] for e in sql[batch] if job["jobId"] in e["successJobIds"]]}
                    for job in ordered]
        cb = ts(source["callback_started_at"])
        samples = [rdds for at, rdds in storage if cb <= at <= cb + timedelta(milliseconds=source["callback"])]
        peak = max(samples, key=lambda rdds: sum(r["memoryUsed"] for r in rdds), default=[])
        trigger_at = ts(source["trigger_at"])
        selected = gen_start + timedelta(seconds=300) <= trigger_at < gen_start + timedelta(seconds=450)
        rows.append(source | {
            "selected": selected,
            "jobs": job_rows, "sql_execution_ids": [x["id"] for x in sql[batch]],
            "python": python_nodes(sql[batch]),
            "max_cache_bytes": sum(r["memoryUsed"] for r in peak),
            "cache_rdds_at_peak": peak,
            "cache_disk_bytes": max((sum(r["diskUsed"] for r in sample) for sample in samples), default=0),
            "offset_input": (sum(source["end_offsets"].values()) - sum(prev.values())) if prev and source["end_offsets"] else None,
            "backlog": sum(source["latest_offsets"].values()) - sum(source["end_offsets"].values()),
        })
    selected = [r for r in rows if r["selected"]]
    assert selected, ids
    return {"variant": path.name, "ids": ids, "batches": rows, "spike": summary(selected, path.name.startswith("B")),
            "batch_totals": {k: sum(r[k] for r in rows) for k in ("input", "order_rows", "excluded_rows", "dlq_rows")},
            "orders": db["orders"], "failed_attempts": db["failed_attempts"], "producer": db["producer"],
            "host_stalls": db["host_stalls"]}


def summary(rows, hybrid):
    """분류, 캐시, 쓰기 경로의 평가 배치 통계를 각각 집계한다."""
    by_role = defaultdict(list)
    exact_read = 0
    active_python = []
    sink_python = []
    overlap = []
    insert_rows = []
    for row in rows:
        jobs = row["jobs"]
        classification = [j for j in jobs if j["name"] != "save"]
        saves = [j for j in jobs if j["name"] == "save"]
        roles = ["stage1", "fallback", "agg_map", "agg_reduce"] if hybrid else ["old_udf", "agg_map", "agg_reduce"]
        if len(classification) == len(roles):
            for role, job in zip(roles, classification):
                by_role[role].append(job)
            if hybrid:
                a, b = classification[:2]
                overlap.append(max(0, ms(max(ts(a["start"]), ts(b["start"])), min(ts(a["end"]), ts(b["end"])))))
        if len(saves) == 2:
            by_role["jdbc"].append(saves[0])
            by_role["dlq"].append(saves[1])
            if saves[0]["inserts"]:
                insert_rows.append(saves[0]["inserts"])
        counts = [sum(s["source_records"] for s in j["stages"]) for j in jobs]
        exact_read += bool(counts and counts[0] == row["input"] and not any(counts[1:]))
        active_python.extend(n | {"input": row["input"]} for n in row["python"] if n["rows"] > 0)
        if saves:
            sink_python.extend(n for n in row["python"] if n["rows"] > 0 and n["execution"] in
                               {e for j in saves for e in j.get("sql_executions", [])})
    out = {"batch_count": len(rows), "initial_scan_exact": exact_read,
           "stage1_fallback_job_overlap_ms": stat(overlap), "sink_active_python_nodes": len(sink_python),
           "layout": dict(Counter("/".join(j["name"] for j in r["jobs"]) for r in rows))}
    for key in ("input", "trigger", "classify", "jdbc", "dlq", "backlog", "max_cache_bytes", "cache_disk_bytes"):
        out[key] = stat([r[key] for r in rows])
    out["per_input_us"] = {key: stat([1000 * r[key] / r["input"] for r in rows if r["input"] > 40000])
                            for key in ("classify", "jdbc", "dlq")}
    out["jobs"] = {}
    for role, jobs in by_role.items():
        stats = {"wall_ms": stat([j["wall_ms"] for j in jobs])}
        stages = [s for j in jobs for s in j["stages"]]
        for key in ("task_span_ms", "task_duration_max_ms", "task_duration_max_over_median", "task_run_max_ms",
                    "task_run_sum_ms", "task_cpu_ms", "task_gc_max_ms", "task_count", "cache_read_bytes"):
            stats[key] = stat([s[key] for s in stages])
        if stages and len({len(s["cache_bytes_by_rank"]) for s in stages}) == 1:
            for key in ("cache_bytes_by_rank", "task_ms_by_cache_rank"):
                stats[f"{key}_mean"] = [round(statistics.fmean(values)) for values in zip(*(s[key] for s in stages))]
            stats["slowest_reads_most_bytes_pct"] = round(100 * statistics.fmean(
                s["slowest_reads_most_bytes"] for s in stages), 1)
        out["jobs"][role] = stats
    out["python"] = {
        "active_nodes": len(active_python),
        "rows_pct": stat([100 * n["rows"] / n["input"] for n in active_python]),
        "exec_max_ms": stat([n["times"].get("time to execute Python code", {}).get("max_ms") for n in active_python]),
        "worker_max_ms": stat([n["times"].get("time to run Python workers", {}).get("max_ms") for n in active_python]),
    }
    inserts = [i for batch in insert_rows for i in batch]
    out["inserts"] = {
        "batches": len(insert_rows),
        "count": stat([len(batch) for batch in insert_rows]),
        "task_rows_min": stat([min(i["written_rows"] for i in b) for b in insert_rows]),
        "task_rows_max": stat([max(i["written_rows"] for i in b) for b in insert_rows]),
        "batch_max_min_rows_ratio": stat([max(i["written_rows"] for i in b) / max(1, min(i["written_rows"] for i in b))
                                         for b in insert_rows]),
        "server_ms": stat([i["server_ms"] for i in inserts]),
        "max_server_ms": stat([max(i["server_ms"] for i in b) for b in insert_rows]),
        "cpu_ms": stat([i["cpu_us"] / 1000 for i in inserts]),
    }
    return out


def main():
    """실행별 분석 JSON을 저장한다."""
    for name in sys.argv[1:]:
        path = Path(name)
        result = summarize_run(path)
        (path / "analysis.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        print(path.name, json.dumps(result["spike"], ensure_ascii=False))


if __name__ == "__main__":
    main()
