"""혼합 검증 실행의 시간, Spark UI 지표와 원본 및 적재 건수를 대조한다."""

import gzip
import json
import sys
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path

from analyze_jdbc_decomp import stat
from analyze_profile import q
from spark_batch_phases import ms, ts


def json_lines(path: Path) -> list[dict]:
    """JSON Lines 기록을 읽는다."""
    with (gzip.open(path, "rt") if path.suffix == ".gz" else path.open()) as stream:
        return [json.loads(line) for line in stream]


def offset_snapshots(out: Path) -> dict[str, dict[str, dict[int, int]]]:
    """실행 전후 Kafka 파티션별 end offset을 반환한다."""
    snapshots = {}
    for name in ("before", "after"):
        snapshot = defaultdict(dict)
        for line in (out / f"offsets_{name}.txt").read_text().splitlines():
            topic, partition, offset = line.split(":")
            snapshot[topic][int(partition)] = int(offset)
        snapshots[name] = dict(snapshot)
    assert snapshots["before"].keys() == snapshots["after"].keys() and snapshots["before"]
    return snapshots


def main() -> None:
    """운영 지표와 Spark REST 원자료를 배치 ID로 연결한다."""
    out, trial = Path(sys.argv[1]), sys.argv[2]
    ids = dict(line.split(maxsplit=1) for line in (out / "ids.txt").read_text().splitlines())
    run_id = ids["spark_run_id"]
    progress = q(f"SELECT * FROM ops.spark_query_progress WHERE run_id = '{run_id}' ORDER BY batch_id")
    attempts = q(f"SELECT * FROM ops.spark_batch_attempts WHERE run_id = '{run_id}' ORDER BY batch_id")
    gen_ids = ids["generator_run_ids"].split(",")
    producer = q(f"""
        SELECT run_id, target_eps, count() intervals, sum(generated) generated, sum(acked) acked,
               sum(failed) failed, max(queue_len_max) max_queue
        FROM ops.producer_stats WHERE run_id IN ({','.join(repr(i) for i in gen_ids)})
        GROUP BY run_id, target_eps ORDER BY run_id, target_eps
    """)
    orders = q(f"""
        SELECT count() rows, uniqExact(tuple(kafka_partition, kafka_offset)) distinct_source_offsets
        FROM silver.order_events WHERE spark_run_id = '{run_id}'
    """)[0]
    generators = []
    for line in (out / "gen.err").read_text().splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        if "kinds" in row:
            generators.append(row)
    kinds = {kind: sum(row["kinds"][kind]["count"] for row in generators)
             for kind in ("normal_order", "health_check", "invalid_order")}
    succeeded = {r["batch_id"]: r for r in attempts if r["status"] == "succeeded"}
    batch_totals = {key: sum(r[key] for r in succeeded.values())
                    for key in ("input_rows", "order_rows", "excluded_rows", "dlq_rows")}

    jobs = json.loads((out / "jobs.json").read_text())
    jobs_by_batch = defaultdict(list)
    for job in sorted(jobs, key=lambda j: j["jobId"]):
        description = job.get("description") or ""
        if f"runId = {run_id}" in description and "batch = " in description:
            jobs_by_batch[int(description.rsplit("batch = ", 1)[1])].append(job)
    tasks_by_job = defaultdict(list)
    for task in json_lines(out / "tasks.jsonl"):
        tasks_by_job[task["jobId"]].append(task)
    sql_by_job = defaultdict(list)
    for execution in json_lines(out / "sql.jsonl.gz"):
        for ident in execution.get("successJobIds", []):
            sql_by_job[ident].append(execution)
    storage = json_lines(out / "storage.jsonl")
    storage_times = [ts(sample["at"]).replace(tzinfo=None) for sample in storage]
    # 기준선과 동일하게 생성기 시작 시각을 기준으로 평가 구간을 정한다.
    start = ts(ids["gen_start"])
    lower, upper = (120, 600) if trial == "steady" else (300, 450)
    window = start + timedelta(seconds=lower), start + timedelta(seconds=upper)
    snapshots = offset_snapshots(out)
    before, after = snapshots["before"], snapshots["after"]
    source_topic = next(topic for topic in before if topic.startswith("raw."))
    dlq_topic = next(topic for topic in before if topic.startswith("dlq."))
    last_offsets = before[source_topic]
    rows = []
    for p in progress:
        batch = p["batch_id"]
        attempt = succeeded.get(batch)
        end_offsets = {int(k): v for k, v in p["end_offsets"].items()}
        offset_input = None
        if end_offsets.keys() == last_offsets.keys():
            offset_input = sum(end_offsets[k] - last_offsets[k] for k in last_offsets)
            last_offsets = end_offsets
        if not attempt or not attempt["input_rows"]:
            continue
        batch_jobs = jobs_by_batch[batch]
        executions = {item["id"]: item for job in batch_jobs for item in sql_by_job[job["jobId"]]}
        udf = []
        scans = []
        for execution in executions.values():
            for node in execution.get("nodes", []):
                measurements = [{"execution": execution["id"], "node": node["nodeId"],
                                 "value": int(metric["value"].replace(",", ""))}
                                for metric in node.get("metrics", [])
                                if metric["name"] == "number of output rows" and metric["value"]]
                if node["nodeName"] == "Scan ExistingRDD":
                    scans.extend(measurements)
                if node["nodeName"] == "ArrowEvalPython":
                    udf.extend(measurements)
        callback = ts(attempt["callback_started_at"])
        callback_end = callback + timedelta(milliseconds=attempt["callback_total_ms"])
        samples = storage[bisect_left(storage_times, callback):bisect_left(storage_times, callback_end)]
        full_caches = [sorted(rdds, key=lambda r: r["id"]) for sample in samples
                       if len(rdds := sample["rdds"]) == 2
                       and all(r["numCachedPartitions"] == r["numPartitions"] for r in rdds)]
        job_rows = []
        for job in batch_jobs:
            tasks = tasks_by_job[job["jobId"]]
            job_rows.append({
                "job": job["jobId"], "name": job["name"].split(" at ")[0],
                "duration_ms": ms(ts(job["submissionTime"]), ts(job["completionTime"])),
                "stages": job["stageIds"], "done_stages": job["numCompletedStages"],
                "tasks": len(tasks), "failed_tasks": job["numFailedTasks"],
                "source_records_read": sum(t["recordsRead"] or 0 for t in tasks if t["bytesRead"] == 0),
                "cached_input_bytes": sum(t["bytesRead"] or 0 for t in tasks),
            })
        rows.append({
            "batch": batch, "in_window": window[0] <= ts(p["trigger_at"]) < window[1],
            "trigger_ms": p["trigger_execution_ms"],
            "input": attempt["input_rows"], "progress_input": p["num_input_rows"], "offset_input": offset_input,
            "order_rows": attempt["order_rows"], "excluded_rows": attempt["excluded_rows"], "dlq_rows": attempt["dlq_rows"],
            "backlog": sum(p["latest_offsets"].values()) - sum(p["end_offsets"].values()),
            "classify_ms": attempt["classification_ms"], "jdbc_ms": attempt["orders_write_ms"],
            "dlq_ms": attempt["dlq_write_ms"], "jobs": job_rows, "sql_execution_ids": sorted(executions),
            "udf_nodes": udf, "source_scan_nodes": scans,
            "sampled_full_caches": bool(full_caches),
            "sampled_cache_pairs": max(full_caches, key=lambda rdds: sum(r["memoryUsed"] for r in rdds), default=[]),
            "cache_peak_bytes": max((sum(r["memoryUsed"] for r in s["rdds"]) for s in samples), default=None),
            "cache_peak_disk_bytes": max((sum(r["diskUsed"] for r in s["rdds"]) for s in samples), default=None),
        })
    selected = [row for row in rows if row["in_window"]]
    offsets = {topic: {part: end[part] - before[topic][part] for part in end}
               for topic, end in after.items()}
    checks = {
        "two_generator_workers_acked_all": len(generators) == 2 and all(
            r["kafka"]["acked"] == r["events_written"] and r["kafka"]["failed"] == r["kafka"]["undelivered"] == 0
            for r in generators
        ),
        "input": sum(kinds.values()) == sum(offsets[source_topic].values()) == batch_totals["input_rows"],
        "orders": kinds["normal_order"] == batch_totals["order_rows"] == orders["rows"] == orders["distinct_source_offsets"],
        "health_check": kinds["health_check"] == batch_totals["excluded_rows"],
        "dlq": kinds["invalid_order"] == batch_totals["dlq_rows"] == sum(offsets[dlq_topic].values()),
        "source_end_matches_broker": last_offsets == after[source_topic],
    }
    end = ts(ids["gen_end"]) + timedelta(seconds=30)
    stalls = q(f"""
        SELECT * FROM ops.host_stalls WHERE detected_at >= '{start}' AND detected_at < '{end}' ORDER BY detected_at
    """)
    sampled_udf = [row for row in selected if row["udf_nodes"]]
    print(json.dumps({
        "trial": trial, "ids": ids, "window": [t.isoformat() for t in window],
        "n_batches": len(selected),
        "timings": {key: stat([row[key] for row in selected])
                    for key in ("input", "trigger_ms", "classify_ms", "jdbc_ms", "dlq_ms", "backlog")},
        "spark_ui": {
            "job_layout": Counter("/".join(j["name"] for j in r["jobs"]) for r in selected),
            "job_duration_ms": {
                index: stat([row["jobs"][index]["duration_ms"] for row in selected if len(row["jobs"]) > index])
                for index in range(max((len(row["jobs"]) for row in selected), default=0))
            },
            "kafka_once_first_job": sum(bool(r["jobs"]) and r["jobs"][0]["source_records_read"] == r["input"]
                                        and not any(j["source_records_read"] for j in r["jobs"][1:]) for r in selected),
            "offset_progress_counts_match": sum(r["offset_input"] == r["progress_input"] == r["input"]
                                                for r in selected),
            "sql_source_rows_in_one_execution": sum(
                bool(positive := [n for n in r["source_scan_nodes"] if n["value"]])
                and {n["value"] for n in positive} == {r["input"]}
                and len({n["execution"] for n in positive}) == 1 for r in selected
            ),
            "storage_samples": len(storage),
            "fully_cached_batches_sampled": sum(r["sampled_full_caches"] for r in selected),
            "cache_peak_bytes": stat([r["cache_peak_bytes"] for r in selected]),
            "cache_peak_disk_bytes": max((r["cache_peak_disk_bytes"] or 0 for r in selected), default=0),
            "udf_batches_with_metric": len(sampled_udf),
            "udf_batches_with_one_active_node": sum(sum(node["value"] > 0 for node in r["udf_nodes"]) == 1
                                                       for r in sampled_udf),
            "udf_output_matches_dlq": sum(sum(node["value"] for node in r["udf_nodes"]) == r["dlq_rows"]
                                          for r in sampled_udf),
            "udf_output_pct": stat([100 * sum(node["value"] for node in r["udf_nodes"]) / r["input"]
                                    for r in sampled_udf]),
        },
        "counts": {
            "generator_kinds": kinds, "generator_workers": generators, "producer_intervals": producer,
            "kafka_offset_deltas": offsets, "clickhouse_orders": orders,
            "checks": checks, "batch_attempt_rows": batch_totals,
            "failed_attempts": len(attempts) - sum(r["status"] == "succeeded" for r in attempts),
        },
        "host_stalls": stalls, "progress": progress, "attempts": attempts, "batches": rows,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
