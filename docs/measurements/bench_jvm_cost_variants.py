"""JVM 비용 후보 오프라인 벤치(D3 대비 V1 캐시 압축 끄기, V2 캐시 원문 축소, V3 시각 재파싱 제거, V123).

기존 bench_classify_variants.py의 입력, 소스, 동등성 수집, Spark 지표 수집을 재사용한다. 실행기는
2026-12-08-jvm-cost-variants/run.sh. 저장소 루트에서 실행한다.
"""

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, median

from pyspark.sql import SparkSession

import bench_classify_variants as B
from classify_variants import classify_batch_variant
from streaming import transforms as T
from streaming.batch import with_spark_columns
from streaming.monitoring import summarize_batch

VARIANTS = ("d3", "v1", "v2", "v3", "v123")
FLAGS = {"d3": (False, False, True), "v1": (False, False, False), "v2": (True, False, True),
         "v3": (False, True, True), "v123": (True, True, False)}  # (shrink_raw, reparse_free, 캐시 압축)
WARMUP, ROUNDS = 3, 30
OUT_DIR = Path("docs/measurements/2026-12-08-jvm-cost-variants")
RESULT = OUT_DIR / "result.json"  # 실행 후 상위 2026-12-08-jvm-cost-variants.json으로 옮긴다
COMPRESS = "spark.sql.inMemoryColumnarStorage.compressed"


def cache_mem(spark) -> int:
    """현재 persist된 모든 RDD의 메모리 크기 합(바이트). 호출자가 소스 캐시분을 뺀다."""
    return sum(i.memSize() for i in spark.sparkContext._jsc.sc().getRDDStorageInfo())


def run_batch(spark, source, variant: str, started: datetime) -> dict:
    """foreachBatch 한 번과 같은 순서로 실행하고 단계별 시간(ms), 캐시 크기, 결과 객체를 돌려준다."""
    shrink, reparse_free, compressed = FLAGS[variant]
    clock = time.perf_counter
    t0 = clock()
    cached, ms, meta = [], {}, {"batch_id": 0}
    base_mem = cache_mem(spark)
    spark.conf.set(COMPRESS, str(compressed).lower())
    try:
        a = clock()
        classified = classify_batch_variant(source, started, cached, shrink, reparse_free)
        counts, lat = summarize_batch(classified, started, True)
        ms["classification_ms"] = (clock() - a) * 1000
        ms["cache_mem_bytes"] = cache_mem(spark) - base_mem
        for name, key, builder in (
                ("orders_a", T.ORDER, lambda f: with_spark_columns(T.select_orders(f), meta, started)),
                ("dlq", T.DLQ, T.build_dlq_records)):
            if counts.get(key):
                a = clock()
                B.noop(builder(classified))
                ms[f"{name}_ms"] = (clock() - a) * 1000
        out = {"counts": counts, "latency": {k: lat[k] for k in ("count", "min_ms", "max_ms")},
               "frames": {"orders_a": (counts, classified), "dlq": (counts, classified)}}
    finally:
        for frame in cached:
            frame.unpersist(blocking=True)
        spark.conf.set(COMPRESS, "true")  # 다른 변형으로 새지 않게 원복
        ms["total_ms"] = (clock() - t0) * 1000
    return {**ms, "counts": out["counts"], "_out": out}


def codegen_sizes(spark, source, variant: str, started: datetime) -> dict:
    """캐시 없는 계획의 생성 코드 서브트리별 최대 메서드 바이트코드 크기."""
    shrink, reparse_free, _ = FLAGS[variant]
    df = classify_batch_variant(source, started, None, shrink, reparse_free)
    debug = getattr(spark._jvm.org.apache.spark.sql.execution.debug, "package$")
    seq = getattr(debug, "MODULE$").codegenStringSeq(df._jdf.queryExecution().executedPlan())
    out = []
    for i in range(seq.size()):
        stats = str(seq.apply(i)._3())
        out.append(stats)
    return {"stats": out}


def p95(xs):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, -(-95 * len(xs) // 100) - 1)]


def summarize(records):
    table = {}
    for size in B.SIZES:
        for v in VARIANTS:
            rows = [r for r in records if r["size"] == size and r["variant"] == v and r["phase"] == "measure"]
            cell = {"n": len(rows), "jobs": sorted({r["jobs"] for r in rows})}
            for key in ("total_ms", "classification_ms", "orders_a_ms", "dlq_ms", "executor_run_ms",
                        "executor_cpu_ms", "gc_ms", "cache_mem_bytes"):
                xs = [r[key] for r in rows if key in r]
                if xs:
                    cell[key] = {"median": round(median(xs), 1), "p95": round(p95(xs), 1),
                                 "mean": round(mean(xs), 1), "max": round(max(xs), 1), "n": len(xs)}
            table[f"{size}/{v}"] = cell
    return table


def attach_gc(records):
    """B.attach_spark_metrics가 안 주는 태스크 GC 시간 합을 job 그룹별로 붙인다."""
    app = B.rest("")[0]["id"]
    jobs = B.rest(f"/{app}/jobs")
    stages = {(s["stageId"], s["attemptId"]): s for s in B.rest(f"/{app}/stages?details=false")}
    by_group = {}
    for j in jobs:
        by_group.setdefault(j.get("jobGroup"), []).append(j)
    for rec in records:
        rec["gc_ms"] = sum(stages[(sid, 0)]["jvmGcTime"] if "jvmGcTime" in stages[(sid, 0)] else 0
                           for j in by_group.get(rec["group"], []) for sid in j["stageIds"]
                           if (sid, 0) in stages and stages[(sid, 0)]["status"] == "COMPLETE")


def main() -> None:
    smoke = "--smoke" in sys.argv
    OUT_DIR.mkdir(exist_ok=True)
    if not B.INPUT.exists():
        B.generate()
    spark = (SparkSession.builder.master("local[3]").appName("bench-jvm-cost-variants")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "3")
             .config("spark.python.sql.dataFrameDebugging.enabled", "false")
             .config("spark.driver.memory", "1536m").config("spark.ui.enabled", "true")
             .config("spark.ui.retainedJobs", "20000").config("spark.ui.retainedStages", "20000")
             .config("spark.sql.ui.retainedExecutions", "20000").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    result = {"seed": B.SEED, "spark": spark.version, "sizes": B.SIZES, "warmup": WARMUP, "rounds": ROUNDS,
              "parity": {}, "codegen": {}, "edge_rows": {}}

    # 1. 동등성
    for size in B.SIZES:
        source, labels = B.make_source(spark, size, with_pretty=True)
        started = datetime.now(timezone.utc)
        got = {v: B.collect_parity(run_batch(spark, source, v, started)["_out"]) for v in VARIANTS}
        base = got["d3"]
        verdict = {"counts": base["counts"], "orders": len(base["orders"]), "dlq": len(base["dlq"])}
        for v in VARIANTS[1:]:
            verdict[v] = {k: got[v][k] == base[k] for k in ("orders", "dlq", "counts", "latency")}
        result["parity"][str(size)] = verdict
        result["edge_rows"][str(size)] = B.base_dlq_codes(base, labels)
        if size == B.SIZES[0]:
            result["codegen"] = {v: codegen_sizes(spark, source, v, started) for v in VARIANTS}
        source.unpersist()
        print("parity", size, json.dumps(verdict, ensure_ascii=False), flush=True)
    result["parity_ok"] = all(all(v[x].values()) for v in result["parity"].values() for x in VARIANTS[1:])
    print("codegen", json.dumps(result["codegen"]), flush=True)
    if not result["parity_ok"]:
        print("PARITY MISMATCH: 측정하지 않는다", flush=True)
        if not smoke:
            RESULT.write_text(json.dumps(result, ensure_ascii=False, indent=1, default=str))
        spark.stop()
        return

    # 2. 측정: 변형당 워밍업 3회 후 30라운드(라운드마다 순서 회전, 라운드당 1회)
    records = []
    rounds = 1 if smoke else ROUNDS
    for size in B.SIZES:
        source, _ = B.make_source(spark, size, with_pretty=False)
        plan = [("warmup", v, 0) for v in VARIANTS for _ in range(1 if smoke else WARMUP)]
        for rnd in range(rounds):
            k = rnd % len(VARIANTS)
            plan += [("measure", v, rnd) for v in VARIANTS[k:] + VARIANTS[:k]]
        for n, (phase, v, rnd) in enumerate(plan):
            group = f"{size}-{phase}-{v}-{rnd}-{n}"
            spark.sparkContext.setJobGroup(group, group)
            rec = run_batch(spark, source, v, datetime.now(timezone.utc))
            rec.pop("_out")
            records.append({"size": size, "variant": v, "phase": phase, "round": rnd, "group": group, **rec})
            print(group, round(rec["total_ms"]), round(rec["classification_ms"]), rec["cache_mem_bytes"], flush=True)
        source.unpersist()
    time.sleep(2)
    B.attach_spark_metrics(records)
    attach_gc(records)
    result["iterations"] = records
    result["summary"] = summarize(records)
    print(json.dumps(result["summary"], indent=1))
    if not smoke:
        RESULT.write_text(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
