"""분류 구조 3가지(D3, D3+벡터화 UDF, D6)와 상한 대조군의 오프라인 벤치. Kafka와 ClickHouse를 쓰지 않는다.

foreachBatch 한 번과 같은 job 순서(분류+집계, 주문 쓰기, DLQ 쓰기, 캐시 해제)를 noop 싱크로 실행한다.
저장소 루트에서 실행한다. 컨테이너 조건은 compose.yaml의 spark 서비스와 같다(cpus 4, 3g, local[3], driver 1536m).
  docker run --rm --name log-etlm-bench-variants --network none --hostname localhost --cpus 4 -m 3g \
    -v "$PWD:/src" -w /src -e MALLOC_ARENA_MAX=2 -e PYTHONDONTWRITEBYTECODE=1 \
    -e PYTHONPATH="apps/streaming/src:apps/log_generator/src:docs/measurements:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
    --entrypoint python3 log-etlm-2-spark:latest docs/measurements/bench_classify_variants.py
입력 파일이 없으면 시드 1207 생성기로 만든다. 이벤트 시각이 생성 시각이므로 24시간이 지나면 입력을 지우고 다시 만든다.
"""

import base64
import gzip
import json
import random
import re
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from classify_variants import build_d6, fallback
from log_generator.generator import EventGenerator, serialize
from log_generator.pools import build_user_pool
from streaming import transforms as T
from streaming.batch import with_spark_columns
from streaming.monitoring import summarize_batch

SEED = 1207
SIZES = (37_500, 60_000)
VARIANTS = ("d3", "vec", "d6", "control")
WARMUP, ROUNDS, PER_ROUND = 3, 5, 3  # 측정 15회 = 5라운드 x 3회. 라운드마다 변형 순서를 한 칸씩 돌린다.
OUT_DIR = Path("docs/measurements/2026-12-08-classify-variants")
INPUT = OUT_DIR / "input-seed1207.jsonl.gz"
RESULT = OUT_DIR / "result.json"  # 컨테이너 사용자가 쓸 수 있는 디렉터리. 실행 후 상위로 옮긴다.
UI = "http://localhost:4040/api/v1/applications"


def iso(delta: timedelta) -> str:
    """현재 시각에 delta를 더한 밀리초 UTC 시각 문자열."""
    return (datetime.now(timezone.utc) + delta).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def edge_rows(gen: EventGenerator) -> list[tuple[str, bytes | None]]:
    """strict 폴백을 타는 조작 행. (라벨, value) 목록이며 value None은 실제 Kafka null이다."""
    def doc():
        return gen.order()

    rows = [("null_value", None), ("empty_value", b""), ("invalid_utf8", b"\xff\xfe")]
    rows.append(("duplicate_key", b'{"event_id":"dup",' + serialize(doc())[1:]))
    d = doc(); d["properties"]["items"][0]["quantity"] = float("nan")
    rows.append(("nan", json.dumps(d, separators=(",", ":")).encode()))
    d = doc(); d["properties"]["items"][0]["price"] = float(d["properties"]["items"][0]["price"])
    rows.append(("decimal_literal_integer", json.dumps(d, separators=(",", ":")).encode()))
    d = doc(); d["properties"]["items"][0]["quantity"] = "3"
    rows.append(("wrong_type", serialize(d)))
    d = doc(); del d["context"]["user_id"]
    rows.append(("missing_field", serialize(d)))
    d = doc(); d["event_timestamp"] = iso(-timedelta(days=2))
    rows.append(("event_time_too_old", serialize(d)))
    d = doc(); d["event_timestamp"] = iso(timedelta(hours=1))
    rows.append(("event_time_future", serialize(d)))
    d = doc(); d["unexpected"] = 1
    rows.append(("extra_field", serialize(d)))
    rows.append(("valid_order_pretty_json", json.dumps(doc(), indent=2).encode()))  # 1단 미통과 정상 주문(D6 job B)
    return rows


def generate() -> None:
    """생성기 자연 혼합(정상 85, health_check 10, 불량 5) 59,989건과 조작 행을 JSONL gzip으로 저장한다."""
    gen = EventGenerator(random.Random(SEED), build_user_pool(500))
    edges = edge_rows(EventGenerator(random.Random(SEED + 1), build_user_pool(500)))
    total = max(SIZES) - len(edges) + 1  # pretty 행을 뺀 입력도 같은 크기가 되도록 1건 더 만든다
    now_ms = lambda: int(time.time() * 1000)  # noqa: E731
    with gzip.open(INPUT, "wt") as out:
        for _ in range(total):
            event = gen.next_event()
            key = event.user_id.encode() if event.user_id else None
            out.write(json.dumps({"k": key and base64.b64encode(key).decode(),
                                  "v": base64.b64encode(event.payload).decode(), "t": now_ms(), "label": None}) + "\n")
        for label, value in edges:
            out.write(json.dumps({"k": None, "v": None if value is None else base64.b64encode(value).decode(), "t": now_ms(),
                                  "label": label}) + "\n")


def load_rows(size: int, with_pretty: bool) -> tuple[list[tuple], dict[tuple[int, int], str]]:
    """저장 입력에서 size건을 골라 섞고 Kafka 3 파티션에 연속 배치한다. 라벨은 (partition, offset)로 돌려준다."""
    lines = [json.loads(line) for line in gzip.open(INPUT, "rt")]
    edges = [r for r in lines if r["label"] and (with_pretty or r["label"] != "valid_order_pretty_json")]
    plain = [r for r in lines if not r["label"]][: size - len(edges)]
    picked = plain + edges
    random.Random(SEED + size).shuffle(picked)
    per = size // 3
    rows, labels = [], {}
    for i, r in enumerate(picked):
        p = i // per
        decode = lambda s: None if s is None else bytearray(base64.b64decode(s))  # noqa: E731
        rows.append((decode(r["k"]), decode(r["v"]), "orders", p, i - p * per,
                     datetime.fromtimestamp(r["t"] / 1000, timezone.utc), 1))
        if r["label"]:
            labels[(p, i - p * per)] = r["label"]
    return rows, labels


def make_source(spark, size: int, with_pretty: bool):
    """read_kafka 출력 컬럼과 같은 소스 DataFrame(3 파티션, 메모리 캐시)을 만든다."""
    rows, labels = load_rows(size, with_pretty)
    schema = ("key binary, value binary, topic string, partition int, offset long, timestamp timestamp, "
              "timestampType int")
    source = spark.createDataFrame(spark.sparkContext.parallelize(rows, 3), schema).cache()
    assert source.count() == size and source.rdd.getNumPartitions() == 3
    return source, labels


def noop(df) -> None:
    """JDBC나 Kafka 대신 noop 포맷으로 쓴다. 쓰기 action은 그대로 실행된다."""
    df.write.format("noop").mode("append").save()


def run_batch(source, variant: str, started: datetime) -> dict:
    """foreachBatch 한 번과 같은 순서로 실행하고 단계별 시간(ms)과 결과 객체를 돌려준다."""
    clock = time.perf_counter
    t0 = clock()
    cached, ms = [], {}
    meta = {"batch_id": 0}
    out = {}
    try:
        a = clock()
        if variant == "d6":
            passed, rest = build_d6(source, started, cached)
            counts_p, lat_p = summarize_batch(passed, started, True)
            counts_r, lat_r = summarize_batch(rest, started, True)
            counts = {k: counts_p.get(k, 0) + counts_r.get(k, 0) for k in {*counts_p, *counts_r}}
            frames = {"orders_a": (counts_p, passed), "orders_b": (counts_r, rest), "dlq": (counts_r, rest)}
            latency = {"count": lat_p["count"] + lat_r["count"],
                       "min_ms": min(x for x in (lat_p["min_ms"], lat_r["min_ms"]) if x is not None),
                       "max_ms": max(x for x in (lat_p["max_ms"], lat_r["max_ms"]) if x is not None)}
        else:
            with fallback(variant):
                classified = T.classify_batch(source, started, cached)
            counts, lat = summarize_batch(classified, started, True)
            latency = {k: lat[k] for k in ("count", "min_ms", "max_ms")}
            frames = {"orders_a": (counts, classified), "dlq": (counts, classified)}
        ms["classification_ms"] = (clock() - a) * 1000
        for name, key, builder in (
                ("orders_a", T.ORDER, lambda f: with_spark_columns(T.select_orders(f), meta, started)),
                ("orders_b", T.ORDER, lambda f: with_spark_columns(T.select_orders(f), meta, started)),
                ("dlq", T.DLQ, T.build_dlq_records)):
            if name in frames and frames[name][0].get(key):
                a = clock()
                noop(builder(frames[name][1]))
                ms[f"{name}_ms"] = (clock() - a) * 1000
        out = {"counts": counts, "latency": latency, "frames": frames}
    finally:
        for frame in cached:
            frame.unpersist()
        ms["total_ms"] = (clock() - t0) * 1000
    return {**ms, "counts": out["counts"], "_out": out}


def collect_parity(out: dict) -> dict:
    """결과 객체에서 주문 행, DLQ 레코드(탐지 시각 제외), 집계를 모아 비교 가능한 형태로 만든다."""
    orders = []
    for name in ("orders_a", "orders_b"):
        if name in out["frames"] and out["frames"][name][0].get(T.ORDER):
            orders += [tuple(r) for r in T.select_orders(out["frames"][name][1]).collect()]
    dlq = []
    counts, frame = out["frames"]["dlq"]
    if counts.get(T.DLQ):
        for row in T.build_dlq_records(frame).collect():
            value = json.loads(row["value"]); value.pop("detected_at")
            dlq.append((row["key"], json.dumps(value, sort_keys=True)))
    return {"orders": sorted(orders, key=lambda r: (r[-3], r[-2])), "dlq": sorted(dlq),
            "counts": dict(sorted(out["counts"].items())), "latency": out["latency"]}


def rest(path: str):
    """Spark UI REST 응답을 JSON으로 읽는다."""
    with urllib.request.urlopen(f"{UI}{path}", timeout=60) as resp:
        return json.load(resp)


smoke_dump = "--smoke" in sys.argv


def attach_spark_metrics(records: list[dict]) -> None:
    """작업 그룹으로 job을 찾아 job 수, 태스크 실행시간 합, SQL 노드 Python 지표를 각 기록에 붙인다."""
    app = rest("")[0]["id"]
    jobs = rest(f"/{app}/jobs")
    stages = {(s["stageId"], s["attemptId"]): s for s in rest(f"/{app}/stages?details=false")}
    sqls = rest(f"/{app}/sql?details=true&planDescription=false&offset=0&length=100000")
    by_group = {}
    for job in jobs:
        by_group.setdefault(job.get("jobGroup"), []).append(job)
    for rec in records:
        group = by_group.get(rec["group"], [])
        ids = {j["jobId"] for j in group}
        done = [s for j in group for sid in j["stageIds"] for s in [stages.get((sid, 0))] if s and s["status"] == "COMPLETE"]
        rec["jobs"] = len(group)
        rec["executor_run_ms"] = sum(s["executorRunTime"] for s in done)
        rec["executor_cpu_ms"] = sum(s["executorCpuTime"] for s in done) / 1e6
        py = {}
        for q in sqls:
            if ids & {*q["successJobIds"], *q["failedJobIds"], *q["runningJobIds"]}:
                for node in q["nodes"]:
                    for m in node["metrics"]:
                        if any(w in m["name"] for w in ("Python", "sent to", "returned from")):
                            if smoke_dump: print("METRIC", repr(m["name"]), repr(m["value"]), flush=True)
                            py[m["name"]] = py.get(m["name"], 0) + metric_value(m["value"])
        rec["python_metrics"] = py


def metric_value(text: str) -> float:
    """SQL 지표 문자열 마지막 줄의 합계 값을 읽는다. 시간은 ms로, 크기는 바이트로 바꾼다."""
    match = re.match(r"([\d,.]+)\s*([A-Za-z]*)", text.split("\n")[-1])
    scale = {"": 1, "ms": 1, "s": 1000, "m": 60000, "h": 3600000, "B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}
    return float(match.group(1).replace(",", "")) * scale[match.group(2)]


def summarize(records: list[dict]) -> dict:
    """변형과 배치 크기별 중앙값과 p95(nearest rank)를 계산한다."""
    def p95(xs):
        xs = sorted(xs)
        return xs[min(len(xs) - 1, -(-95 * len(xs) // 100) - 1)]
    table = {}
    for size in SIZES:
        for v in VARIANTS:
            rows = [r for r in records if r["size"] == size and r["variant"] == v and r["phase"] == "measure"]
            cell = {"n": len(rows), "jobs": sorted({r["jobs"] for r in rows})}
            for key in ("total_ms", "classification_ms", "orders_a_ms", "orders_b_ms", "dlq_ms",
                        "executor_run_ms", "executor_cpu_ms"):
                xs = [r[key] for r in rows if key in r]
                if xs:
                    cell[key] = {"median": round(median(xs), 1), "p95": round(p95(xs), 1), "n": len(xs)}
            names = {n for r in rows for n in r["python_metrics"]}
            cell["python_metrics_median"] = {n: round(median(r["python_metrics"].get(n, 0) for r in rows), 1)
                                              for n in sorted(names)}
            table[f"{size}/{v}"] = cell
    return table


def main() -> None:
    """입력 준비, 동등성 검증, 워밍업과 라운드 측정, Spark 지표 수집, 결과 저장 순서로 실행한다."""
    smoke = "--smoke" in sys.argv  # 동작 확인용: 반복 수를 줄이고 결과를 저장하지 않는다.
    OUT_DIR.mkdir(exist_ok=True)
    if not INPUT.exists():
        generate()
    spark = (SparkSession.builder.master("local[3]").appName("bench-classify-variants")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "3")
             .config("spark.python.sql.dataFrameDebugging.enabled", "false")
             .config("spark.driver.memory", "1536m").config("spark.ui.enabled", "true")
             .config("spark.ui.retainedJobs", "20000").config("spark.ui.retainedStages", "20000")
             .config("spark.sql.ui.retainedExecutions", "20000").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    result = {"seed": SEED, "spark": spark.version, "sizes": SIZES, "warmup": WARMUP, "rounds": ROUNDS,
              "per_round": PER_ROUND, "parity": {}, "edge_rows": {}}

    # 1. 동등성: 조작 행 포함 입력에서 D3, 벡터화, D6의 결과를 모두 비교한다.
    for size in SIZES:
        source, labels = make_source(spark, size, with_pretty=True)
        started = datetime.now(timezone.utc)
        got = {v: collect_parity(run_batch(source, v, started)["_out"]) for v in ("d3", "vec", "d6")}
        base = got["d3"]
        verdict = {"counts": base["counts"], "orders": len(base["orders"]), "dlq": len(base["dlq"])}
        for v in ("vec", "d6"):
            verdict[v] = {k: got[v][k] == base[k] for k in ("orders", "dlq", "counts", "latency")}
        result["parity"][str(size)] = verdict
        edge = {}
        for key, value in base_dlq_codes(base, labels).items():
            edge[key] = value
        result["edge_rows"][str(size)] = edge
        source.unpersist()
        print("parity", size, json.dumps(verdict, ensure_ascii=False), flush=True)
    if not all(all(v[x].values()) for v in result["parity"].values() for x in ("vec", "d6")):
        result["parity_ok"] = False
        print("PARITY MISMATCH: timings are not valid for the mismatching variant", flush=True)
    else:
        result["parity_ok"] = True

    # 2. 측정: 같은 입력에서 job 구성만 D6의 정상 미통과 주문(job B)이 없도록 pretty 행을 뺀다.
    records = []
    warm, rounds = (1, 1) if smoke else (WARMUP, ROUNDS)
    for size in SIZES:
        source, _ = make_source(spark, size, with_pretty=False)
        plan = [("warmup", v, 0) for v in VARIANTS for _ in range(warm)]
        for rnd in range(rounds):
            order = VARIANTS[rnd % 4:] + VARIANTS[:rnd % 4]
            plan += [("measure", v, rnd) for v in order for _ in range(PER_ROUND if not smoke else 1)]
        for n, (phase, v, rnd) in enumerate(plan):
            group = f"{size}-{phase}-{v}-{rnd}-{n}"
            spark.sparkContext.setJobGroup(group, group)
            rec = run_batch(source, v, datetime.now(timezone.utc))
            rec.pop("_out")
            records.append({"size": size, "variant": v, "phase": phase, "round": rnd, "group": group, **rec})
            print(group, round(rec["total_ms"]), round(rec["classification_ms"]), flush=True)
        source.unpersist()
    time.sleep(2)  # UI 이벤트 반영 대기
    attach_spark_metrics(records)
    result["iterations"] = records
    result["summary"] = summarize(records)
    print(json.dumps(result["summary"], indent=1))
    if not smoke:
        RESULT.write_text(json.dumps(result, ensure_ascii=False, indent=1, default=str))
    spark.stop()


def base_dlq_codes(base: dict, labels: dict) -> dict:
    """조작 행 라벨별 D3 판정(DLQ 오류 코드 또는 주문/제외)을 돌려준다."""
    by_key = {k: json.loads(v)["error_code"] for k, v in base["dlq"]}
    orders = {(r[-3], r[-2]) for r in base["orders"]}
    out = {}
    for (p, o), label in labels.items():
        code = by_key.get(f"orders:{p}:{o}")
        out[label] = code or ("ORDER" if (p, o) in orders else "EXCLUDED")
    return out


if __name__ == "__main__":
    main()
