"""혼합 검증 1단 조건식의 구성요소별 비용과 캐시 읽기 비용을 배치 Spark로 분해한다.

스트리밍 쿼리와 체크포인트를 쓰지 않는다. 저장소 루트에서 실행한다.
  docker run --rm --network none --hostname localhost --cpus 3 -m 3g -v "$PWD:/src:ro" -w /src \
    -e PYTHONPATH="apps/streaming/src:apps/log_generator/src:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
    -e PYTHONDONTWRITEBYTECODE=1 --entrypoint python3 log-etlm-2-spark:latest \
    docs/measurements/bench_hybrid_stage1.py
"""

import functools
import json
import operator
import random
import time
from datetime import datetime, timezone
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from log_generator.generator import EventGenerator, serialize
from log_generator.pools import ANOMALY_KINDS, LOCATIONS, PRODUCTS, build_user_pool
from streaming import transforms as T

SEED, N, PARTITIONS, ROUNDS = 1207, 60_000, 3, 5


def payloads():
    """스파이크 평가 배치 규모의 생성기 혼합 입력(정상 85%, 제외 10%, 불량 5%)."""
    rng = random.Random(SEED)
    gen = EventGenerator(rng, build_user_pool(500))
    rows = [serialize(gen.order()) for _ in range(N * 85 // 100)]
    rows += [serialize(gen.health_check()) for _ in range(N * 10 // 100)]
    rows += [gen.invalid_order(rng.choice(ANOMALY_KINDS)).payload for _ in range(N * 5 // 100)]
    rng.shuffle(rows)
    return rows


def timed(df, expr):
    """식 값을 모든 행에서 계산하는 action의 벽시계 시간 중앙값(ms)과 결과."""
    # 같은 DataFrame을 다시 collect하면 셔플 map 단계를 재사용하므로 매 회 새 DataFrame을 만든다.
    query = lambda: df.select(expr.alias("x")).agg(F.count_if(F.col("x")).alias("n"))  # noqa: E731
    query().collect()  # 코드 생성과 Python 워커 기동을 측정에서 뺀다.
    walls = []
    for _ in range(ROUNDS):
        start = time.perf_counter()
        n = query().collect()[0]["n"]
        walls.append((time.perf_counter() - start) * 1000)
    return {"median_ms": round(median(walls), 1), "min_ms": round(min(walls), 1), "true_rows": n}


def main():
    spark = (SparkSession.builder.master(f"local[{PARTITIONS}]").appName("bench-hybrid-stage1")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "3")
             .config("spark.ui.enabled", "false").config("spark.driver.memory", "2g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    source = spark.createDataFrame([(bytearray(p),) for p in payloads()], "value binary")
    source = source.repartition(PARTITIONS).cache()
    source.count()

    raw = F.col("value")
    text = raw.cast("string")
    event = F.from_json(text, T.ORDER_EVENT_SCHEMA)
    parsed = source.select(raw.alias("raw_value"), event.alias("event")).cache()
    parsed.count()
    e, r = F.col("event"), F.col("raw_value")
    item = T._leaf(e, ("properties", "items", 0))
    network = e["context"]["network"]
    product_fields = ("product_id", "product_name", "category", "price")
    location_fields = ("country", "region", "city")
    product_pool = T._pool_struct({n: item[n] for n in product_fields}).isin(*(
        T._pool_struct({"product_id": F.lit(p.product_id), "product_name": F.lit(p.product_name),
                        "category": F.lit(p.category), "price": F.lit(p.price).cast("long")}) for p in PRODUCTS))
    location_pool = T._pool_struct({n: network[n] for n in location_fields}).isin(*(
        T._pool_struct({n: F.lit(getattr(loc, n)) for n in location_fields}) for loc in LOCATIONS))
    contract = functools.reduce(operator.and_, T._contract_conditions(
        T.VALIDATORS[("order_completed", "1.0.0")].schema, e))
    regexes = [c for c in T._contract_conditions(T.VALIDATORS[("order_completed", "1.0.0")].schema, e)
               if "rlike" in str(c).lower()]
    assert regexes
    regex_only = functools.reduce(operator.and_, regexes)
    roundtrip = F.to_json(e).cast("binary") == r

    # 소스 캐시(Kafka 원문 위치)에서 읽는 변형: 실제 1단 job과 같은 위치다.
    on_source = {
        "scan_only": F.length(raw) > 0,
        "from_json_hash": F.hash(event) != 0,
        "from_json_to_json_roundtrip": F.to_json(event).cast("binary") == raw,
        "spark_fast_valid_full": T.spark_fast_valid(raw, event),
        "classify_udf_all_rows": T.classify_udf(raw)["outcome"] == T.ORDER,
    }
    # 파싱 결과 캐시에서 읽는 변형: from_json 비용을 빼고 조건식만 본다.
    on_parsed = {
        "cached_event_scan_hash": F.hash(e) != 0,
        "cached_event_name_only": e["event_name"] == "health_check",
        "roundtrip_only": roundtrip,
        "utf8_and_backslash": F.is_valid_utf8(r.cast("string")) & ~r.cast("string").contains("\\"),
        "contract_conditions_all": contract,
        "contract_regex_only": regex_only,
        "product_pool_isin": product_pool,
        "location_pool_isin": location_pool,
        "fast_timestamp": T._fast_timestamp(e["event_timestamp"]),
        "spark_fast_valid_on_parsed": T.spark_fast_valid(r, e),
    }
    # 기존 경로 캐시 형태(원문과 판정 결과)의 읽기 비용 대조.
    old = source.select(raw.alias("raw_value"), T.classify_udf(raw).alias("result")).cache()
    old.count()
    window_now = datetime.now(timezone.utc)
    on_old = {
        "old_cache_outcome_only": F.col("result")["outcome"] == T.DLQ,
        "old_cache_event_time_window": T._event_time_window(F.col("result"), F.col("raw_value"), window_now)["outcome"] == T.DLQ,
    }
    hybrid_fast = parsed.withColumn("fast", T.spark_fast_valid(r, e)).cache()
    hybrid_fast.count()
    on_hybrid = {
        "hybrid_cache_fast_result_window": F.col("fast") & (T._event_time_window(
            T._fast_result(F.col("event")), F.col("raw_value"), window_now)["outcome"] == T.DLQ),
        # 단일 DataFrame 대안: 1단 통과 행은 null을 넘겨 Python에서 json.loads를 건너뛴다(행 전송은 남음).
        "udf_null_for_fast_rows": T.classify_udf(
            F.when(F.col("fast"), F.lit(None).cast("binary")).otherwise(F.col("raw_value")))["outcome"] == T.DLQ,
        "udf_only_slow_rows_filtered": ~F.col("fast") & (T.classify_udf(F.col("raw_value"))["outcome"] == T.DLQ),
    }
    # 판정 결과 구조체를 미리 계산해 캐시하면 이후 job이 event 구조체를 읽지 않는다.
    precomputed = hybrid_fast.select("raw_value", "fast", T._fast_result(F.col("event")).alias("fr")).cache()
    precomputed.count()
    on_precomputed = {
        "precomputed_result_window": F.col("fast") & (T._event_time_window(
            F.col("fr"), F.col("raw_value"), window_now)["outcome"] == T.DLQ),
    }
    result = {"seed": SEED, "rows": N, "partitions": PARTITIONS, "rounds": ROUNDS,
              "spark": spark.version, "results": {}}
    for frame, exprs in ((source, on_source), (parsed, on_parsed), (old, on_old), (hybrid_fast, on_hybrid),
                         (precomputed, on_precomputed)):
        for name, expr in exprs.items():
            result["results"][name] = timed(frame, expr)
            print(name, result["results"][name], flush=True)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
