"""분류 구조 3가지 오프라인 벤치용 변형 구현(벤치 전용, 운영 코드는 바꾸지 않는다).

D3 변형은 transforms.classify_batch를 그대로 쓰되 폴백 UDF만 바꿔 끼운다. D6은 갈래별로 따로 쓰는 구조를 만든다.
"""

import contextlib
from datetime import datetime

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming import transforms as T
from streaming.schemas import CLASSIFICATION_SCHEMA, ORDER_EVENT_SCHEMA


@F.pandas_udf(CLASSIFICATION_SCHEMA)
def classify_fallback_vec(value: pd.Series, fast: pd.Series) -> pd.DataFrame:
    """벡터화 폴백. 1단 통과 행은 건너뛰고 미통과 행만 classify를 호출한다. 실제 null 원문도 classify가 판정한다."""
    names = CLASSIFICATION_SCHEMA.fieldNames()
    columns = {name: [None] * len(value) for name in names}
    skip = fast.to_numpy(dtype=bool)
    for i, (raw, passed) in enumerate(zip(value, skip)):
        if not passed:
            for name, item in T.classify(raw).items():
                columns[name][i] = item
    return pd.DataFrame(columns)


def classify_fallback_const(value, fast):
    """상한 대조군용. Python 없이 미통과 행에 고정 DLQ 결과를 낸다(후보 아님, 결과는 정확하지 않다)."""
    values = {"outcome": F.lit(T.DLQ), "error_code": F.lit("CONTROL")}
    return F.struct(*(values.get(n, F.lit(None).cast("string")).alias(n) for n in CLASSIFICATION_SCHEMA.fieldNames()))


@contextlib.contextmanager
def fallback(variant: str):
    """classify_batch가 쓰는 폴백을 변형에 맞게 잠시 바꾼다. d3는 운영 그대로다."""
    original = T.classify_fallback_udf
    T.classify_fallback_udf = {"d3": original, "vec": classify_fallback_vec, "control": classify_fallback_const}[variant]
    try:
        yield
    finally:
        T.classify_fallback_udf = original


def build_d6(source: DataFrame, started: datetime, cached: list) -> tuple[DataFrame, DataFrame]:
    """D6 구조. 1단 결과를 캐시하고 통과 갈래(Python 없음)와 미통과 갈래(classify UDF, 2차 캐시)를 만든다.

    통과는 1단 판정을 통과하고 이벤트 시각이 허용 범위 안인 행이다. 범위 밖 행은 미통과로 보내
    classify 후 같은 시각 규칙으로 DLQ가 된다. 두 갈래는 classify_batch와 같은 컬럼 구성이다.
    """
    parsed = source.select(
        F.col("value").alias("raw_value"), F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.when(F.col("timestampType") == T.LOG_APPEND_TIME, F.col("timestamp"))
        .otherwise(F.raise_error(F.lit("timestampType is not LogAppendTime"))).alias("kafka_append_timestamp"),
        F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA).alias("event"))
    fast = T.spark_fast_valid(F.col("raw_value"), F.col("event"))
    fast_result = T._event_time_window(T._fast_result(F.col("event")), F.col("raw_value"), started)
    parsed = parsed.withColumn("result", fast_result).withColumn(
        "passed", fast & (F.col("result.outcome") != T.DLQ)).persist()
    cached.append(parsed)
    columns = ("raw_value", *T.KAFKA_COLUMNS)
    passed = parsed.filter(F.col("passed")).select(*columns, "result", "event")
    rest = parsed.filter(~F.col("passed")).select(*columns)
    rest = rest.select(*columns, T.classify_udf(F.col("raw_value")).alias("result"),
                       F.lit(None).cast(ORDER_EVENT_SCHEMA).alias("event"))
    rest = rest.withColumn("result", T._event_time_window(F.col("result"), F.col("raw_value"), started)).persist()
    cached.append(rest)
    return passed, rest


def _event_time_window_v3(result, raw_value, event, callback_started_at: datetime):
    """V3 변형. _event_time_window와 같되 시각 텍스트를 1단 통과 행에서는 event 필드로 얻어 원문 재파싱을 피한다."""
    lower, upper = callback_started_at - T.EVENT_TIME_MAX_AGE, callback_started_at + T.EVENT_TIME_MAX_AHEAD
    text = F.when(event.isNotNull(), event["event_timestamp"]).otherwise(
        F.get_json_object(raw_value.cast("string"), "$.event_timestamp"))
    event_time = F.try_to_timestamp(text, F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX"))
    lower_ts, upper_ts = (F.timestamp_micros(F.lit((t - T._EPOCH) // T.timedelta(microseconds=1))) for t in (lower, upper))
    out_of_range = (result["outcome"] == T.ORDER) & ~event_time.between(lower_ts, upper_ts)
    window = f"[{lower.isoformat(timespec='milliseconds')}, {upper.isoformat(timespec='milliseconds')}]"
    rejected = F.struct(
        F.lit(T.DLQ).alias("outcome"), result["event_name"].alias("event_name"),
        result["schema_version"].alias("schema_version"), F.lit("semantic").alias("error_stage"),
        F.lit("SEMANTIC_TIMESTAMP_OUT_OF_RANGE").alias("error_code"), F.lit("event_timestamp").alias("error_path"),
        F.concat(F.lit("event_timestamp "), text, F.lit(f" is outside {window}")).alias("error_message"))
    return F.when(out_of_range, rejected).otherwise(result)


def classify_batch_variant(source: DataFrame, started: datetime, cached: list | None, shrink_raw: bool, reparse_free: bool):
    """classify_batch 복제 변형. shrink_raw는 V2(캐시 원문 축소), reparse_free는 V3(이벤트 시각 재파싱 제거)이다."""
    parsed = source.select(
        F.col("value").alias("raw_value"), F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.when(F.col("timestampType") == T.LOG_APPEND_TIME, F.col("timestamp"))
        .otherwise(F.raise_error(F.format_string(
            "Kafka timestampType %s is not LogAppendTime at %s:%s:%s",
            F.col("timestampType"), F.col("topic"), F.col("partition"), F.col("offset"))))
        .alias("kafka_append_timestamp"),
        F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA).alias("event"))
    parsed = parsed.withColumn("fast", T.spark_fast_valid(F.col("raw_value"), F.col("event")))
    fb = T.classify_fallback_udf(
        F.when(F.col("fast"), F.lit(None).cast("binary")).otherwise(F.col("raw_value")), F.col("fast"))
    classified = parsed.select(
        "raw_value", *T.KAFKA_COLUMNS,
        F.when(F.col("fast"), T._fast_result(F.col("event"))).otherwise(fb).alias("result"),
        F.when(F.col("fast"), F.col("event")).otherwise(F.lit(None).cast(ORDER_EVENT_SCHEMA)).alias("event"))
    if reparse_free:
        result = _event_time_window_v3(F.col("result"), F.col("raw_value"), F.col("event"), started)
    else:
        result = T._event_time_window(F.col("result"), F.col("raw_value"), started)
    classified = classified.withColumn("result", result)
    if shrink_raw:
        # 1단 통과(event 있음)이면서 최종 DLQ가 아닌 행만 원문을 비운다. 시각 범위 밖 DLQ 행은 원문 유지.
        classified = classified.withColumn("raw_value", F.when(
            F.col("event").isNotNull() & (F.col("result.outcome") != T.DLQ),
            F.lit(None).cast("binary")).otherwise(F.col("raw_value")))
    if cached is not None:
        classified = classified.persist()
        cached.append(classified)
    return classified
