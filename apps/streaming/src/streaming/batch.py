"""Driver에서 마이크로배치의 분류·출력·캐시 해제와 실패 계측을 제어한다."""

import json
import logging
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.config import Config
from streaming.monitoring import summarize_batch
from streaming.ops_metrics import BATCH_ATTEMPTS_TABLE, batch_attempt_row, insert_rows
from streaming.sinks import write_dlq, write_orders
from streaming.transforms import DLQ, EXCLUDED, ORDER, build_dlq_records, classify_batch, select_orders

log = logging.getLogger("streaming")


def with_spark_columns(orders: DataFrame, metrics: dict, callback_started_at: datetime) -> DataFrame:
    """ClickHouse 추적 컬럼(쿼리·실행·배치 ID, 콜백 진입 시각)을 붙인다. 같은 배치의 운영 지표 행과 같은 값이다."""
    return orders.select(
        "*",
        F.lit(metrics.get("query_id", "")).alias("spark_query_id"),
        F.lit(metrics.get("run_id", "")).alias("spark_run_id"),
        F.lit(metrics["batch_id"]).cast("long").alias("spark_batch_id"),
        F.lit(callback_started_at).alias("spark_processed_at"))


def process_batch(batch: DataFrame, batch_id: int, config: Config, query_context: dict | None = None) -> None:
    """변환 → 저장 순서를 제어하고 분류·출력 action을 계측한다. 실패한 시도도 로그에 남기고 예외는 쿼리에 전달한다."""
    callback_started_at = datetime.now(timezone.utc)
    callback_clock = time.perf_counter()
    metrics = {**(query_context or {}), "batch_id": batch_id,
               "callback_started_at": callback_started_at.isoformat(timespec="milliseconds"),
               "status": "failed", "failed_stage": None,
               "classification_and_metrics_action_ms": None,
               "orders_write_action_ms": None, "dlq_write_action_ms": None,
               "kafka_to_callback_start_ms": None}
    cached = []
    counts = {}
    stage = "classification_and_metrics_action"
    try:
        action_clock = time.perf_counter()
        try:
            # 혼합 검증의 파싱 결과와 1단 미통과 행의 UDF 결과를 캐시한다(PRD 03 '분류 단계 혼합 검증 설계').
            # 첫 집계 action이 두 캐시를 채우므로 이 구간에 파싱, 1단 판정, UDF 실행이 모두 들어간다.
            classified = classify_batch(batch, callback_started_at, cached)
            counts, latency = summarize_batch(classified, callback_started_at, config.latency_metrics_enabled)
            metrics["kafka_to_callback_start_ms"] = latency
        finally:
            metrics["classification_and_metrics_action_ms"] = (time.perf_counter() - action_clock) * 1000
        for outcome, writer, frame_builder, stage in (
            (ORDER, write_orders,
             # 배치 내 event_id 중복 제거는 하지 않는다. 중복은 ClickHouse ReplacingMergeTree·FINAL이 처리한다(PRD 03 D1).
             lambda frame: with_spark_columns(select_orders(frame), metrics, callback_started_at),
             "orders_write_action"),
            (DLQ, write_dlq, build_dlq_records, "dlq_write_action"),
        ):
            if counts.get(outcome):
                action_clock = time.perf_counter()
                try:
                    writer(frame_builder(classified), config)
                finally:
                    metrics[f"{stage}_ms"] = (time.perf_counter() - action_clock) * 1000
        log.info("batch %s", json.dumps({"batch_id": batch_id, "input": sum(counts.values()),
                                          "order": counts.get(ORDER, 0), "excluded": counts.get(EXCLUDED, 0),
                                          "dlq": counts.get(DLQ, 0)}))
        metrics["status"] = "succeeded"
    except Exception:
        metrics["failed_stage"] = stage
        raise
    finally:
        try:
            for frame in cached:
                frame.unpersist()
        except Exception:
            metrics["status"] = "failed"
            metrics["failed_stage"] = "cache_cleanup"
            raise
        finally:
            metrics["callback_total_ms"] = (time.perf_counter() - callback_clock) * 1000
            log.info("latency %s", json.dumps(metrics, allow_nan=False))
            # 실패한 시도도 기록한다. insert_rows는 예외를 올리지 않으므로 원래 배치 예외를 가리지 않는다.
            insert_rows(config, BATCH_ATTEMPTS_TABLE, [batch_attempt_row(metrics, counts)])
