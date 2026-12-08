"""Spark 이미지에서 생성기 혼합 입력으로 classify의 구간별 시간을 측정한다.

저장소 루트에서 실행한다.
  docker run --rm --network none -v "$PWD:/src:ro" -w /src \
    -e PYTHONPATH="apps/streaming/src:apps/log_generator/src:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
    -e PYTHONDONTWRITEBYTECODE=1 --entrypoint python3 log-etlm-2-spark:latest \
    docs/measurements/profile_classify.py
"""

import ast
import hashlib
import inspect
import json
import platform
import random
from collections import Counter
from importlib.metadata import version
from statistics import median
from time import perf_counter_ns

from pyspark import __version__ as spark_version

from log_generator.generator import EventGenerator, serialize
from log_generator.pools import ANOMALY_KINDS, build_user_pool
from streaming import transforms

SEED = 1
N = 40_000
ROUNDS = 5
METRICS = {
    "json.loads": "json_loads_with_hooks",
    "_fast_valid": "stage1_rs_and_date_time",
    "best_match": "stage2_strict",
    "_semantic_error": "semantic_pools_and_amount",
    "sum": "amount_calc",
    "_conversion_error": "conversion_timestamp_and_long",
    "_schema_error": "schema_error_details",
    "_result": "result_build",
}


class InstrumentCalls(ast.NodeTransformer):
    """운영 함수의 호출식을 감싸 오프라인 복사본에만 계측을 추가한다."""

    def __init__(self):
        """각 계측 지점이 소스에 존재하는지 확인할 집합을 초기화한다."""
        self.metrics = set()
        self.in_schema_error = False

    def wrap(self, node, metric):
        """원래 식을 한 번만 평가하도록 계측 호출을 만든다."""
        self.metrics.add(metric)
        return ast.copy_location(ast.parse(
            f"_measure({metric!r}, lambda: {ast.unparse(node)})", mode="eval"
        ).body, node)

    def visit_Compare(self, node):
        """소계와 할인액 및 결제액을 비교하는 두 조건을 금액 계산에 포함한다."""
        if ast.unparse(node) in {
            "props['discount_amount'] > subtotal",
            "props['total_amount'] != subtotal - props['discount_amount']",
        }:
            return self.wrap(node, "amount_calc")
        return self.generic_visit(node)

    def visit_Call(self, node):
        """지정된 호출을 지연 평가해 예외를 포함한 수행 시간을 잰다."""
        self.generic_visit(node)
        name = ast.unparse(node.func)
        if name in METRICS:
            metric = METRICS[name]
            if name == "_result" and self.in_schema_error:
                metric = "schema_result_build"
            return self.wrap(node, metric)
        return node


def main():
    """샘플을 만들고 결과 동등성과 계측 시간을 JSON으로 출력한다."""
    rng = random.Random(SEED)
    generator = EventGenerator(rng, build_user_pool(500))
    anomalies = [rng.choice(ANOMALY_KINDS) for _ in range(N * 5 // 100)]
    payloads = [serialize(generator.order()) for _ in range(N * 85 // 100)]
    payloads += [serialize(generator.health_check()) for _ in range(N * 10 // 100)]
    payloads += [generator.invalid_order(anomaly).payload for anomaly in anomalies]
    rng.shuffle(payloads)

    totals = Counter()
    counts = Counter()

    def measure(metric, call):
        """단일 구간의 경과 시간과 호출 수를 누적한다."""
        start = perf_counter_ns()
        try:
            return call()
        finally:
            totals[metric] += perf_counter_ns() - start
            counts[metric] += 1

    instrument = InstrumentCalls()
    namespace = vars(transforms).copy()
    namespace["_measure"] = measure
    for fn in (transforms.classify, transforms._semantic_error, transforms._schema_error):
        instrument.in_schema_error = fn is transforms._schema_error
        tree = instrument.visit(ast.parse(inspect.getsource(fn)))
        exec(compile(ast.fix_missing_locations(tree), "<profile_classify>", "exec"), namespace)
    assert instrument.metrics == set(METRICS.values()) | {"schema_result_build"}
    classify = namespace["classify"]

    expected = [transforms.classify(payload) for payload in payloads]
    assert Counter(row["outcome"] for row in expected) == {
        "order": N * 85 // 100, "excluded": N * 10 // 100, "dlq": N * 5 // 100,
    }
    assert all(classify(payload) == row for payload, row in zip(payloads, expected, strict=True))

    plain_ns = []
    profiled_ns = []
    component_ns = []
    component_counts = []
    for _ in range(ROUNDS):
        start = perf_counter_ns()
        for payload in payloads:
            transforms.classify(payload)
        plain_ns.append(perf_counter_ns() - start)

        totals.clear()
        counts.clear()
        start = perf_counter_ns()
        for payload in payloads:
            classify(payload)
        profiled_ns.append(perf_counter_ns() - start)

        elapsed = dict(totals)
        # 상위 호출에 포함된 하위 구간을 빼서 이중 집계를 피한다.
        elapsed["semantic_pools_and_amount"] -= elapsed["amount_calc"]
        elapsed["semantic_pools"] = elapsed.pop("semantic_pools_and_amount")
        schema_result = elapsed.pop("schema_result_build")
        elapsed["schema_error_details"] -= schema_result
        elapsed["result_build"] += schema_result
        component_ns.append(elapsed)
        component_counts.append(dict(counts))

    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.platform(),
        "versions": {"pyspark": spark_version, "jsonschema": version("jsonschema"),
                     "jsonschema-rs": version("jsonschema-rs")},
        "transforms_sha256": hashlib.sha256(inspect.getsource(transforms).encode()).hexdigest(),
        "seed": SEED,
        "user_pool_size": 500,
        "records_per_round": N,
        "rounds": ROUNDS,
        "outcome_counts": Counter(row["outcome"] for row in expected),
        "anomaly_counts": Counter(anomalies),
        "dlq_code_counts": Counter(row["error_code"] for row in expected if row["outcome"] == "dlq"),
        "result_parity_records": len(expected),
        "plain_round_ns": plain_ns,
        "profiled_round_ns": profiled_ns,
        "exclusive_component_round_ns": component_ns,
        "component_call_counts": component_counts,
        "median_plain_us_per_record": round(median(plain_ns) / N / 1000, 3),
        "median_component_us_per_record": {
            name: round(median(row[name] for row in component_ns) / N / 1000, 3)
            for name in component_ns[0]
        } | {"event_time_window": None},
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
