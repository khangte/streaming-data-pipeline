#!/bin/bash
cd /home/kang/projects/log-etlm-2-diagram3
docker run --rm --name log-etlm-bench-variants --network none --hostname localhost --cpus 4 -m 3g \
  -v "$PWD:/src" -w /src -e HOME=/tmp -e SPARK_SUBMIT_OPTS=-Duser.home=/tmp -e JAVA_TOOL_OPTIONS=-Duser.home=/tmp -e MALLOC_ARENA_MAX=2 -e PYTHONDONTWRITEBYTECODE=1 \
  -e PYTHONPATH="apps/streaming/src:apps/log_generator/src:docs/measurements:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" \
  --entrypoint python3 log-etlm-2-spark:latest docs/measurements/bench_classify_variants.py "$@"
