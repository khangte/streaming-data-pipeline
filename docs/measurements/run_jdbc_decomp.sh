#!/usr/bin/env bash
# 부하 프로파일을 보내며 배치 단계·JDBC 쓰기 분해용 원자료를 모은다(PRD 03 'JDBC 쓰기 시간 분해와 스파이크 배치 단계 시간 측정 계획').
# 사용: run_jdbc_decomp.sh <이름> <프로파일 파일> [sample]   (sample이면 jstack 샘플러를 함께 돌린다)
# 새 체크포인트와 latest로 Spark만 다시 만든다. 토픽·데이터는 지우지 않는다.
set -euo pipefail
ROOT=/home/kang/projects/log-etlm-2
NAME=${1:?name}; PROFILE=${2:?profile}; SAMPLE=${3:-}
OUT=$ROOT/docs/measurements/2026-12-07-jdbc-decomp-$NAME
mkdir -p "$OUT"; rm -f "$OUT/STOP"
cd "$ROOT"
env_get() { grep -m1 "^$1=" .env | cut -d= -f2-; }
CLICKHOUSE_HTTP_HOST_PORT=$(env_get CLICKHOUSE_HTTP_HOST_PORT); CLICKHOUSE_USER=$(env_get CLICKHOUSE_USER); CLICKHOUSE_PASSWORD=$(env_get CLICKHOUSE_PASSWORD)
CS="log-etlm-2-spark-1 log-etlm-2-clickhouse-1 log-etlm-2-kafka-1"
ts() { date -u +%Y-%m-%dT%H:%M:%S.%3N; }
ch() { curl -sf "http://127.0.0.1:$CLICKHOUSE_HTTP_HOST_PORT/" -H "X-ClickHouse-User: $CLICKHOUSE_USER" -H "X-ClickHouse-Key: $CLICKHOUSE_PASSWORD" --data-binary "$1"; }
cg() { echo "$(ts)"; for c in $CS; do echo "$c $(docker exec $c sh -c 'cat /sys/fs/cgroup/cpu.stat; echo peak $(cat /sys/fs/cgroup/memory.peak); grep oom_kill /sys/fs/cgroup/memory.events' | tr '\n' ' ')"; done; }

START=$(ts)
docker compose stop spark
SPARK_CHECKPOINT_DIR=/opt/spark/checkpoints/jdbcdecomp-$NAME-20261207 SPARK_STARTING_OFFSETS=latest \
  docker compose up -d --no-deps --force-recreate spark
SPARK_RUN=""
for _ in $(seq 90); do
  SPARK_RUN=$(ch "SELECT run_id FROM ops.spark_query_progress WHERE trigger_at > parseDateTime64BestEffort('$START') ORDER BY trigger_at LIMIT 1" || true)
  [ -n "$SPARK_RUN" ] && break; sleep 2
done
[ -n "$SPARK_RUN" ] || { echo "spark did not start"; exit 1; }
echo "spark_run_id $SPARK_RUN" > "$OUT/ids.txt"; echo "run_start $(ts)" >> "$OUT/ids.txt"

cg > "$OUT/cg_before.txt"
docker stats --format '{{.Name}} {{.CPUPerc}}' $CS | while read -r l; do
  l=$(echo "$l" | sed 's/\x1b\[[0-9;]*[A-Za-z]//g'); [ -n "$l" ] && echo "$(ts) $l"; done > "$OUT/docker_stats.txt" &
D=$!
python3 docs/measurements/collect_spark_tasks.py "$OUT" 20 2> "$OUT/collector.err" &
C=$!
if [ -n "$SAMPLE" ]; then
  docker exec -d log-etlm-2-spark-1 sh -c 'rm -f /tmp/js.txt; while [ ! -f /tmp/js.stop ]; do echo "=== $(date -u +%H:%M:%S.%3N)" >> /tmp/js.txt; jstack 1 >> /tmp/js.txt 2>&1; done'
  docker exec log-etlm-2-spark-1 rm -f /tmp/js.stop
fi
cd "$ROOT/apps/log_generator"
case "$PROFILE" in /*) P=$PROFILE ;; *) P=$ROOT/apps/log_generator/profiles/$PROFILE ;; esac
echo "gen_start $(ts)" >> "$OUT/ids.txt"
PRODUCER_WORKERS=2 PRODUCER_MAX_EVENTS=0 PRODUCER_LOAD_PROFILE="$P" .venv/bin/log-generator > /dev/null 2> "$OUT/gen.err" &
G=$!
set +e; wait $G; echo "generator exit $?" >> "$OUT/gen.err"; set -e
echo "gen_end $(ts)" >> "$OUT/ids.txt"
sleep 30
cd "$ROOT"; cg > "$OUT/cg_after.txt"
if [ -n "$SAMPLE" ]; then
  docker exec log-etlm-2-spark-1 touch /tmp/js.stop; sleep 3
  docker cp log-etlm-2-spark-1:/tmp/js.txt "$OUT/jstack.txt"
fi
touch "$OUT/STOP"; wait $C || true
kill $D 2>/dev/null || true
GEN=$(grep -o '"run_id": *"[0-9a-f]*"' "$OUT/gen.err" | grep -o '[0-9a-f]\{32\}' | sort -u | paste -sd,)
echo "generator_run_ids $GEN" >> "$OUT/ids.txt"
ch "SYSTEM FLUSH LOGS" || true
echo "done $NAME spark=$SPARK_RUN gen=$GEN"
