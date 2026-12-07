#!/usr/bin/env bash
# 원본 파티션 수·메시지 키를 바꿔 step.csv 지속 용량을 측정한다(PRD 02 '파티션 수와 메시지 키 측정').
# 사용: run_partition_step.sh <이름> <파티션 수> <키 필드: none|region|user_id>
# 원본 토픽을 지우고 같은 설정으로 다시 만든다. DLQ 토픽은 건드리지 않는다.
set -euo pipefail
ROOT=/home/kang/projects/log-etlm-2
NAME=${1:?name}; PARTS=${2:?partitions}; KEY=${3:?key field}
[ "$KEY" = none ] && KEY=""
OUT=$ROOT/docs/measurements/2026-12-07-partition-$NAME
mkdir -p "$OUT"
cd "$ROOT"
# .env는 셸 문법이 아니라(값에 공백) 필요한 키만 읽는다.
env_get() { grep -m1 "^$1=" .env | cut -d= -f2-; }
KAFKA_TOPIC=$(env_get KAFKA_TOPIC); CLICKHOUSE_HTTP_HOST_PORT=$(env_get CLICKHOUSE_HTTP_HOST_PORT)
CLICKHOUSE_USER=$(env_get CLICKHOUSE_USER); CLICKHOUSE_PASSWORD=$(env_get CLICKHOUSE_PASSWORD)
CS="log-etlm-2-spark-1 log-etlm-2-clickhouse-1 log-etlm-2-kafka-1"
ts() { date -u +%Y-%m-%dT%H:%M:%S.%3N; }
ch() { curl -sf "http://127.0.0.1:$CLICKHOUSE_HTTP_HOST_PORT/" -H "X-ClickHouse-User: $CLICKHOUSE_USER" -H "X-ClickHouse-Key: $CLICKHOUSE_PASSWORD" --data-binary "$1"; }
kt() { docker exec log-etlm-2-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@"; }
cg() {  # analyze_profile.py 형식: 첫 줄 시각, 이후 "이름 키 값 ..."
  echo "$(ts)"
  for c in $CS; do
    echo "$c $(docker exec $c sh -c 'cat /sys/fs/cgroup/cpu.stat; echo peak $(cat /sys/fs/cgroup/memory.peak); grep oom_kill /sys/fs/cgroup/memory.events' | tr '\n' ' ')"
  done
}

# 1. Spark를 멈추고 원본 토픽을 다시 만든다(init-topics.sh와 같은 설정, 파티션 수만 다름).
docker compose stop spark
kt --delete --if-exists --topic "$KAFKA_TOPIC"
for _ in $(seq 60); do kt --list | grep -qx "$KAFKA_TOPIC" || break; sleep 2; done
kt --create --topic "$KAFKA_TOPIC" --partitions "$PARTS" --replication-factor 1 \
  --config min.insync.replicas=1 --config message.timestamp.type=LogAppendTime \
  --config cleanup.policy=delete --config retention.ms=3600000 --config retention.bytes=8589934592 \
  --config segment.bytes=134217728 --config segment.ms=300000
kt --describe --topic "$KAFKA_TOPIC" > "$OUT/topic.txt"

# 2. 새 체크포인트·latest로 Spark를 시작하고 첫 배치 진행 행을 기다린다.
START=$(ts)
SPARK_CHECKPOINT_DIR=/opt/spark/checkpoints/partition-$NAME-20261207 SPARK_STARTING_OFFSETS=latest \
  docker compose up -d --no-deps --force-recreate spark
SPARK_RUN=""
for _ in $(seq 90); do
  SPARK_RUN=$(ch "SELECT run_id FROM ops.spark_query_progress WHERE trigger_at > parseDateTime64BestEffort('$START') ORDER BY trigger_at LIMIT 1" || true)
  [ -n "$SPARK_RUN" ] && break; sleep 2
done
[ -n "$SPARK_RUN" ] || { echo "spark did not start"; exit 1; }
echo "spark_run_id $SPARK_RUN" > "$OUT/ids.txt"

# 3. 자원 기록을 켜고 생성기 2개 프로세스로 step.csv를 보낸다.
cg > "$OUT/cg_before.txt"
docker stats --format '{{.Name}} {{.CPUPerc}}' $CS | while read -r l; do
  l=$(echo "$l" | sed 's/\x1b\[[0-9;]*[A-Za-z]//g'); [ -n "$l" ] && echo "$(ts) $l"; done > "$OUT/docker_stats.txt" &
D=$!
cd "$ROOT/apps/log_generator"
PRODUCER_WORKERS=2 PRODUCER_MAX_EVENTS=0 PRODUCER_KAFKA_KEY_FIELD="$KEY" \
  PRODUCER_LOAD_PROFILE="$ROOT/apps/log_generator/profiles/step.csv" .venv/bin/log-generator > /dev/null 2> "$OUT/gen.err" &
G=$!
(while kill -0 $G 2>/dev/null; do
  [ -r /proc/$G/stat ] && echo "$(ts) $G $(awk '{print $14, $15}' /proc/$G/stat)"; sleep 1; done) > "$OUT/gen_cpu.txt" &
set +e; wait $G; echo "generator exit $?" >> "$OUT/gen.err"; set -e
sleep 30  # 남은 배치 처리
cd "$ROOT"; cg > "$OUT/cg_after.txt"
kill $D 2>/dev/null || true

# 4. 파티션별 끝 offset과 run_id를 남긴다.
docker exec log-etlm-2-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic "$KAFKA_TOPIC" > "$OUT/end_offsets.txt"
python3 docs/measurements/spark_task_skew.py "$PARTS" > "$OUT/task_skew.json" || true  # Spark 컨테이너가 살아 있을 때 받는다
GEN=$(grep -o '"run_id": *"[0-9a-f]*"' "$OUT/gen.err" | grep -o '[0-9a-f]\{32\}' | sort -u | paste -sd,)
echo "generator_run_ids $GEN" >> "$OUT/ids.txt"
echo "done $NAME spark=$SPARK_RUN gen=$GEN"
