#!/usr/bin/env bash
# HEAD worktree와 현재 작업 트리를 번갈아 마운트하고 동일 부하 및 실행 지표를 저장한다.
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"
MEASURE="$ROOT/docs/measurements"
OUT="$MEASURE/2026-12-07-hybrid-ab"
A=$(realpath "${1:?HEAD worktree}")
OVERRIDE=$(mktemp)
cleanup() {
    docker compose stop spark
    rm -f "$OVERRIDE"
}
trap cleanup EXIT
cat > "$OVERRIDE" <<'YAML'
services:
  spark:
    volumes:
      - ${AB_SOURCE:?}/apps/streaming:/opt/app/apps/streaming:ro
      - ${AB_SOURCE:?}/apps/log_generator/src:/opt/app/apps/log_generator/src:ro
      - ${AB_SOURCE:?}/contracts:/opt/app/contracts:ro
YAML
[[ "$(git -C "$A" rev-parse HEAD)" == "$(git rev-parse HEAD)" && "$A" != "$ROOT" ]]
[[ -z "$(git -C "$A" status --porcelain)" ]]
env_get() { grep -m1 "^$1=" .env | cut -d= -f2-; }
ch() {
    curl -sf "http://127.0.0.1:$(env_get CLICKHOUSE_HTTP_HOST_PORT)/"         -H "X-ClickHouse-User: $(env_get CLICKHOUSE_USER)"         -H "X-ClickHouse-Key: $(env_get CLICKHOUSE_PASSWORD)" --data-binary "$1"
}
ts() { date -u +%Y-%m-%dT%H:%M:%S.%3N; }
host() {
    ts
    uptime
    free -b
    vmstat 1 3
    printf '\n프로세스 CPU 및 메모리 상위\n'
    ps -e -o pid,comm,pcpu,pmem,rss --sort=-pcpu | head -21 || true
    printf '\n컨테이너 상태\n'
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.BlockIO}}'
    cat /proc/pressure/{cpu,memory,io}
}
cg() {
    ts
    for c in log-etlm-2-{spark,clickhouse,kafka}-1; do
        echo "$c"
        docker exec "$c" sh -c 'cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.events'
    done
}
fingerprint() {
    git -C "$AB_SOURCE" rev-parse HEAD
    for f in apps/streaming/src/streaming/{main,batch,transforms,sinks}.py apps/log_generator/profiles/spike.csv; do
        (cd "$AB_SOURCE" && sha256sum "$f")
    done
}
for run in "${@:2}"; do
    case "$run" in A*) export AB_SOURCE="$A";; B*) export AB_SOURCE="$ROOT";; *) exit 2;; esac
    dir="$OUT/$run"
    mkdir "$dir"
    if [[ -n "$(docker ps --filter label=com.docker.compose.service=spark -q)" ]]; then
        echo "Spark 실행 중. 실행을 시작하지 않음" >&2
        exit 1
    fi
    host > "$dir/host_before.txt"
    fingerprint > "$dir/code.txt"
    start=$(ts)
    checkpoint="/opt/spark/checkpoints/hybrid-ab-$run-$(date +%s%N)"
    printf '%s\n' "$checkpoint" > "$dir/checkpoint.txt"
    SPARK_CHECKPOINT_DIR="$checkpoint" SPARK_STARTING_OFFSETS=latest         docker compose -f compose.yaml -f "$OVERRIDE" up -d --no-deps --force-recreate spark
    docker inspect log-etlm-2-spark-1 --format '{{.Image}} {{json .Mounts}} {{json .Args}}' > "$dir/container.txt"
    spark_run=""
    for _ in $(seq 90); do
        spark_run=$(ch "SELECT run_id FROM ops.spark_query_progress WHERE trigger_at > parseDateTime64BestEffort('$start') ORDER BY trigger_at LIMIT 1" || true)
        [[ -n "$spark_run" ]] && break
        sleep 2
    done
    [[ -n "$spark_run" ]]
    printf 'spark_run_id %s\nrun_start %s\n' "$spark_run" "$(ts)" > "$dir/ids.txt"
    cg > "$dir/cg_before.txt"
    python3 "$MEASURE/collect_spark_tasks.py" "$dir" 20 2> "$dir/collector.err" &
    tasks=$!
    python3 "$MEASURE/collect_hybrid_ui.py" "$dir" 2> "$dir/ui.err" &
    ui=$!
    (
        docker stats log-etlm-2-{spark,clickhouse,kafka}-1 --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' |
            while IFS= read -r row; do printf '%s %s\n' "$(ts)" "$row"; done
    ) > "$dir/docker_stats.txt" &
    stats=$!
    printf 'gen_start %s\n' "$(ts)" >> "$dir/ids.txt"
    result=0
    (
        cd apps/log_generator
        PRODUCER_WORKERS=2 PRODUCER_SEED=1207 PRODUCER_MAX_EVENTS=0 \
            PRODUCER_LOAD_PROFILE="$ROOT/apps/log_generator/profiles/spike.csv" .venv/bin/log-generator
    ) > /dev/null 2> "$dir/gen.err" || result=$?
    printf 'gen_end %s\n' "$(ts)" >> "$dir/ids.txt"
    printf '%s\n' "$result" > "$dir/generator.exit"
    sleep 30
    cg > "$dir/cg_after.txt"
    touch "$dir/STOP"
    wait "$ui"
    wait "$tasks"
    kill "$stats" 2>/dev/null || true
    ch "SYSTEM FLUSH LOGS" || true
    docker compose logs --no-color --tail 180 spark > "$dir/spark.log" 2>&1
    docker compose stop spark
    printf '%s %s %s\n' "$run" "$spark_run" "$result"
    [[ "$result" == 0 ]]
done
