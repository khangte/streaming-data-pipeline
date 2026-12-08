"""(run_diagram3_profile.py 복사본, 출력 이름과 memory.peak 수집만 다르다) 별도 토픽과 컨테이너로 다이어그램 3의 프로파일을 측정한다. 사용: run_diagram3_profile.py <이름> <프로파일 csv 이름>. 태스크 지표와 초당 docker stats도 저장한다."""
import sys
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MAIN = Path('/home/kang/projects/log-etlm-2')
TAG, PROFILE = sys.argv[1], sys.argv[2]
OUT = ROOT / f'docs/measurements/2026-12-08-{TAG}'
SOURCE = f'raw.diagram3.{TAG.replace("-", ".")}.20261208'
DLQ = f'dlq.diagram3.{TAG.replace("-", ".")}.20261208'
NAME = f'log-etlm-diagram3-{TAG}'


def cmd(*args, **kw):
    """명령을 실행하고 출력을 반환한다."""
    return subprocess.run(args, check=True, text=True, capture_output=True, **kw).stdout.strip()


def now():
    """현재 UTC 시각을 반환한다."""
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def query(sql):
    """운영 지표를 읽는다."""
    env = dict(re.findall(r'^([A-Z_]+)=(.*)$', (MAIN / '.env').read_text(), re.M))
    req = urllib.request.Request(f"http://127.0.0.1:{env['CLICKHOUSE_HTTP_HOST_PORT']}/?default_format=JSONEachRow", data=sql.encode(), headers={'X-ClickHouse-User': env['CLICKHOUSE_USER'], 'X-ClickHouse-Key': env['CLICKHOUSE_PASSWORD']})
    with urllib.request.urlopen(req, timeout=30) as response:
        return [json.loads(row) for row in response.read().decode().splitlines()]


def offsets():
    """별도 원본과 DLQ 토픽의 최신 오프셋을 조회한다."""
    return {topic: cmd('docker', 'exec', 'log-etlm-2-kafka-1', '/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'localhost:9092', '--topic', topic, '--time', '-1').splitlines() for topic in (SOURCE, DLQ)}


def main():
    """독립 실행을 시작하고 결과와 원자료를 보존한다."""
    OUT.mkdir(exist_ok=False)
    result = {'status': 'starting', 'started_at': now(), 'source_topic': SOURCE, 'dlq_topic': DLQ, 'profile': PROFILE, 'workers': 2, 'seed': 1207, 'starting_offsets': 'latest', 'jdbc_num_partitions': 3}
    def save():
        """현재 진행 상황을 원자료에 기록한다."""
        (OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    save()
    active = cmd('docker', 'ps', '--format', '{{.Names}}').splitlines()
    if any('spark' in name.lower() for name in active):
        result.update(status='aborted', reason='다른 Spark 컨테이너가 실행 중'); save(); return
    spec = json.loads(cmd('docker', 'inspect', 'log-etlm-2-spark-1'))[0]
    env = dict(v.split('=', 1) for v in spec['Config']['Env'])
    env.update(KAFKA_TOPIC=SOURCE, KAFKA_DLQ_TOPIC=DLQ, SPARK_STARTING_OFFSETS='latest', SPARK_CHECKPOINT_DIR=f'/tmp/diagram3-{TAG}-checkpoint', SPARK_JDBC_NUM_PARTITIONS='3')
    try:
        for topic, partitions in ((SOURCE, '3'), (DLQ, '1')):
            cmd('docker', 'exec', 'log-etlm-2-kafka-1', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', '--create', '--topic', topic, '--partitions', partitions, '--replication-factor', '1', '--config', 'message.timestamp.type=LogAppendTime', '--config', 'retention.ms=3600000', '--config', 'segment.ms=300000', '--config', 'segment.bytes=134217728', '--config', 'retention.bytes=8589934592')
        result['offsets_before'] = offsets()
        result['host_before'] = {'uptime': Path('/proc/uptime').read_text().strip(), 'loadavg': Path('/proc/loadavg').read_text().strip(), 'memory': Path('/proc/meminfo').read_text().splitlines()[:5]}
        result['source_sha256'] = cmd('sha256sum', str(ROOT / 'apps/streaming/src/streaming/transforms.py'))
        save()
        with tempfile.NamedTemporaryFile(mode='w', prefix='diagram3-env-', delete=False) as f:
            f.write(''.join(f'{k}={v}\n' for k, v in env.items())); envfile = f.name
        try:
            cmd('docker', 'run', '-d', '--name', NAME, '--network', spec['HostConfig']['NetworkMode'], '--cpus', '4', '--memory', '3g', '--env-file', envfile, '-p', '127.0.0.1:4041:4040', '-v', f'{ROOT}/apps/streaming:/opt/app/apps/streaming:ro', '-v', f'{ROOT}/apps/log_generator/src:/opt/app/apps/log_generator/src:ro', '-v', f'{ROOT}/contracts:/opt/app/contracts:ro', spec['Image'], *spec['Args'])
        finally:
            os.unlink(envfile)
        start = now(); run_id = None
        for _ in range(100):
            rows = query(f"SELECT run_id FROM ops.spark_query_progress WHERE trigger_at > parseDateTime64BestEffort('{start}') ORDER BY trigger_at LIMIT 1")
            if rows: run_id = rows[0]['run_id']; break
            if cmd('docker', 'inspect', '-f', '{{.State.Running}}', NAME) != 'true': break
            time.sleep(2)
        if not run_id: raise RuntimeError('Spark 진행 지표를 찾지 못함')
        result.update(spark_run_id=run_id, gen_start=now(), status='running'); save()
        gen_env = dict(os.environ, PRODUCER_WORKERS='2', PRODUCER_SEED='1207', PRODUCER_MAX_EVENTS='0', PRODUCER_KAFKA_TOPIC=SOURCE, PRODUCER_LOAD_PROFILE=str(ROOT / 'apps/log_generator/profiles' / PROFILE))
        here = Path(__file__).resolve().parent
        ui_env = dict(os.environ, SPARK_UI_PORT='4041')
        collectors = [subprocess.Popen(['python3', str(here / name), str(OUT)] + extra, env=ui_env, cwd=here, stderr=(OUT / f'{name}.err').open('w')) for name, extra in (('collect_spark_tasks.py', ['20']), ('collect_hybrid_ui.py', []))]
        stats = subprocess.Popen(['bash', '-c', f"docker stats {NAME} log-etlm-2-clickhouse-1 log-etlm-2-kafka-1 --format '{{{{.Name}}}} {{{{.CPUPerc}}}} {{{{.MemUsage}}}}' | while IFS= read -r row; do printf '%s %s\\n' \"$(date -u +%Y-%m-%dT%H:%M:%S.%3N)\" \"$row\"; done"], stdout=(OUT / 'docker_stats.txt').open('w'), stderr=subprocess.DEVNULL, start_new_session=True)
        with (OUT / 'gen.err').open('w') as err:
            generator = subprocess.run([str(MAIN / 'apps/log_generator/.venv/bin/log-generator')], cwd=MAIN / 'apps/log_generator', env=gen_env, stdout=subprocess.DEVNULL, stderr=err)
        result.update(gen_end=now(), generator_exit=generator.returncode, status='draining'); save()
        time.sleep(30)
        (OUT / 'STOP').touch()
        for c in collectors: c.wait(timeout=120)
        os.killpg(stats.pid, 15)
        result['memory_peak'] = cmd('docker', 'exec', NAME, 'cat', '/sys/fs/cgroup/memory.peak')
        result['offsets_after'] = offsets()
        result['progress'] = query(f"SELECT p.batch_id,p.trigger_at,p.trigger_execution_ms AS trigger,p.num_input_rows AS input,p.end_offsets,p.latest_offsets,a.classification_ms AS classify,a.orders_write_ms AS jdbc,a.dlq_write_ms AS dlq,a.input_rows,a.order_rows,a.excluded_rows,a.dlq_rows FROM ops.spark_query_progress p INNER JOIN ops.spark_batch_attempts a ON a.run_id=p.run_id AND a.batch_id=p.batch_id WHERE p.run_id='{run_id}' AND a.status='succeeded' ORDER BY p.batch_id")
        result['failed_attempts'] = query(f"SELECT * FROM ops.spark_batch_attempts WHERE run_id='{run_id}' AND status!='succeeded'")
        result['orders'] = query(f"SELECT count() AS rows,uniqExact(tuple(kafka_partition,kafka_offset)) AS distinct_offsets,uniqExact(event_id) AS distinct_event_ids FROM silver.order_events WHERE spark_run_id='{run_id}'")
        result['generator_ids'] = sorted(set(re.findall(r'"run_id":\s*"([0-9a-f]{32})"', (OUT / 'gen.err').read_text())))
        ids = ','.join(repr(i) for i in result['generator_ids'])
        result['producer'] = query(f"SELECT run_id,target_eps,count() AS intervals,sum(generated) AS generated,sum(acked) AS acked,sum(failed) AS failed FROM ops.producer_stats WHERE run_id IN ({ids}) GROUP BY run_id,target_eps ORDER BY run_id,target_eps") if ids else []
        result['producer_intervals'] = query(f"SELECT * FROM ops.producer_stats WHERE run_id IN ({ids}) ORDER BY interval_start,run_id") if ids else []
        result['query_runs'] = query(f"SELECT uniqExact(run_id) AS n FROM ops.spark_query_progress WHERE query_id IN (SELECT query_id FROM ops.spark_query_progress WHERE run_id='{run_id}')")
        result['generator_final'] = [json.loads(line) for line in (OUT / 'gen.err').read_text().splitlines() if line.startswith('{') and '"kinds"' in line]
        result['status'] = 'finished' if generator.returncode == 0 else 'generator_failed'; save()
    except Exception as exc:
        result.update(status='failed', error=repr(exc)); save()
        raise
    finally:
        (OUT / 'STOP').touch()
        try:
            logs = subprocess.run(['docker', 'logs', NAME], text=True, capture_output=True)
            (OUT / 'spark.txt').write_text(logs.stdout + logs.stderr)
            cmd('docker', 'stop', NAME)
        except Exception:
            pass
        result['finished_at'] = now(); save()


if __name__ == '__main__':
    main()
