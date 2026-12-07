"""실행 진입점. stdout·file·kafka 출력을 지원한다.

stdout·파일에는 페이로드 + LF만 쓰고, Kafka에는 LF 없이 페이로드 bytes만 보낸다.
상태·최종 통계는 stderr에 JSON 한 줄로 쓴다(kafka 출력이면 "kafka" 키에 전송 지표 포함).
종료 코드: 0 정상 완료, 1 출력 오류, 2 설정 오류, 130 Ctrl+C.
"""

import json
import math
import multiprocessing
import os
import random
import signal
import sys
import time
import uuid
from collections import Counter
from typing import BinaryIO, Callable, TextIO

from confluent_kafka import KafkaException

from log_generator import pools
from log_generator.config import Config, ConfigError, Segment, load_config, worker_config
from log_generator.generator import EventGenerator
from log_generator.ops_metrics import ProducerStatsWriter, producer_stats_row
from log_generator.outputs.file import open_file
from log_generator.outputs.kafka_producer import KafkaOutput

TICK_SEC = 0.005  # 5ms마다 밀린 만큼만 출력해 1초 분량을 한꺼번에 내보내지 않는다.
METRICS_INTERVAL_SEC = 1  # ops.producer_stats 구간 길이. PRD상 1초 고정


class Stats:
    """출력 완료(출력 버퍼 기록 성공) 기준 집계. 크기는 LF를 뺀 페이로드 바이트다.

    출력 오류로 종료하면 버퍼에 남아 전달되지 못한 건까지 포함해 실제보다 많을 수 있다.
    정상 완료·Ctrl+C는 flush 성공 후 집계하므로 실제 출력과 일치한다.
    """

    def __init__(self, target_eps: int | dict):
        self.target_eps = target_eps
        self.start = time.monotonic()
        self.events = 0
        self.payload_bytes = 0
        self.max_payload = 0
        self.kind_counts = Counter()
        self.kind_bytes = Counter()
        self.kind_max = Counter()
        self.anomaly_counts = Counter()
        self.output_errors = 0
        self.last_status_time = self.start  # 직전 상태 출력 시점과 건수. 구간 EPS 계산용
        self.last_status_events = 0

    def record(self, kind: str, anomaly: str | None, size: int) -> None:
        self.events += 1
        self.payload_bytes += size
        self.max_payload = max(self.max_payload, size)
        self.kind_counts[kind] += 1
        self.kind_bytes[kind] += size
        self.kind_max[kind] = max(self.kind_max[kind], size)
        if anomaly:
            self.anomaly_counts[anomaly] += 1

    def progress(self) -> dict:
        """주기 상태용 요약. 직전 상태 출력 이후 구간의 건수·EPS를 포함한다."""
        now = time.monotonic()
        interval_events = self.events - self.last_status_events
        interval_sec = now - self.last_status_time
        self.last_status_time, self.last_status_events = now, self.events
        elapsed = now - self.start
        return {
            "status": "running",
            "elapsed_sec": round(elapsed, 3),
            "interval_events": interval_events,
            "interval_eps": round(interval_events / interval_sec, 1) if interval_sec else 0.0,
            "events_written": self.events,
            "actual_eps": round(self.events / elapsed, 1) if elapsed else 0.0,
        }

    def snapshot(self, status: str) -> dict:
        elapsed = time.monotonic() - self.start
        return {
            "status": status,
            "elapsed_sec": round(elapsed, 3),
            "target_eps": self.target_eps,
            "actual_eps": round(self.events / elapsed, 1) if elapsed else 0.0,
            "events_written": self.events,
            "payload_bytes": self.payload_bytes,
            "payload_bytes_per_sec": round(self.payload_bytes / elapsed, 1) if elapsed else 0.0,
            "payload_avg": round(self.payload_bytes / self.events, 1) if self.events else 0.0,
            "payload_max": self.max_payload,
            "kinds": {
                kind: {
                    "count": self.kind_counts[kind],
                    "avg": round(self.kind_bytes[kind] / self.kind_counts[kind], 1) if self.kind_counts[kind] else 0.0,
                    "max": self.kind_max[kind],
                }
                for kind in pools.EVENT_KINDS
            },
            "anomalies": {anomaly: self.anomaly_counts[anomaly] for anomaly in pools.ANOMALY_KINDS},
            "output_errors": self.output_errors,
        }


def _log(err: TextIO, data: dict) -> None:
    err.write(json.dumps(data, ensure_ascii=False) + "\n")
    err.flush()


def run(config: Config, out: BinaryIO | None, err: TextIO, kafka: KafkaOutput | None = None,
        stop_requested: Callable[[], bool] = lambda: False,
        writer: ProducerStatsWriter | None = None) -> tuple[Stats, str]:
    """설정 속도(프로파일이 있으면 구간별 속도)로 이벤트를 out(또는 kafka)에 기록한다. (통계, 종료 상태)를 반환한다.

    kafka가 있으면 out은 쓰지 않는다. Stats의 건수는 큐 등록 기준이고 ACK 성공 건수는 kafka 지표에 있다.
    writer가 있으면(kafka 출력 전용) 1초 구간 지표를 넘기고 종료 시 마지막 부분 구간까지 보낸 뒤 닫는다.
    """
    sink = kafka or out  # 둘 다 flush()를 제공하며 kafka의 flush는 실패·미전달 시 OSError를 낸다.
    generator = EventGenerator(random.Random(config.seed), pools.build_user_pool(config.user_pool_size))
    profile = config.profile
    stats = Stats({"path": str(profile.path), "segments": [vars(s) for s in profile.segments]} if profile else config.eps)
    # 고정 속도는 끝이 없는 구간 하나로 다룬다(duration_sec 0 = 무제한).
    segments = profile.segments if profile else (Segment(0, config.eps, ""),)
    seg_index = -1
    seg_end = stats.start  # 현재 구간 종료 monotonic 시각. 무제한이면 None
    eps = burst = base_events = 0
    schedule_start = stats.start

    def start_segment(now: float) -> None:
        """다음 구간으로 넘어가 누적 기준을 현재 시각·건수로 다시 잡는다. 이전 구간 부족분은 넘기지 않는다."""
        nonlocal seg_index, seg_end, eps, burst, base_events, schedule_start
        previous = segments[seg_index].label if seg_index >= 0 else None
        seg_index += 1
        segment = segments[seg_index]
        eps, base_events, schedule_start = segment.eps, stats.events, now
        # 한 틱에 허용하는 최대 출력 수. 이보다 밀리면 기준 시각을 당겨 밀린 분량을 포기한다(몰아서 따라잡지 않음).
        burst = max(1, math.ceil(eps * TICK_SEC)) * 2
        seg_end = seg_end + segment.duration_sec if segment.duration_sec else None
        if profile:
            _log(err, {"status": "segment_start", "elapsed_sec": round(now - stats.start, 3), "label": segment.label,
                       "target_eps": eps, "previous": previous, "events_written": stats.events})

    start_segment(stats.start)
    next_tick = stats.start
    next_status = stats.start + config.status_interval_sec
    status = "completed"
    run_id = uuid.uuid4().hex
    serialize_us: Counter = Counter()  # 구간별 생성·직렬화 시간(us) 히스토그램
    interval = {"wall": time.time(), "events": 0, "eps": eps}  # 현재 1초 구간 시작 wall 시각·생성 건수·목표 EPS
    next_interval = stats.start + METRICS_INTERVAL_SEC

    def emit_interval() -> None:
        """현재 구간을 행으로 넘기고 다음 구간을 시작한다."""
        nonlocal serialize_us
        writer.submit(producer_stats_row(interval["wall"], run_id, interval["eps"],
                                         stats.events - interval["events"], kafka.interval_metrics(), serialize_us))
        serialize_us = Counter()
        interval.update(wall=time.time(), events=stats.events, eps=eps)

    try:
        while config.max_events is None or stats.events < config.max_events:
            if stop_requested():
                break
            now = time.monotonic()
            if now < next_tick:
                # kafka는 대기 시간에 delivery 콜백을 처리한다.
                if kafka:
                    kafka.poll(next_tick - now)
                else:
                    time.sleep(next_tick - now)
                now = time.monotonic()
            next_tick += TICK_SEC
            if next_tick < now:  # 출력 지연으로 틱이 밀리면 다음 틱을 현재 기준으로 맞춘다.
                next_tick = now + TICK_SEC
            # 멈춤으로 여러 경계를 지났으면 남은 시간이 있는 구간까지 건너뛴다.
            while seg_end is not None and now >= seg_end and seg_index + 1 < len(segments):
                start_segment(now)
            if seg_end is not None and now >= seg_end:
                break  # 마지막 구간 종료

            written = stats.events - base_events
            due = int((now - schedule_start) * eps) - written
            if due > burst:
                schedule_start = now - (written + burst) / eps
                due = burst
            if config.max_events is not None:
                due = min(due, config.max_events - stats.events)

            for _ in range(due):
                if stop_requested():
                    break
                started_ns = time.perf_counter_ns()
                event = generator.next_event()
                serialize_us[(time.perf_counter_ns() - started_ns) // 1000] += 1
                if kafka:
                    key = getattr(event, config.kafka.key_field) if config.kafka.key_field else None
                    kafka.send(event.payload, event.event_timestamp, key.encode() if key else None)
                else:
                    out.write(event.payload + b"\n")
                stats.record(event.kind, event.anomaly, len(event.payload))

            if kafka:
                kafka.sample_queue()
            if writer and now >= next_interval:
                emit_interval()
                next_interval += METRICS_INTERVAL_SEC
                if next_interval <= now:  # 루프가 멈췄던 구간은 하나로 합쳐 기록한다(행 수 = 실제 구간 수).
                    next_interval = now + METRICS_INTERVAL_SEC

            if now >= next_status:
                _log(err, stats.progress() | {"target_eps": eps} | ({"label": segments[seg_index].label} if profile else {})
                     | ({"kafka": kafka.metrics()} if kafka else {}))
                next_status += config.status_interval_sec
                if next_status <= now:  # 출력 지연으로 여러 주기가 밀리면 몰아서 출력하지 않고 현재 기준으로 다시 센다.
                    next_status = now + config.status_interval_sec
        sink.flush()
        if stop_requested():
            status = "interrupted"
    except KeyboardInterrupt:
        status = "interrupted"
        try:
            sink.flush()
        except OSError as exc:
            stats.output_errors += 1
            status = "output_error"
            _log(err, {"error": f"output flush failed: {exc}"})
    except OSError as exc:
        # 실패한 건은 record 전에 예외가 나므로 성공 건수에 포함되지 않는다.
        stats.output_errors += 1
        status = "output_error"
        _log(err, {"error": f"output write failed: {exc}"})
    if writer:  # flush까지 끝난 마지막 부분 구간을 보낸다.
        emit_interval()
        writer.close()
    _log(err, stats.snapshot(status) | ({"kafka": kafka.metrics(detail=True)} if kafka else {})
         | ({"producer_stats": {"run_id": run_id, "failed_rows": writer.failed_rows}} if writer else {}))
    return stats, status


class _WorkerErr:
    """worker의 stderr. JSON 한 줄(`{...}`)마다 앞에 worker 번호 키를 붙인다."""

    def __init__(self, err: TextIO, index: int):
        self.err = err
        self.prefix = '{"worker": %d, ' % index

    def write(self, text: str) -> int:
        if text.startswith("{") and not text.startswith("{}"):
            text = self.prefix + text[1:]
        return self.err.write(text)

    def flush(self) -> None:
        self.err.flush()


def _worker(config: Config, index: int) -> None:
    """worker 프로세스 진입점. 나눈 설정으로 단일 실행하고 종료 코드로 끝난다."""
    sys.stderr = _WorkerErr(sys.stderr, index)
    sys.exit(_run_single(worker_config(config, index)))


def _run_workers(config: Config) -> int:
    """worker 프로세스 N개를 띄우고 모두 끝날 때까지 기다린다. SIGINT는 모든 worker에 전달한다."""
    # Kafka 클라이언트·스레드를 부모에서 물려받지 않도록 spawn으로 새 인터프리터를 띄운다.
    ctx = multiprocessing.get_context("spawn")
    procs = [ctx.Process(target=_worker, args=(config, i), name=f"log-generator-{i}") for i in range(config.workers)]

    def forward_stop(signum, frame):
        """종료 요청을 살아 있는 worker에 전달한다. 부모는 계속 기다린다."""
        for proc in procs:
            if proc.pid and proc.exitcode is None:
                os.kill(proc.pid, signal.SIGINT)

    # worker가 spawn 중에 SIGINT를 받아 import 도중 끝나지 않도록, 시작이 끝난 뒤 처리기를 건다.
    previous_handler = signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        for proc in procs:
            proc.start()
        signal.signal(signal.SIGINT, forward_stop)
        _log(sys.stderr, {"status": "workers_started", "workers": config.workers, "pids": [p.pid for p in procs]})
        for proc in procs:
            proc.join()
    finally:
        signal.signal(signal.SIGINT, previous_handler)
    codes = [proc.exitcode for proc in procs]
    _log(sys.stderr, {"status": "workers_finished", "exit_codes": codes})
    if any(code not in (0, 130) for code in codes):
        return 1  # 출력 오류(1)와 그 밖의 비정상 종료
    return 130 if 130 in codes else 0


def main() -> int:
    """설정을 읽고 worker 수에 따라 단일 실행 또는 다중 프로세스 실행을 고른다."""
    try:
        config = load_config()
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    return _run_workers(config) if config.workers > 1 else _run_single(config)


def _run_single(config: Config) -> int:
    """출력 대상을 준비하고 SIGINT 종료 요청을 안전한 처리 경계에서 반영한다."""
    kafka = writer = None
    if config.output == "kafka":
        out = None
        try:
            kafka = KafkaOutput(config.kafka, sys.stderr)
        except KafkaException as exc:  # 클라이언트 설정값을 librdkafka가 거부한 경우
            print(f"cannot create kafka producer: {exc}", file=sys.stderr)
            return 2
        if config.clickhouse:
            writer = ProducerStatsWriter(config.clickhouse, sys.stderr)
    elif config.output == "file":
        try:
            out = open_file(config.output_path)
        except OSError as exc:
            print(f"cannot create output file: {exc}", file=sys.stderr)
            return 2
    else:
        out = sys.stdout.buffer

    interrupted = False

    def request_stop(signum, frame):
        """큐 등록과 delivery 콜백을 중단하지 않고 종료 요청만 기록한다."""
        nonlocal interrupted
        interrupted = True

    previous_handler = signal.signal(signal.SIGINT, request_stop)
    try:
        _, status = run(config, out, sys.stderr, kafka, lambda: interrupted, writer)
    finally:
        signal.signal(signal.SIGINT, previous_handler)
    if config.output == "file":
        try:
            out.close()
        except OSError:
            status = "output_error"
    if status == "output_error" and config.output == "stdout":
        # 파이프가 닫힌 경우 인터프리터 종료 시 flush 오류가 다시 나지 않도록 stdout을 버린다.
        sys.stdout = open("/dev/null", "w")
    return {"completed": 0, "output_error": 1, "interrupted": 130}[status]


if __name__ == "__main__":
    sys.exit(main())
