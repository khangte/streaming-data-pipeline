# Event Log Streaming Pipeline

[![Grafana 운영 화면](https://img.shields.io/badge/Grafana%20%EC%9A%B4%EC%98%81%20%ED%99%94%EB%A9%B4-F46800?logo=grafana&logoColor=white)](images/captures/2026-11-24-spark-daily8/pipeline.png)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.4.0-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark%20Structured%20Streaming-4.2.1-E25A1C?logo=apachespark&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-26.8-FFCC01?logo=clickhouse&logoColor=black)
![Grafana](https://img.shields.io/badge/Grafana-13.2-F46800?logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-local-2496ED?logo=docker&logoColor=white)

Kafka로 주문 완료 이벤트를 받아 Spark Structured Streaming에서 검증하고, 정상 주문은 ClickHouse에 적재하며 불량 이벤트는 Kafka 오류 토픽인 DLQ에 따로 보관하는 로컬 스트리밍 ETL 파이프라인입니다.

합성 이벤트로 지속 부하, 스파이크, 적재 장애를 재현했습니다. 초당 5,000건을 목표로 한 60분 시험에서 평균 초당 4,954건을 입력했고, 워밍업 구간을 제외한 이벤트 생성부터 ClickHouse 적재까지의 p95는 7.30초로 목표 10초 이내를 충족했습니다. 적재 장애 후 같은 배치를 다시 실행한 검증에서 주문 집계가 일치했습니다.

**개발 기간** 2026.11 ~ 2026.12

## 아키텍처

![파이프라인 아키텍처](images/architecture/architecture.png)

## 기술 스택

| 항목          | 내용                                                  |
| ------------- | ----------------------------------------------------- |
| 언어          | Python 3.12                                           |
| 이벤트 생성기 | Python, `confluent-kafka` 2.16.1, `uv`                |
| 메시지 브로커 | Apache Kafka 4.4.0                                    |
| 스트림 처리   | Spark Structured Streaming 4.2.1 (PySpark)            |
| 저장소        | ClickHouse 26.8                                       |
| 시각화        | Grafana 13.2                                          |
| 실행 환경     | Docker Compose, WSL2 (논리 CPU 8개, 메모리 상한 12GB) |

### 기술 선택 이유

- **Kafka**는 소비가 밀리는 동안 이벤트를 보관하고, 처리기가 재시작하면 기록된 오프셋부터 다시 읽을 수 있음
- **Spark Structured Streaming**은 초 단위 지연 목표에 맞춰 5초 단위로 처리하고, 체크포인트에 진행 위치를 기록해 재시작 시 사용
- **ClickHouse**의 열 기반 저장 구조로 주문 수와 매출을 집계하고, `ReplacingMergeTree`와 `FINAL` 조회 뷰로 재적재 행의 이중 집계를 방지

[기술 선정 근거](docs/prd/overview.md#기술-선정-근거)

## 기술 구현

### 이벤트 검증과 분기

- 헬스 체크를 제외하고 주문을 검증한 뒤 정상 주문은 ClickHouse `silver.order_events`에 적재
- 불량 이벤트는 오류 정보와 원본 Kafka 위치를 담아 DLQ에 전송. [이벤트 계약과 샘플](contracts/README.md)

### 장애 복구와 중복 제거

- 체크포인트에 확정된 위치부터 다시 읽고 완료되지 않은 배치를 재실행
- 집계는 ClickHouse의 `FINAL` 조회 뷰를 사용해 재시도로 생긴 중복 행을 제외. [스트림 처리 설계](docs/prd/03-stream-processing.md)

### Grafana 대시보드

- 주문 현황에서는 ClickHouse의 중복 제거 뷰로 주문 수와 매출을 집계하고, 운영 화면에서는 Kafka 미처리 건수, Spark 배치 처리 시간, 이벤트 적재 지연을 확인
- 데이터 소스, 대시보드, 경보 규칙을 파일로 관리해 Grafana를 새로 기동해도 같은 구성을 적용. [Grafana 지표와 화면 안내](docs/prd/05-grafana-dashboard.md)

## 문제 해결 경험

### 1. 12,000 EPS 스파이크에서 5초를 넘긴 Spark 마이크로배치 검증 개선: 내장 함수 전환으로 p95 5,814→4,505ms

- 12,000 EPS 스파이크에서 Spark 마이크로배치 처리 시간 p95가 5,279~5,814ms로 목표 5,000ms 초과
- 확실한 정상 행은 Spark 내장 함수로 판정하고, 미통과 5%만 Python UDF 검증으로 보내고 `union` 제거
- 최종 대표 실행의 스파이크 트리거 p95 4,396~4,505ms, 평시 피크 트리거 p99 3,293~3,416ms로 두 목표 충족

<details>
<summary>상세 보기</summary>

**아키텍처**

![혼합 검증 적용 전후 배치 처리 흐름](images/portfolio/problem1-hybrid-validation-flow.png)

**문제 정의**

- 12,000 EPS 스파이크에서 Spark 마이크로배치 처리 시간 p95가 5,279~5,814ms로 목표 5,000ms 초과, 7,500 EPS 평시 피크에서도 배치 59개 중 6개가 3,500ms 초과
- 불량 이벤트는 5%뿐이지만 모든 이벤트를 Python UDF로 파싱하고 JSON Schema로 검증해, 건당 33.6µs가 걸리는 Python 검증이 배치에서 가장 큰 비용 차지
- 배치 지연이 이벤트 도착 지연으로 이어져 평시 피크 E2E p99 9.66초 기록, 목표 10초를 넘은 이벤트 14,724건 발생

**해결 과정**

- 확실한 정상 행은 Spark 내장 함수로 JVM 안에서 판정하고, 통과하지 못한 5%만 Python UDF로 검증
- 통과와 미통과를 별도 DataFrame으로 분리한 뒤 `union`으로 병합하는 구조에서 스파이크 p95가 5,931~6,184ms로 오히려 악화
  - `union`으로 파티션이 6개가 되고, JDBC 쓰기 전 `Coalesce(3)`에서 통과 파티션 2개가 한 태스크에 몰린 것이 주원인
- Spark 검증은 유지하되 `union`을 제거하고, 통과 행은 Arrow UDF에 null을 넘겨 바로 반환
- 이벤트 시각 검사에 Spark 검증의 파싱 결과를 재사용하고, 통과한 정상 주문의 원문을 캐시에서 제거해 캐시 메모리 약 47% 감소

**결과**

- Kafka 파티션 3개, Spark `local[3]`, CPU 4코어, 메모리 3GB 환경에서 측정
- 5,000 EPS로 300초간 부하를 준 뒤 스파이크는 12,000 EPS로 150초, 평시 피크는 7,500 EPS로 300초 동안 측정

| 구분                                    | 스파이크 트리거 p95 | 평시 피크 트리거 p99 | 3,500ms 초과 배치 |
| --------------------------------------- | ------------------: | -------------------: | ----------------: |
| 개선 전: 모든 행 Python 검증            |       5,279~5,814ms |              7,218ms |               6개 |
| Spark 검증 전환: 분리 후 병합           |       5,931~6,184ms |        4,089~6,661ms |           26~57개 |
| Spark 검증 유지: union 제거              |       4,380~4,393ms |        3,504~4,608ms |             1~2개 |
| 이벤트 시각 재파싱 제거, 캐시 원문 축소 |       4,396~4,505ms |        3,293~3,416ms |               0개 |

- 스파이크 트리거 p95 5초, 평시 피크 트리거 p99 3.5초 목표 충족
- 평시 피크 E2E p99 9.66→7.10~7.17초 단축, 10초 초과 이벤트 14,724→0건
- 생성 건수와 Spark 입력 건수 일치, 정상 주문 건수는 ClickHouse 고유 적재 건수와 일치, Spark DLQ 건수는 DLQ 토픽 증가량과 일치

</details>

---

### 2. ClickHouse ReplacingMergeTree와 FINAL 뷰로 재적재 중복 제거: 이중 집계 0건

- Spark `foreachBatch`의 at-least-once 쓰기로 적재 실패 후 재적재된 주문이 이중 집계될 위험
- `ReplacingMergeTree`로 같은 이벤트 행을 병합하고 병합 전 중복은 `FINAL` 조회 뷰로 제거, Grafana 패널은 쿼리 결과 재사용으로 `FINAL` 조회 축소
- 재적재 21,328행에도 이중 집계 0건, 주문 패널 `FINAL` 조회 p95 1,527 → 680ms

<details>
<summary>상세 보기</summary>

**아키텍처**

![재적재 중복과 FINAL 조회 뷰 흐름](images/portfolio/problem2-replacingmergetree-final-flow.png)

**문제 정의**

- Spark `foreachBatch`는 at-least-once 쓰기라, 적재 실패 시 배치를 다시 적재
- 일부 행이 이미 저장된 상태여도, 저장된 행만 골라 건너뛸 수 없음
- ClickHouse MergeTree 계열 테이블은 기본 키로 중복 INSERT를 막지 못해, 재적재된 주문이 이중 집계될 위험

**해결 과정**

- 배치 내 `dropDuplicates`는 이미 저장된 행과의 중복을 알 수 없어, ClickHouse에서 조회 시점에 제거하도록 설계
- `ORDER BY (event_timestamp, event_id)` 기준 `ReplacingMergeTree`로 같은 이벤트 행을 병합하고, 백그라운드 병합 전 중복은 `FINAL` 조회 뷰로 제거
- 주문 패널 7개의 `FINAL` 동시 조회로 CPU가 포화돼, 적재 트리거가 8.5초까지 지연
- Grafana `-- Dashboard --` 데이터 소스로 차원별 집계 패널의 조회 결과를 나머지 패널이 재사용하도록 변경

**결과**

- 5,000 EPS로 900초간 장애를 주입한 테스트에서 21,328행이 재적재됐지만, `FINAL` 뷰 기준 이중 집계 0건
- 5,000 EPS로 1,020초간 대시보드를 테스트해 갱신당 `FINAL` 조회 7→2회, 주문 패널 `FINAL` 조회 p95 1,527→680ms로 목표 1,000ms 충족

</details>

---

### 3. StreamingQueryListener 기반 Watchdog으로 Spark 쿼리 정지를 93초 내 감지해 자동 복구

- Kafka 쓰기 장애 테스트 중 Spark 쿼리가 예외 없이 멈춰 재시작 정책이 동작하지 않고 수동 재시작으로만 복구
- `StreamingQueryListener` 기반 Watchdog으로 90초간 진행이 없으면 프로세스를 종료하고, 같은 체크포인트에서 자동 재시작
- 장애 주입 테스트의 재시작 4회 모두 사람 개입 없이 복구, `StackOverflowError` 멈춤은 91~93초에 감지

<details>
<summary>상세 보기</summary>

**아키텍처**

![DLQ 장애 멈춤 감시와 자동 재시작 흐름](images/portfolio/problem3-stall-recovery-flow.png)

**문제 정의**

- Spark가 Kafka에 쓰는 경로인 DLQ 토픽의 `max.message.bytes`를 100으로 낮춰 쓰기 실패를 주입하는 장애 테스트 수행
- `MESSAGE_TOO_LARGE` 분할 재전송 중 한도를 되돌리면, 프로듀서 네트워크 스레드가 `StackOverflowError`로 종료돼 `flush`가 무기한 대기
- 예외 없이 멈춰 컨테이너 재시작 정책이 동작하지 않고, 수동 재시작으로만 복구

**해결 과정**

- Kafka 클라이언트 내부 오류라 직접 수정할 수 없어, 쿼리가 멈추면 프로세스를 종료해 컨테이너가 재시작되도록 설계
- `StreamingQueryListener`가 진행 시각을 갱신하고, 90초간 진행 신호가 없으면 Watchdog이 드라이버 프로세스를 종료
- 멈춘 태스크는 `query.stop()`도 끝나지 않을 수 있어 `os._exit`로 종료하고, 같은 체크포인트에서 재실행
- 재시작 횟수 상한을 제거하고, Kafka 전송 타임아웃을 120초에서 30초로 줄여 장애 유지 시 감지 단축

**결과**

- 2,000 EPS로 660초간 장애 주입 테스트 수행
- 재시작 4회 모두 수동 개입 없이 복구, 이 중 `StackOverflowError`로 멈춘 2회는 Watchdog이 91~93초 만에 감지
- 정상 주문 1,122,310건과 고유 적재 건수 일치, DLQ 메시지 수는 생성한 불량 이벤트 수 이상

</details>

## 실행 방법

저장소 루트에서 시작합니다. Docker Compose, Python 3.12, uv가 필요합니다.

```bash
cp -n .env.example .env
```

[로컬 실행 안내](docs/runbooks/local-development.md)에 따라 `.env`의 로컬 비밀번호를 설정한 뒤 서비스를 시작합니다.

```bash
docker compose up -d --build
docker compose ps -a
```

`kafka-init`과 `clickhouse-init`이 `Exited (0)`이고 Spark가 실행 중이면 생성기를 시작합니다.

```bash
cd apps/log_generator
uv sync
PRODUCER_OUTPUT=kafka PRODUCER_EPS=1000 PRODUCER_MAX_EVENTS=30000 uv run log-generator
```

## 검증

- CSV 프로파일로 고정 부하, 단계적 증가, 스파이크, 시간대별 변동 재현 [부하 프로파일](docs/prd/06-load-profile.md)

| 시험                                | 주요 결과                                                                                            |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------- |
| **5,000 EPS 목표, 60분 지속 부하**  | 평균 입력 **4,954 EPS**, 이벤트 생성부터 ClickHouse INSERT까지 **p95 7.30초** (목표 10초 이내)       |
| **60분 시간대별 부하**              | 11개 부하 구간 통과, 피크 평균 입력 **7,493 EPS**, 해당 구간 E2E **p99 6.98초**                      |
| **12,000 EPS 목표, 150초 스파이크** | 11월 24일 재측정에서 평균 입력 **11,951 EPS**, E2E **p99 9.33초**, 스파이크 종료 후 **2.5초**에 회복 |

- EPS는 전체 입력 이벤트의 초당 건수
- 측정 환경은 WSL2, 논리 CPU 8개, 메모리 상한 12GB
- 지속 부하 지연은 워밍업 2분과 VM 정지 영향 구간을 제외한 값. 정지 영향 구간에서는 48,249건이 10초 초과
- 시간대별 부하는 VM 정지가 관측되지 않은 실행 1회 기준
- [지속 부하 판정](docs/prd/overview.md), [시간대별 부하 원자료](docs/measurements/2026-11-24-spark-daily8.json), [스파이크 재측정 원자료](docs/measurements/2026-11-24-spark-spike3.json)

## 폴더 구조

```text
.
├── apps/
│   ├── log_generator/   # 합성 주문 이벤트 생성
│   └── streaming/       # Spark 이벤트 검증과 적재
├── contracts/           # 이벤트 스키마와 샘플
├── infra/               # Kafka, ClickHouse, Grafana 설정
├── tests/integration/   # 통합 테스트
├── docs/                # 설계, 측정 원자료, 운영 절차
└── compose.yaml
```

## 한계

### 환경, 측정

- WSL2 단일 VM, Docker Compose 단일 노드 기준이라 브로커 다중화, 클러스터 확장, 노드 장애는 미검증
- 지속 부하 판정에서 VM 정지 구간은 제외했고, 해당 구간에서 48,249건이 10초 초과
- 시간대별 부하는 VM 정지가 없던 실행 기준
- 지연은 ClickHouse `ingested_at` 적재 시각까지 측정했고, 대시보드 조회 가능 시점은 미측정
- 생성기는 프로세스 1개당 Python CPU 한계로 약 10,000 EPS라 12,000 EPS 스파이크는 2개 프로세스로 생성

### 데이터 정합성

- `foreachBatch`는 at-least-once 전달이라 물리 중복 행은 남고 `FINAL` 조회 뷰로 중복 제거
- 정상 적재와 DLQ 기록이 원자적이지 않아 배치 재시도 시 DLQ 메시지 중복 가능
- Producer 멱등성은 클라이언트 재시도에만 적용되어 생성기 프로세스 재실행 시 exactly-once 미보장

### 기능 범위

- DLQ 자동 재처리와 수정 데이터 재투입 기능 없음
- 주문 완료 단일 이벤트 도메인만 다루며 다중 이벤트 도메인은 v2 범위
- 합성 데이터만 사용해 실제 회원 데이터 연동, 파생 컬럼, 외부 데이터 조인 미적용
