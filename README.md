# search-log-pipeline

- **한 줄 요약**: 공개 검색 클릭 로그 실시간 적재·워터마크 집계 및 장애 주입 정합성 검증 파이프라인
- **수행 시기 / 형태**: `2026.10` · 개인 프로젝트 (아키텍처·장애 주입 실험 설계 및 정합성 검증 주도, Claude 구현 보조)
- **측정 환경 및 데이터 경계**: Cloud(`2 vCPU · 7.8 GiB`)와 로컬 Apple M4(`10코어 · Docker 11.67 GiB`) 분리 측정으로 이종 환경 교차 비교 배제 / MS MARCO ORCAS 공개 로그 재생 실험(시각·세션·어뷰징 생성 가정 포함, 실서비스 트래픽과 구분)
- **핵심 스택**: `Kafka` · `ClickHouse` · `Airflow`

## 아키텍처
```mermaid
flowchart LR
    ORCAS["MS MARCO ORCAS 재생기"] --> Kafka["Kafka (search.clicks.raw / dlq)"]
    Kafka --> Ingester["Python 검증 적재기 (50k / 200ms 배치 · 오프셋 내장)"]
    Ingester --> CH["ClickHouse (raw_events · hourly_metrics ReplacingMergeTree)"]
    CH --> Airflow["Airflow 워터마크 DAG (+1m v1 → +15m v2 → +60m v3)"]
    CH --> Alert["보류 시드 SQL 어뷰징 탐지 · Prometheus / Grafana"]
```

## 핵심 기능
- **스키마 검증 배치 적재 및 사유 태그 DLQ**: ClickHouse 내장 Kafka Engine 대신 스키마 검증·불량 사유 태그 DLQ 분리·오프셋/Failpoint 세밀 통제를 위해 Python 배치 적재기 직접 구현
- **3단계 워터마크 버전 교체 집계**: 지연 도착 이벤트를 반영해 매시 `+1분(잠정 v1) → +15분(확정 v2) → +60분(지연 도착 재확정 v3)` 워터마크 센서와 `ReplacingMergeTree(version)` 기반 시간별 지표 갱신
- **보류 시드 SQL 어뷰징 탐지 및 관측성**: 규칙 조정 시드와 분리된 보류 시드에서 이상 클릭 규칙을 평가하고 Prometheus·Grafana 경보 연동

## 핵심 트러블슈팅 및 검증
- **단건 INSERT 고정 비용 병목 해소 (Cloud `2 vCPU · 7.8 GiB`)**
  - **원인**: `5,000건/s · 60초`(`30만 건` 유입, 유효 `299,855`·거부 `145`) 동일 조건에서 건별 INSERT 시 요청당 약 `8.5ms` 고정 비용으로 처리량이 `98 events/s`에 정체
  - **해결**: `50,000건 / 200ms` 배치 적재로 전환해 동일 유입 조건 **`4,961 events/s`(p95 `244ms`)** 달성, 사전 적재 백로그(유효 `709,950건`) 연속 소화 시 **최대 `47,137 events/s`(기동 포함 `15.1초`)** 확인
- **지정 Failpoint 중복 재현 및 단일 파트 내장 오프셋 복구 (Cloud `2 vCPU`)**
  - **원인**: 자동 커밋 시 적재 전 장애로 `2,924~76,586건` 유실, 적재 후 커밋 전환 시 지정 Failpoint(기준선 12회, 확률 `0.1`)에서 `62,984건` 중복 발생(무작위 `kill -9`의 중복 `0` 착시 규명)
  - **해결**: 정적 멤버십(`group.instance.id`, 리밸런싱 정지 `44.7s → 0.08s`) 및 단일 날짜 파티션 `MergeTree` 파트 내 **이벤트 데이터와 `kafka_partition`·`kafka_offset` 컬럼 동일 INSERT** + 기동 시 파티션별 `max(kafka_offset)+1` 재개 적용
  - **검증 및 설계 경계**: 복구 후 Failpoint 15회(확률 `0.3`, 유효 `709,950건`)에서 원본 테이블 **유실 `0`·중복 `0`** 확인(기준선 확률 `0.1`과 비동일 조건인 복구 메커니즘 검증 / DLQ 재시도 경계 `390→435건` 적재 및 다중 날짜 분할·다중 컨슈머 펜싱 한계는 `docs/`에 분리 기록)
- **기본 Materialized View 단일 시간 조회 역전 개선 (Apple M4 `10코어`)**
  - **원인**: 7일치(`약 496만 건`) 기준 기본 `AggregatingMergeTree` MV는 `uniqExact` 상태 크기(행당 약 `93KB`)와 기본 그래뉼 스캔으로 단일 시간 조회(중앙값 `3.48~23.60ms`)가 원본 직접 집계(`3.14~3.90ms`)보다 지연
  - **해결 및 검증**: `ReplacingMergeTree(version)` 사전 집계 표(`hourly_metrics FINAL`)로 전환해 조회 지연 **`0.4 ~ 1.9ms`** 달성 및 60배속 12시간 재생 12개 시간 지표 정답 100% 일치 확인

| 배치 적재 전환 전후 컨슈머 랙 | 장애 주입 복구 전후 중복 건수 |
| :---: | :---: |
| ![배치 적재 전환 전후 컨슈머 랙 추이](docs/img/A-lag.png) | ![장애 주입 복구 전후 중복 적재 비교](docs/img/B-duplicates.png) |

## 빠른 실행
```bash
docker compose up -d
pytest
```

## 디렉터리 구조
```text
├── src/            # 로그 재생기 · 마이크로 배치 검증 적재기 · 내장 오프셋 복구 · 어뷰징 탐지
├── airflow/dags/   # 워터마크 센서 기반 시간별 v1·v2·v3 지표 재집계 DAG
├── clickhouse/     # 원천 이벤트(kafka_partition·kafka_offset 컬럼 내장) · 사전 집계 버전 테이블 DDL
└── docs/           # 단계별 측정 환경 · 장애 주입 실험 조건 및 설계 한계 검증 리포트
```
