# search-log-pipeline

- **한 줄 요약**: 공개 검색 클릭 로그 실시간 적재·워터마크 집계 및 장애 주입 정합성 검증 파이프라인
- **수행 시기 / 형태**: `2026.10` · 개인 프로젝트 (아키텍처·장애 주입 실험 설계 및 정합성 검증 주도, Claude 구현 보조)
- **핵심 스택**: `Kafka` · `ClickHouse` · `Airflow`

## 서비스 시연 및 실행 화면

| Grafana 실시간 파이프라인 관측 대시보드 | 단건 → 마이크로 배치 전환 컨슈머 랙 해소 |
| :---: | :---: |
| <img src="docs/img/D-dashboard.png" width="400" alt="Grafana 실시간 적재 및 지연 관측 대시보드" /> | <img src="docs/img/A-lag.png" width="400" alt="배치 전환 전후 컨슈머 랙 비교" /> |
| **Failpoint 장애 주입 복구 전후 유실·중복 비교** | **기본 MV vs 사전 집계 버전 테이블 조회 지연** |
| <img src="docs/img/B-loss-dup.png" width="400" alt="장애 주입 복구 전후 유실 및 중복 건수 비교" /> | <img src="docs/img/C3-mv-scale.png" width="400" alt="MV 그래뉼 스캔 대비 사전 집계 버전 테이블 지연 비교" /> |

## 내 역할 및 수행 작업
- **역할**: 스트리밍 수집·적재 아키텍처 설계, 지정 Failpoint 장애 주입 실험, 워터마크 재집계 DAG 및 관측 대시보드 단독 설계·검증
- **수행 작업**
  - **스키마 검증 마이크로 배치 적재기(`src/`)**: ClickHouse 내장 Kafka Engine 대신 스키마 검증·불량 사유 태그 DLQ 격리·내장 오프셋/Failpoint 세밀 통제를 수행하는 Python 배치 수집기 구현
  - **단일 파트 내장 오프셋 복구 및 정적 멤버십 구성(`clickhouse/`, `src/`)**: `raw_events` 테이블 내 `kafka_partition`·`kafka_offset` 동시 기록 및 기동 시 `max(kafka_offset)+1` 재개 로직 구현
  - **3단계 워터마크 Airflow DAG 및 SQL 어뷰징 탐지(`airflow/dags/`)**: `+1분(v1) → +15분(v2) → +60분(v3)` `ReplacingMergeTree(version)` 재집계 및 보류 시드 이상 클릭 탐지·Grafana 경보 연동

## 핵심 기능
- **실시간 검증 적재 및 사유별 DLQ 분리**: MS MARCO ORCAS 클릭 로그 스트림에서 유효 이벤트만 배치 적재하고 스키마 위반 레코드는 사유 태그와 함께 DLQ 토픽으로 격리
- **지연 도착 대응 3단계 워터마크 확정 지표**: 이벤트 지연 도착 분포를 반영해 잠정·확정·재확정 버전 테이블로 시간별 검색·클릭 지표를 무중복 갱신
- **측정 환경 분리**: 1·2단계 적재·장애 실험은 **Cloud(`2 vCPU · 7.8 GiB`)**, 3·4단계 워터마크 DAG·MV 조회·관측 검증은 **Apple M4(`10코어 · Docker 11.67 GiB`)**로 엄격히 분리(MS MARCO ORCAS 재생 실험으로 실서비스 트래픽과 구분)

```mermaid
flowchart LR
    ORCAS["MS MARCO ORCAS 재생기"] --> Kafka["Kafka (search.clicks.raw / dlq)"]
    Kafka --> Ingester["Python 검증 적재기 (50k / 200ms 배치 · 오프셋 내장)"]
    Ingester --> CH["ClickHouse (raw_events · hourly_metrics ReplacingMergeTree)"]
    CH --> Airflow["Airflow 워터마크 DAG (+1m v1 → +15m v2 → +60m v3)"]
    CH --> Alert["보류 시드 SQL 어뷰징 탐지 · Prometheus / Grafana"]
```

## 문제 해결 과정 및 성과
- **단건 INSERT 고정 비용 병목 해소 (Cloud `2 vCPU · 7.8 GiB`)**
  - **문제 및 원인**: `5,000건/s · 60초`(`30만 건` 유입, 유효 `299,855`·거부 `145`) 조건에서 건별 INSERT 시 요청당 약 `8.5ms` 고정 오버헤드로 처리량이 `98 events/s`에 정체
  - **해결 과정**: `50,000건 / 200ms` 마이크로 배치 적재기로 전환하고 백로그 연속 소화 처리량을 분리 계측
  - **검증 및 성과**: 동일 유입 조건 **`4,961 events/s`(p95 `244ms`, 약 50.6배 향상)** 달성, 사전 적재 백로그(유효 `709,950건`) 연속 소화 시 **최대 `47,137 events/s`(기동 포함 `15.1초`)** 실측
- **무작위 종료의 중복 `0건` 착시 규명 및 장애 주입 무결성 확보 (Cloud `2 vCPU`)**
  - **문제 및 원인**: 무작위 `kill -9` 15회에서는 중복이 관측되지 않았으나, `INSERT 직후 ~ 커밋 전` 지정 Failpoint(기준선 12회, 확률 `0.1`) 주입 시 `62,984건` 중복 발생(자동 커밋 시 최대 `76,586건` 유실) 확인
  - **해결 과정**: 정적 그룹 멤버십(`group.instance.id`)과 단일 날짜 파티션 `MergeTree` 파트 내 데이터·오프셋 컬럼 동일 INSERT + `max(kafka_offset)+1` 재개 구조 적용
  - **검증 및 성과**: 리밸런싱 정지 시간 **`44.7s → 0.08s` 단축** 및 복구 후 Failpoint 15회(확률 `0.3`, 유효 `709,950건`)에서 원본 테이블 **유실 `0`·중복 `0`** 달성
  - **검증 경계**: 기준선(확률 `0.1`)과 비동일 조건(`0.3`) 복구 메커니즘 검증이며 DLQ 재시도 경계(`390→435건`) 및 다중 날짜·다중 컨슈머 펜싱 한계는 `docs/`에 분리 기록
- **ClickHouse 기본 MV 단일 시간 조회 역전 개선 (Apple M4 `10코어`)**
  - **문제 및 원인**: 7일치(`약 496만 건`)에서 기본 `AggregatingMergeTree` MV는 `uniqExact` 상태 크기(행당 약 `93KB`)와 기본 그래뉼 스캔으로 단일 시간 조회(중앙값 `3.48~23.60ms`)가 원본 직접 집계(`3.14~3.90ms`)보다 지연
  - **해결 과정 및 성과**: 시간 단위 집계(연간 약 `8,760행`) 저카디널리티 특성을 근거로 `ReplacingMergeTree(version)` 사전 집계 표(`hourly_metrics FINAL`)를 채택해 조회 지연을 **`0.4 ~ 1.9ms`**로 단축하고 60배속 12시간 재생 12개 시간 지표 정답 100% 일치 확인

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
└── docs/           # 단계별 측정 환경 · 장애 주입 실험 차트 및 설계 한계 검증 리포트
```
