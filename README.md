# search-log-pipeline

> 공개 검색 클릭 로그 실시간 적재·장애 주입 정합성 검증 파이프라인

- **수행 시기 / 형태**: `2026.10` · 개인 (MS MARCO ORCAS 1,882만 쌍 재생 기반 측정 실험 · Claude 공동작성 명시)
- **핵심 스택**: `Kafka` · `ClickHouse` · `Airflow`

```text
ORCAS(tsv.gz) ─▶ 재생기(배속·지연·오류·어뷰징 주입) ─▶ Kafka search-events (6 파티션)
                                                            │
                                                            ▼
                  Python 수집기 (검증·200ms/5만 건 배치·오프셋 동시 기록) ─▶ ClickHouse events
                    ├▶ search-events-dlq (거부 사유·원본 헤더)               │
                    └▶ /metrics ─▶ Prometheus ─▶ Grafana ◀── Airflow 3 (워터마크 센서: 잠정→확정→재집계 / 어뷰징 R1~R4)
```

## 핵심 기능
- **고처리량 검증 수집기 및 DLQ 격리**: Kafka 6파티션 클릭 이벤트 스키마 검증·정규화 후 크기/시간 배치(`50,000건 / 200ms`)로 ClickHouse 적재, 불량 레코드는 원인 헤더와 함께 DLQ 분리
- **워터마크 기반 다단계 확정 지표 DAG**: Airflow 3 센서로 `+1분 잠정 → +15분 확정 → +60분 지연 도착 감지 재확정` 시간별 지표를 산출해 60배속 12시간 재생 기준 최종 12개 시간 지표 정답 일치 검증
- **보류 시드 어뷰징 탐지 및 관측 경보**: Day-1 튜닝 후 미관측 5일 시드에서 SQL 규칙 `R1~R4` 채점(보류 데이터 오탐 `0건`), Prometheus·Grafana 기반 수집기 중단(`14.8s`)·DLQ(`24.8s`)·Lag(`30.9s`) 경보 발화 확인

| A · 적재 방식별 Lag | B · 장애 후 유실·중복 | C · 허용 지연과 누락 |
|---|---|---|
| ![](docs/img/A-lag.png) | ![](docs/img/B-loss-dup.png) | ![](docs/img/C-lateness.png) |

## 핵심 트러블슈팅 및 검증
- **단건 INSERT 고정 오버헤드로 인한 처리량 붕괴 ([상세 A](docs/troubleshooting/A-small-inserts.md))**
  - **원인**: 2 vCPU·초당 `5,000건` 유입(30만 건 입력) 조건에서 단건 적재 시 요청당 고정 비용(`8.5ms`)으로 처리량이 `98 events/s`에 머물고 60초 뒤 Lag `290,157건` 누적(`async_insert` 대기 모드도 기준선 대비 1/7로 저하)
  - **해결 및 검증**: 최대 `50,000건 / 200ms` 배치 적재로 전환해 동일 2 vCPU 환경에서 **`4,961 events/s`, p95 지연 `244ms`**(`299,855` 유효행 전량 일치) 달성
- **무작위 종료 착시 규명 및 크래시 시 중복 적재 제거 ([상세 B](docs/troubleshooting/B-crash-loss-duplicates.md))**
  - **원인**: 무작위 `kill -9` 15회에서는 위험 구간을 비껴가 중복 `0건` 착시가 발생했으나, 적재 직후 오프셋 커밋 전 지정 장애 지점(Failpoint) 12회 주입 시 중복 **`62,984건`** 재현(비복제 MergeTree 중복 제거 토큰도 재시작 배치 경계 변화로 무효)
  - **해결 및 검증**: 이벤트 데이터와 파티션 오프셋을 동일 `INSERT`에 함께 기록하고 재기동 시 DB `max(offset)+1`부터 재개 + 정적 그룹 멤버십을 적용해 **15회 장애 주입(`709,950` 유효건) 유실 `0건`·중복 `0건`**, 재시작 정지 시간 `44.7s → 0.08s` 단축(다중 날짜 파티션 분할 실패·DLQ 중복 가능 경계는 별도 명시)
- **MV 조회 비용 역전 및 시간대 오차 교정 ([상세 02](docs/02-metrics-dag.md))**
  - **검증**: 7일치(496만 건) 실측에서 단일 시간 조회 시 기본 MV가 그래뉼 전체 스캔으로 원본보다 느린 현상을 확인해 사전 집계 버전 테이블(`0.4~1.9ms`) 조회 구조 채택, `clickhouse-connect` naive datetime KST 오프셋(9시간 오차) 테스트 검출·교정

## 빠른 실행
```bash
uv venv --python 3.13 .venv && uv pip install --python .venv -r requirements.txt
scripts/download_orcas.sh
export PYTHONPATH=src
docker compose up -d --wait
.venv/bin/pytest -q
```

## 디렉터리 구조
```text
├── src/slp/             # 재생기·Kafka 생산/소비기·ClickHouse 스키마·어뷰징 규칙
├── dags/                # Airflow 3 워터마크 지표 확정 및 어뷰징 탐지 DAG
├── experiments/         # 장애 주입(A·B·C)·MV 스케일·관측 재현 스크립트
└── docs/                # 실측 결과 JSON(docs/results/) 및 트러블슈팅 리포트
```
