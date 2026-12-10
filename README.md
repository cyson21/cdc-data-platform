# CDC Data Platform

[![CI](https://github.com/cyson21/cdc-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/cyson21/cdc-data-platform/actions/workflows/ci.yml)

데이터베이스에서 추가·수정·삭제된 기록을 수집하고, 처리 실패와 재처리 이력을 남기는 프로토타입입니다. Debezium으로 변경을 수집하는 구간, PostgreSQL로 처리 이력을 관리하는 구간, 로컬 파일에 저장하는 구간을 각각 구현하고 검증했습니다. 처리 이력 테이블에서 같은 이벤트 ID가 중복 등록되지 않도록 했습니다.

[이벤트 ID 구현](backend/src/main/java/com/example/cdcplatform/event/CdcEventId.java) · [재처리 상태 테스트](backend/src/test/java/com/example/cdcplatform/resilience/SinkFailureReplayFlowTest.java) · [로컬 수집 검증](docs/runbooks/local-cdc-smoke.md)

[구현과 검증 범위 요약](docs/portfolio/one-pager.md)

## 풀려던 문제

Debezium은 재시작되거나 같은 변경을 다시 보내면서 이벤트가 중복될 수 있습니다. 적재에 실패했을 때 기록이 남지 않으면 무엇을 다시 돌려야 할지도 모릅니다. 그래서 원본 LSN과 테이블·기본 키·변경 종류 등의 메타데이터로 이벤트 ID를 만들고, 처리 이력 테이블로 중복을 막고, 실패 원인과 재시도 상태를 남기게 했습니다.

## 구조

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/readme-architecture-light.svg">
  <img alt="DB 변경 수집·처리·적재: 아래 세 구간은 각각 구현하고 검증했습니다. 세 구간을 자동으로 연결하지 않았고, 각 구간을 따로 검증했습니다." src="docs/assets/readme-architecture-dark.svg">
</picture>

| 부분 | 흐름 | 확인한 것 |
|---|---|---|
| 변경 수집 | PostgreSQL -> Debezium -> Kafka 원본 토픽 | INSERT, UPDATE, DELETE 종류와 LSN, 오프셋이 그대로 남는지 |
| 처리 관리 | 고정 입력 -> 표준 이벤트 변환 -> 중복 방지, 재처리 | Spring 서비스와 PostgreSQL 상태 |
| 로컬 적재 | 표준 이벤트 -> 로컬 파일 저장 -> 조회용 데이터 | JSONL 저장 키와 직렬화, 로컬 결과 |

- 이벤트 ID는 수집기, 스키마, 테이블, 기본 키, LSN, 변경 종류를 합쳐서 만듭니다.
- 같은 이벤트 ID는 처리 이력 테이블에 한 번만 등록됩니다.
- 재처리 요청, 재발행, 실패 원인을 각각 다른 상태로 저장해서, 복구를 요청한 것과 실제로 다시 보낸 것을 구분합니다.

## 설계 선택과 이유

- **같은 변경인지 원본 기록으로 판단합니다.** 테이블과 기본 키, 원본 로그의 위치(LSN), 변경 종류 등을 조합해 이벤트 ID를 만듭니다. 같은 이벤트 ID는 처리 이력 테이블에 한 번만 등록됩니다.
- **재처리 요청과 실제 재발행을 따로 기록합니다.** 다시 보내 달라는 요청이 있었는지, 전송까지 끝났는지, 아니면 실패했는지를 구분합니다.

[설계 결정 기록(ADR): 같은 변경은 한 번 기록하고 재처리 상태는 따로 남긴다](docs/adr/001-event-identity-and-replay.md)

## 실패 상황별 결과

| 상황 | 결과 |
|---|---|
| 같은 변경이 다시 들어옴 | 같은 이벤트 ID로 알아보고 처리 이력은 한 번만 남습니다 |
| 적재 실패 | 원인과 실패, 재처리, 재시도 상태를 따라갈 수 있습니다 |
| 데이터가 늦거나 빠짐 | 정해 둔 품질 기준으로 상태와 측정값을 기록합니다 |
| 로컬 적재를 다시 실행 | 같은 저장 키와 JSONL 구조를 유지합니다 |
| 로컬 수집기 재시작 | 재시작 전후의 변경 종류와 LSN을 확인했고, 이 시나리오에서 수집 이벤트의 누락과 중복은 0건이었습니다 |

## 검증과 한계

### 확인한 방법

| 검증 | 확인한 내용 |
|---|---|
| 변경 수집 | Docker 환경에서 지원자 데이터 INSERT, UPDATE, DELETE의 종류, LSN, 오프셋 확인 |
| 표준 이벤트 처리 | 고정 입력을 표준 이벤트로 바꾸고, 같은 이벤트 ID가 두 번 기록되지 않는지 확인 |
| 적재 실패 재처리 | PostgreSQL에 실패·재처리·재시도 상태가 기록되고, 같은 이벤트 ID의 처리 이력이 중복 등록되지 않는지 확인 |
| 데이터 품질 | 누락, 중복, 최신성, 원본 지연 값으로 상태를 판정 |
| 로컬 파일 저장 | 표준 이벤트가 정해진 키의 JSONL 파일로 저장되는지, 조회용 데이터가 맞는지 확인 |

지금은 변경 수집 토픽을 처리 관리 쪽이 계속 소비하거나, 처리 결과가 로컬 적재로 자동으로 넘어가지는 않습니다. 위 결과는 각 부분 안에서만 확인한 것입니다.

### 대표 코드와 테스트

- 코드: [CanonicalIngestService](backend/src/main/java/com/example/cdcplatform/event/CanonicalIngestService.java) - 입력을 표준 이벤트로 바꾸고, 이벤트 ID를 만들고, 처리 이력으로 중복을 막습니다.
- 테스트: [CanonicalIngestServiceTest](backend/src/test/java/com/example/cdcplatform/event/CanonicalIngestServiceTest.java) - create, update, delete 변환과 같은 이벤트가 다시 왔을 때를 확인합니다.

변경 수집, 처리 관리, 로컬 적재는 따로 검증했으며 자동으로 연결하지 않았습니다. `lakehouse/out/`은 실행할 때마다 새로 만드는 로컬 결과물입니다. AWS S3·Athena와 Trino 기반 Iceberg는 검증 결과가 없습니다.

## 실행

### 로컬 회귀 테스트 (non-cloud)

Docker 없이 관리 API, 서비스, 로컬 파일 저장을 빠르게 테스트합니다. `pom.xml`과 CI는 Java 21을 사용하며, 아래 명령은 Debezium·Kafka·PostgreSQL Testcontainers와 전체 Compose 스택을 실행하지 않습니다. 클래스 목록의 정본은 [`tools/ci_coverage_scopes.py`](tools/ci_coverage_scopes.py)입니다.

```bash
mvn -B -ntp -f backend/pom.xml clean test \
  -Dtest=CdcDataPlatformApplicationTest,CanonicalIngestControllerTest,CanonicalIngestServiceTest,CdcEventIdTest,DebeziumEnvelopeTest,ConnectorHealthControllerTest,ConnectorHealthHttpControllerTest,ConnectorHealthServiceTest,LocalLakehouseObjectSinkTest,PipelineQualityControllerTest,PipelineQualityServiceTest,ReplayRequestControllerTest,RetryEventControllerTest

python3 -m unittest \
  tools.tests.test_portfolio_evidence \
  tools.tests.test_cdc_smoke_fixture \
  tools.tests.test_lakehouse_smoke \
  tools.tests.test_ci_coverage_scopes
```

`tools.tests.test_project_audit`는 gitignore된 `TODO.md`와 로컬 proof 산출물에 의존하므로 CI 기본 경로에 포함하지 않습니다.

CI는 위 non-cloud 검증과 PostgreSQL Testcontainers 검증을 별도 job으로 분리합니다. AWS Athena/dbt-athena는 opt-in 환경 변수 없이는 실행되지 않습니다.

### Testcontainers 회귀 테스트

PostgreSQL Testcontainers가 필요한 JDBC·Flyway·복구 경로만 별도로 실행합니다. Docker daemon이 필요합니다.

```bash
mvn -B -ntp -f backend/pom.xml clean test \
  -Dtest=ConnectorHealthRepositoryTest,CdcEventLedgerRepositoryTest,PipelineQualityCheckRepositoryTest,PipelineQualitySlaRepositoryTest,ReplayRequestServiceTest,KafkaRetryEventPublisherTest,RecoveryRunServiceTest,SinkFailureReplayFlowTest,RetryEventServiceTest,SchemaMigrationTest
```

### 독립 실행 환경 테스트

PostgreSQL, Kafka, Debezium 실험은 따로 띄우고 끝나면 정리합니다. CI에서는 돌리지 않습니다.

```bash
(
  set -e
  trap 'docker compose --project-name cdc-data-platform -f infra/local/docker-compose.yml down' EXIT
  ./tools/runner/cdc-smoke docker-preflight
  ./tools/runner/cdc-smoke applicant-change-capture
)
```

```bash
./tools/runner/lakehouse-smoke object-storage-sink
./tools/runner/lakehouse-smoke mart-result-validation
```

전제와 정리 절차는 [Local CDC Smoke](docs/runbooks/local-cdc-smoke.md)와 [Lakehouse Smoke](docs/runbooks/lakehouse-smoke.md)를 따릅니다.
