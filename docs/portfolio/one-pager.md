# CDC Data Platform 구현 요약

PostgreSQL의 데이터 변경을 이벤트로 다루는 Java 21 프로토타입입니다. 변경을 수집하는 구성, 처리 이력을 관리하는 API, 로컬 파일로 저장하는 구성으로 나눴습니다.

## 어떤 문제를 다뤘나

같은 변경 이벤트가 다시 들어오거나 처리 도중 실패할 수 있습니다. 원본 변경을 식별할 수 있어야 중복 기록을 막고, 어떤 이벤트가 재처리 대상인지 추적할 수 있습니다.

- 원본 수집기, 스키마, 테이블, 기본 키, LSN, 변경 종류를 조합해 [이벤트 ID를 만듭니다](../../backend/src/main/java/com/example/cdcplatform/event/CdcEventId.java).
- PostgreSQL 처리 이력 테이블에서 같은 이벤트 ID를 중복 등록하지 않습니다. [저장소 통합 테스트](../../backend/src/test/java/com/example/cdcplatform/ledger/CdcEventLedgerRepositoryTest.java#L42)에서 같은 이벤트를 두 번 넣으면 두 번째 등록을 거절하는지 확인합니다.
- 재처리를 요청한 상태와 재시도 발행 상태를 구분해 기록합니다. [재처리 상태 테스트](../../backend/src/test/java/com/example/cdcplatform/resilience/SinkFailureReplayFlowTest.java#L65)는 준비한 실패 데이터로 상태 전환과 원본 메타데이터 보존을 확인합니다.
- 로컬 파일 저장은 표준 이벤트를 JSONL로 쓰는 경로를 따로 두었습니다. [파일 저장 테스트](../../backend/src/test/java/com/example/cdcplatform/lakehouse/LocalLakehouseObjectSinkTest.java)는 테스트 입력의 저장 키, JSONL 내용과 원본 메타데이터를 확인합니다.

## 검증 범위

이 요약은 코드와 개별 테스트가 다루는 범위를 정리합니다. 수집부터 적재까지 이어지는 전체 전달, 장애 복구 시간, 운영 부하와 클라우드 서비스의 검증 결과는 포함하지 않습니다.

로컬 실행 방법과 테스트 분류는 [저장소 README](../../README.md#실행)에서 확인할 수 있습니다.
