# ADR 001. 처리 이력의 중복을 막고 재처리 상태를 따로 남긴다

상태: 채택 · 현재 구현을 기준으로 정리

## 배경

수집기가 같은 DB 변경을 다시 보낸 경우와 같은 레코드가 한 번 더 바뀐 경우는 구분해야 한다. 적재 실패 후 재처리를 요청한 것과 실제 다시 보낸 것도 다르다.

## 결정

수집기·테이블·기본 키·원본 로그 위치(LSN)·변경 종류 등으로 이벤트 ID를 만들고, PostgreSQL 처리 이력에 같은 ID를 한 번만 등록한다. 재처리 요청은 따로 기록하고, Kafka에 다시 보내는 경로에서는 브로커 응답을 받은 뒤 발행 완료로 기록한다.

## 대안과 장단점

- 레코드 기본 키만 쓰면 같은 행의 다음 변경도 중복으로 취급할 수 있다. 원본 메타데이터를 함께 쓰되, 중복 판단은 ID를 구성하는 필드에 한정된다.
- 재처리 요청을 곧바로 발행 완료로 처리하면 전송이 실패했는지 알 수 없다. 상태를 나누면 재처리 요청과 발행 완료를 구분할 수 있다. 다만 Kafka 전송은 성공하고 DB 기록만 실패하면, 이력만으로 전송 여부를 확정할 수 없다.

## 확인 근거

[이벤트 ID 구현](../../backend/src/main/java/com/example/cdcplatform/event/CdcEventId.java) · [처리 이력 중복 등록 테스트](../../backend/src/test/java/com/example/cdcplatform/ledger/CdcEventLedgerRepositoryTest.java) · [재발행 코드](../../backend/src/main/java/com/example/cdcplatform/retry/KafkaRetryEventPublisher.java) · [재처리·내장 Kafka 검증 범위](../runbooks/control-plane-smoke.md#scope)

중복 방지 범위는 처리 이력 테이블이다. 수집·처리 관리·로컬 적재는 각각 검증했고, 전 구간의 단 한 번 전달을 보장하지 않는다.

[README의 설계 설명](../../README.md#설계-선택과-이유)
