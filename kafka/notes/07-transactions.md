# 07. 트랜잭션과 exactly-once

**한 줄 요약**: 트랜잭션 producer 는 여러 파티션에 쓴 메시지들과 **consumer 오프셋 커밋** 을 하나로 묶어 commit/abort 한다. abort 된 메시지도 디스크에는 남지만 `isolation.level=read_committed` consumer 에게는 안 보이고, 열린 트랜잭션은 그 뒤의 모든 메시지를 (트랜잭션이 아닌 것까지) 가린다. "consume → transform → produce" 를 이걸로 묶으면 재시작해도 출력이 중복되지 않는다.

## 핵심 개념
- **API**: `transactional.id` 설정 → `init_transactions()` 한 번 → `begin_transaction()` / `produce...` / `commit_transaction()` 또는 `abort_transaction()`. begin 없이 produce 하면 `_STATE` 예외.
- **마커가 오프셋을 먹는다**: c1(0) c2(1) [commit 마커 2] a1(3) a2(4) [abort 마커 5] c3(6) [commit 마커 7] → HW 8. read_committed consumer 가 받는 오프셋은 `[0, 1, 6]`. **오프셋이 연속이 아니어도 정상**이다. 마커는 control record 라 consumer 에게 전달되지 않는다.
- **`isolation.level`**: librdkafka 기본은 `read_committed`. `read_uncommitted` 는 abort 된 a1, a2 도 읽는다.
- **LSO(last stable offset)**: read_committed consumer 는 "가장 오래된 열린 트랜잭션의 첫 오프셋" 까지만 읽는다. 열린 트랜잭션 뒤에 트랜잭션 아닌 producer 가 쓴 `plain` 도 커밋될 때까지 안 보인다. 느린 트랜잭션 하나가 파티션 전체를 막는다 (`transaction.timeout.ms` 뒤 브로커가 abort).
- **Fencing**: 같은 `transactional.id` 로 새 producer 가 `init_transactions()` 하면 epoch 이 올라가고 옛 producer 는 다음 브로커 호출에서 `_FENCED`(fatal) 를 받는다. 옛 producer 의 열린 트랜잭션은 abort 된다. 그래서 `transactional.id` 는 "재시작해도 같은 역할(예: 입력 파티션)" 에 고정한다.
- **consume-transform-produce**: `send_offsets_to_transaction(consumer.position(assignment), consumer.consumer_group_metadata())` 로 입력 오프셋 커밋을 트랜잭션에 넣는다. commit 하면 출력 5개 + 오프셋 5 가 함께, abort 하면 둘 다 롤백(오프셋 5 그대로, 출력 안 보임). consumer 는 `enable.auto.commit=false` 여야 한다.
- **abort 는 로컬 큐를 purge 한다**: 아직 안 보낸 메시지는 abort 때 버려져 브로커에 가지도 않는다. 파티션이 트랜잭션에 등록된 적이 없으면 abort 마커조차 안 남는다.

## 실습 순서
```bash
cd kafka && docker compose up -d --wait
uv run pytest tests/test_07_transactions.py -v
docker exec learn-kafka /opt/kafka/bin/kafka-dump-log.sh --files /var/lib/kafka/data/<토픽>-0/00000000000000000000.log   # isTransactional/isControl 열
docker exec learn-kafka /opt/kafka/bin/kafka-transactions.sh --bootstrap-server localhost:9092 list
```

## 헷갈렸던 점 / 함정
- 핵심 질문 "abort 한 메시지는 디스크에 있나?" 의 답은 **보내진 것만**. 첫 테스트는 flush 없이 abort 해서 a1, a2 가 로그에 없었다(오프셋 `[0,1,3]`). flush 뒤 abort 해야 `[0,1,6]`.
- Fencing 은 "다음 브로커 호출" 에서 드러난다. 옛 producer 가 아무 파티션에도 안 쓴 채 `commit_transaction()` 하면 로컬에서 끝나 에러가 안 난다. produce 한 게 있어야 `_FENCED`.
- 테스트의 `__consumer_offsets` 와 `__transaction_state` 내부 토픽은 단일 브로커라 RF=1 로 두었다 (compose 의 `KAFKA_TRANSACTION_STATE_LOG_*`). 운영에선 3/2.
- 트랜잭션은 **producer 재시작을 넘어선 중복 방지** 를 준다. 06장 멱등은 한 producer 세션 안의 재시도 중복만 막는다.

## 오해 → 실제 (테스트로 확인)
- **오해**: abort 한 메시지도 디스크에 있다.
  **실제**: `abort_transaction()` 은 로컬 큐를 purge 한다. flush 된 것만 디스크에 남고 read_uncommitted 로 읽힌다. (`test_abort_purges_messages_still_in_the_local_queue`, `test_commit_and_abort_are_visible_only_to_read_uncommitted`)
- 맞은 예측: 마커가 오프셋을 차지해 `[0,1,6]`, LSO 가 뒤의 plain 메시지까지 가림, 같은 id 는 fencing, 오프셋 커밋이 트랜잭션과 함께 롤백.

## 스스로 답해볼 질문
1. 입력 토픽 파티션 12개를 consumer 3개로 읽어 출력 토픽에 쓰는 EOS 파이프라인에서 `transactional.id` 를 어떻게 정해야 하나? 리밸런스로 파티션이 옮겨 가면?
2. read_committed consumer 의 lag 이 갑자기 안 줄어든다. 트랜잭션 관점에서 1순위 의심은?
3. 출력이 Kafka 가 아니라 DB 라면 트랜잭션으로 exactly-once 가 되나? 안 되면 무엇으로?

## 대응 테스트
- [tests/test_07_transactions.py](../tests/test_07_transactions.py)

## 참고
- 트랜잭션 설계 (KIP-98): https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging
- librdkafka 트랜잭션 API: https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#transactional-producer
- `isolation.level`, `transactional.id`, `transaction.timeout.ms`: https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
