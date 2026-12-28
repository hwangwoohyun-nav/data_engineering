# 05. Publisher confirm 과 트랜잭션

**한 줄 요약**: publish 는 응답이 없으므로 "브로커가 받았다" 를 알려면 채널을 **confirm 모드** 로 바꿔 `Basic.Ack`(delivery tag 번호) 를 받는다. ack 는 "브로커가 책임졌다(영속이면 디스크에 썼다)" 이지 "큐에 들어갔다" 가 아니라서 unroutable 도 ack 된다 (`mandatory` 의 return 과 같이 봐야 한다). AMQP 트랜잭션(`tx_*`) 도 있지만 메시지마다 commit 하면 confirm 배치보다 10배쯤 느리고 같은 채널에서 confirm 과 섞을 수 없다.

## 핵심 개념
- **confirm 모드**: `confirm_delivery(callback)` 뒤 publish 마다 채널 단위 번호(1부터) 가 붙고, 브로커가 `Basic.Ack(delivery_tag, multiple)` 로 확인한다. `multiple=True` 면 그 번호까지 전부. pika 1.5 는 `basic_publish(on_publish=cb)` 로 그 publish 의 번호를 알려준다 (`next_publish_seq_no` 를 publish 뒤에 읽으면 IOLoop 스레드에서 나중에 올라가므로 틀릴 수 있다). confirm 전엔 `next_publish_seq_no` 가 None (`test_confirms_ack_delivery_tags_in_order`).
- **ack 의 의미**: 라우팅과 무관. `mandatory=True` 인 unroutable 메시지는 `Basic.Return` **다음에** `Basic.Ack` 가 온다. mandatory 가 없으면 그냥 ack (`test_unroutable_is_returned_then_acked`). 영속 메시지 + durable 큐면 ack 는 디스크 fsync 뒤에 온다 — 그래서 confirm 받은 영속 메시지는 `docker kill -s KILL` 뒤에도 남고 비영속은 사라진다 (`test_confirmed_persistent_message_survives_kill`). nack 는 큐 내부 오류 같은 드문 경우에만 온다.
- **트랜잭션**: `tx_select` 뒤 publish/ack 는 `tx_commit` 까지 보류, `tx_rollback` 은 버린다. commit 전엔 큐에 보이지 않는다. **rollback 된 ack 는 메시지를 requeue 하지 않는다** — unacked 로 남아 다시 ack 하거나 채널을 닫아야 한다. 같은 채널에서 tx 와 confirm 을 섞으면 `406 PRECONDITION_FAILED` (`test_transactions_with_blocking_connection`).
- **성능**: 메시지마다 `tx_commit` 하면 왕복이 하나씩 추가되므로 confirm 을 켜고 한꺼번에 보내고 마지막 tag 까지 기다리는 배치 방식보다 10배 느렸다 (300건 0.06s vs 0.01s, `test_tx_per_message_is_much_slower_than_confirm_batch`). 공식 문서도 "트랜잭션은 처리량을 250배까지 떨어뜨릴 수 있다" 고 쓴다.
- **pika 1.5**: 스레드 안전 `Connection` 의 `Channel` 에는 `tx_select/commit/rollback` 이 없다. 트랜잭션이 꼭 필요하면 deprecated `BlockingConnection` 을 쓴다.

## 패턴
- "최소 한 번" 을 보장하는 producer: `delivery_mode=2` + durable 큐 + confirm 모드 + (라우팅 확인이 필요하면) `mandatory` + return 콜백. ack 못 받은 tag 는 재전송 (중복 가능 → consumer 멱등).
- 배치: N 건 publish → 마지막 tag 의 ack 를 기다림. 스트리밍: 미확인 tag 창(window) 을 두고 ack 올 때마다 밀기.

## 헷갈렸던 점 / 함정
- `on_publish` 콜백은 **IOLoop 스레드** 에서 불리므로 빨리 끝나야 한다 (리스트 append 정도).
- confirm 콜백에는 ack/nack 구분 메서드가 따로 없다. `isinstance(frame.method, pika.spec.Basic.Ack)` 로 가른다.
- `docker kill` 뒤 `docker start` 한 직후 포트는 열려도 핸드셰이크가 실패한다. 연결 + 관리 API 200 을 같이 기다린다.

## 오해 → 실제 (테스트로 확인)
- 예측(ack 번호 순서·multiple, Return 뒤 Ack, rollback 은 ack 를 버리되 requeue 안 함, 섞으면 406, tx 가 훨씬 느림, confirm 된 영속 메시지는 kill 생존) 이 모두 맞았다. 다만 pika 1.5 `Connection` 에 `tx_*` 가 없는 건 몰랐다 → BlockingConnection 사용.

## 대응 테스트
- [tests/test_05_publisher_confirms.py](../tests/test_05_publisher_confirms.py) (마지막 테스트가 `docker kill -s KILL` 뒤 `docker start` 한다)

## 참고
- Publisher confirms: https://www.rabbitmq.com/docs/confirms#publisher-confirms
- 튜토리얼 7 (confirm 전략 3가지): https://www.rabbitmq.com/tutorials/tutorial-seven-python
- 신뢰성 가이드: https://www.rabbitmq.com/docs/reliability
- AMQP 트랜잭션 (semantics): https://www.rabbitmq.com/docs/semantics
