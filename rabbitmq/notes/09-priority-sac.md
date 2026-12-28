# 09. 우선순위, single active consumer, 순서 보장

**한 줄 요약**: 우선순위는 **큐에 머무는 동안** 만 의미가 있다 (consumer 가 붙어 있으면 도착 순서대로 바로 나간다). classic 은 `x-max-priority` 로 켜고 그 이상은 최대값으로 잘리며, quorum 은 4.3+ 에서 인자 없이 0~31 엄격 우선순위다. 순서를 지키며 failover 하려면 **single active consumer(SAC)**, 한 consumer 만 허용하려면 exclusive consumer, 같은 큐를 여럿이 읽는데 특정 consumer 를 우선하려면 consumer priority(`x-priority`).

## 핵심 개념
- **classic 우선순위 큐**: `x-max-priority: n`(1~255, 권장 ≤10). 메시지 `priority` 속성이 n 을 넘으면 n 으로, 없으면 0. 높은 것 먼저, 같은 등급은 FIFO. 전달되는 `priority` 속성 값은 원래 값 그대로 (`test_classic_priority_queue`).
- **consumer 가 붙어 있으면 우선순위 무의미**: 큐가 비어 있고 consumer 가 받을 수 있으면 메시지는 큐에 쌓이지 않고 바로 가므로 도착 순서다 (`test_priority_only_matters_while_queued`). prefetch 를 작게 해서 메시지가 큐에 머물게 해야 우선순위가 작동한다.
- **quorum 큐 우선순위 (4.3+)**: `x-max-priority` 는 무시되고 항상 0~31 의 **엄격** 우선순위. 31 초과는 31 로 취급(같은 등급 FIFO) (`test_quorum_queue_strict_priorities`). 4.0~4.2 는 normal(0~4)/high(≥5) 두 단계였다.
- **single active consumer**: 큐 인자 `x-single-active-consumer: true`. 여러 consumer 가 붙어도 **먼저 붙은 하나** 만 받고(관리 API `consumers[].active`, 큐의 `single_active_consumer_tag`), 그 연결이 끊기면 다음 consumer 가 이어받는다. 순서를 유지하면서 standby 를 두는 패턴 (`test_single_active_consumer_failover_in_order`). SAC 큐에 `exclusive=True` consumer 를 붙이면 `403 ACCESS_REFUSED … in exclusive use`.
- **exclusive consumer**: `basic_consume(exclusive=True)`. 두 번째 consumer 는 `403 ACCESS_REFUSED … exclusive`. 첫 consumer 가 끊기면 큐에 consumer 가 없는 상태가 되어 failover 가 아니다 (`test_sac_and_exclusive_consumer_are_different`).
- **consumer priority**: consume 인자 `x-priority`. 높은 consumer 가 받을 수 있는 한(unacked < prefetch) 낮은 consumer 는 논다. 높은 쪽이 prefetch 를 다 쓰면 그 다음 순위로 흘러간다 (`test_consumer_priority`).
- **순서**: 한 채널로 publish 한 메시지는 큐에 그 순서로 들어가고 consumer 하나면 그대로 온다. 하지만 requeue 된 메시지는 앞으로 돌아오므로 처리 순서는 바뀐다 (`test_ordering_guarantee_and_requeue_break`). consumer 가 여럿이면 병렬이라 순서 보장이 없다 → SAC, 또는 키별 파티셔닝(super stream, 08장).

## 헷갈렸던 점 / 함정
- 우선순위 큐에 prefetch 없이 consumer 를 붙이면 전부 바로 나가서 "우선순위가 안 먹는다" 고 느낀다.
- SAC 의 활성 consumer 는 "먼저 붙은 순서" 이고, 바꾸고 싶으면 consumer priority 를 같이 쓴다 (높은 priority 가 붙으면 활성이 넘어간다).
- quorum 큐 우선순위는 버전마다 다르다 (4.0 두 단계 → 4.3 32 단계). 옛 블로그를 믿지 말고 테스트로 확인.

## 오해 → 실제 (테스트로 확인)
- **오해**: quorum 큐는 priority ≥5 를 "high" 로만 구분하는 두 단계다 (4.0 문서).
  **실제**: 4.4 는 0~31 엄격 우선순위(31 초과는 31) 로 완전히 정렬된다. (`test_quorum_queue_strict_priorities`)
- **오해**: SAC 큐에 exclusive consumer 를 붙이면 406.
  **실제**: `403 ACCESS_REFUSED - queue … in exclusive use`. (`test_sac_and_exclusive_consumer_are_different`)
- 나머지(classic 잘림, consumer 있으면 도착 순, SAC failover, x-priority, exclusive 403) 는 맞았다.

## 대응 테스트
- [tests/test_09_priority_sac.py](../tests/test_09_priority_sac.py)

## 참고
- Priority queues: https://www.rabbitmq.com/docs/priority
- Single active consumer: https://www.rabbitmq.com/docs/consumers#single-active-consumer
- Consumer priorities: https://www.rabbitmq.com/docs/consumer-priority
- Exclusive consumer: https://www.rabbitmq.com/docs/consumers#exclusivity
- 4.0 quorum 큐 변화 (두 단계 우선순위): https://www.rabbitmq.com/blog/2024/08/28/quorum-queues-in-4.0
