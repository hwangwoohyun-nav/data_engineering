# 06. Quorum queue

**한 줄 요약**: quorum queue 는 **Raft 복제 로그** 위에 만든 큐다. 항상 durable 이고 메시지는 `delivery_mode` 와 무관하게 **전부 영속**, exclusive/auto-delete 는 불가. 재전달 횟수를 `x-delivery-count` 로 세어 기본 **20번** 을 넘기면 버리거나 DLX 로 보낸다(poison message). 4.3 부터 `basic.nack` 은 "명시적 반납" 이라 이 카운트에 안 잡히고(`x-acquired-count` 만 증가) `basic.reject`/연결 끊김만 잡힌다.

## 핵심 개념
- **선언**: `arguments={"x-queue-type": "quorum"}` + `durable=True`. `exclusive`/`auto_delete` 는 `406 … quorum queues`. `durable=False` 는 종류를 보기 전에 transient 검사(541, 연결 닫힘) 에 걸린다 (`test_quorum_queue_declaration_rules`). 관리 API 에 `leader`/`members` 가 보인다 (단일 노드라 둘 다 이 노드).
- **메시지 영속**: `delivery_mode=1`/None 으로 보내도 재시작 뒤 전부 남고 플래그 값은 그대로 돌려준다 (`test_quorum_messages_are_always_persistent`). classic 과 가장 큰 차이.
- **Raft 커밋 뒤에 보인다**: publish 직후 `basic_get` 이 `(None, None, None)` 일 수 있다. 테스트는 `passive` 선언의 `message_count` 로 기다린다 (`ready` 헬퍼).
- **두 카운터 (4.3+)** (`test_nack_requeue_counts_acquired_not_delivery`, `test_reject_and_connection_loss_count_as_failed_delivery`):
  | 되돌린 방법 | `x-acquired-count` | `x-delivery-count` (delivery-limit 기준) |
  |---|---|---|
  | `basic.nack(requeue=True)` | +1 | 그대로 (무한 반납 가능) |
  | `basic.reject(requeue=True)` | +1 | +1 |
  | 채널/연결 끊김으로 requeue | +1 | +1 |
  첫 전달엔 두 헤더가 없고 재전달부터 1, 2, … 와 `redelivered=True`.
- **delivery limit**: 기본 20 (4.0+). `x-delivery-limit` 로 바꾸고 `-1` 이면 무제한. 한도 n 이면 첫 전달 + 재전달 n 번까지 오고 그 다음 실패에서 사라진다 (`test_default_delivery_limit_is_20`). 기본값은 큐 arguments 에 나타나지 않는다.
- **DLX 로 가는 poison message**: `x-dead-letter-exchange` 가 있으면 드롭 대신 dead-letter. 헤더 `x-death[0]` = `{reason: "delivery_limit", queue, count: 1, exchange: ""}`, `x-first-death-reason/queue`, 그리고 `x-delivery-count`/`x-acquired-count` 는 한도를 넘긴 실패까지 센 **limit+1** (`test_delivery_limit_dead_letters_with_x_death`).
- **CLI**: `rabbitmq-queues quorum_status <q>` (Raft 상태 leader/follower, voter), `check_if_node_is_quorum_critical` (`test_quorum_status_cli`).
- **vhost 기본 큐 종류**: `PUT /api/vhosts/<v> {"default_queue_type": "quorum"}` 이면 인자 없는 선언이 quorum 이 되고 arguments 에 `x-queue-type` 이 채워진다. 명시한 인자가 우선 (`test_vhost_default_queue_type`).
- **purge/delete**: purge 는 unacked 를 제외한 개수, delete 는 남은 개수를 돌려준다 (`test_quorum_queue_purge_and_delete_counts`).

## 헷갈렸던 점 / 함정
- 4.2 이하에서 nack-requeue 로 poison message 를 걸러내던 consumer 는 4.3 부터 **무한 재전달** 된다. `basic.reject` 로 바꾸거나 애플리케이션이 `x-acquired-count` 를 본다.
- 2020년대 초 문서/블로그의 "x-delivery-count 는 모든 requeue 에 증가" 는 4.3 이전 이야기다.
- quorum 큐는 메모리/디스크를 classic 보다 더 쓰고 Raft 왕복이 있어 지연이 조금 더 크다. 그래도 4.x 의 권장 기본이고, 클러스터(11장) 에서 진가가 나온다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `durable=False` + quorum 은 `406 … must be durable`.
  **실제**: transient 검사가 먼저라 `541` 로 연결이 닫힌다. (`test_quorum_queue_declaration_rules`)
- **오해**: `basic.nack(requeue=True)` 를 반복하면 `x-delivery-count` 가 1, 2, … 올라가고 한도에서 버려진다.
  **실제**: 4.3+ 에선 nack 은 `x-acquired-count` 만 올리고 한도에 안 잡힌다. reject/연결 끊김만 센다. (`test_nack_requeue_counts_acquired_not_delivery`)
- **오해**: 관리 API 큐 정보에 effective `delivery_limit` 가 보인다.
  **실제**: 기본값은 어디에도 안 보이고 동작(21번째에 드롭) 으로만 확인된다. (`test_default_delivery_limit_is_20`)
- **오해**: DLX 로 간 메시지의 `x-delivery-count` 는 limit 과 같다.
  **실제**: limit+1 (한도를 넘긴 실패까지 센다). (`test_delivery_limit_dead_letters_with_x_death`)
- **오해**: publish 직후 `basic_get` 은 항상 메시지를 준다.
  **실제**: quorum 큐는 Raft 커밋 전이면 비어 있다. (`ready` 헬퍼)

## 대응 테스트
- [tests/test_06_quorum_queues.py](../tests/test_06_quorum_queues.py) (마지막 테스트가 `docker restart` 한다)

## 참고
- Quorum queues: https://www.rabbitmq.com/docs/quorum-queues
- Poison message / delivery count 표: https://www.rabbitmq.com/docs/quorum-queues#poison-message-handling
- 4.3 릴리스 (acquired-count 도입): https://blog.rabbitmq.com/blog/2026/04/23/rabbitmq-4.3-release
- `rabbitmq-queues`: https://www.rabbitmq.com/docs/man/rabbitmq-queues.8
- vhost default queue type: https://www.rabbitmq.com/docs/vhosts#default-queue-type
