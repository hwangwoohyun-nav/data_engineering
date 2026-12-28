# 04. Consumer: ack, prefetch, 재전달

**한 줄 요약**: 큐의 메시지는 consumer 가 **ack 해야** 지워진다. `auto_ack` 면 받는 순간 지워져 처리 중 죽으면 유실(at-most-once), 수동 ack 면 채널/연결이 끊길 때 **unacked 메시지가 큐 앞자리로 돌아와** `redelivered=True` 로 다시 온다(at-least-once). prefetch(QoS) 가 없으면 브로커는 ack 여부와 상관없이 consumer 들에게 라운드로빈으로 **전부 밀어넣는다**.

## 핵심 개념
- **basic_get vs basic_consume**: get 은 폴링(비어 있으면 `(None, None, None)`), consume 은 push 등록이라 나중에 들어온 메시지도 콜백으로 온다 (`test_basic_get_is_polling_consume_is_push`). 처리량은 consume 이 압도적이고 get 은 디버깅/테스트용.
- **auto_ack 유실**: `auto_ack=True` 로 받은 직후 연결을 닫으면 메시지는 없다 (`test_auto_ack_loses_message_if_consumer_dies`).
- **unacked 는 채널에 묶인다**: 채널만 닫혀도 그 채널의 unacked 메시지 전부가 ready 로 돌아간다. 돌아온 메시지는 **원래 위치(앞)** 에 놓여 새 메시지보다 먼저 재전달되고 `redelivered=True` (`test_unacked_message_is_requeued_on_channel_close`). `basic_cancel` 은 **이미 전달된 메시지를 되돌리지 않는다** — ack 하거나 채널을 닫아야 한다.
- **ack/nack/reject** (`test_ack_nack_reject_semantics`): `basic_ack(tag, multiple=True)` 는 그 tag 까지 전부. `basic_reject(tag, requeue)` 는 하나, `basic_nack(tag, multiple, requeue)` 는 RabbitMQ 확장으로 여러 개. `requeue=False` 면 버려진다(DLX 가 있으면 그리로, 07장). 모르는 tag 를 ack 하면 `406 PRECONDITION_FAILED unknown delivery tag` 로 채널이 닫힌다. delivery_tag 는 채널별로 1부터 증가.
- **prefetch 없음 = 라운드로빈 밀어넣기**: consumer 가 ack 를 전혀 안 해도 절반을 받아 간다 (`test_round_robin_without_prefetch`). 느린 consumer 가 메시지를 쥐고 있으면 빠른 consumer 는 논다.
- **`basic_qos(prefetch_count=n)`**: consumer 당 unacked 상한. 느린 consumer 는 1개에서 멈추고 나머지는 빠른 쪽이 가져간다 (`test_prefetch_limits_unacked_per_consumer`). 기본은 0(무제한) 이라 **운영에선 거의 항상 설정** 한다. 관리 API `consumers` 의 `prefetch_count` 로 확인.
- **global QoS 는 deprecated**: `global_qos` 는 4.4 에서 `denied_by_default`. 그런데 `basic_qos(global_qos=True)` 는 거부되지 않고 `QosOk` 를 받으며 **consumer 별 prefetch 로 강등** 되고, 노드 로그에 error 한 줄(노드당 한 번) 을 남긴다 (`test_global_qos_is_deprecated_and_downgraded`). `rabbitmqctl list_deprecated_features` 로 단계(permitted/denied/removed) 를 본다.
- **브로커 쪽 cancel**: 큐가 지워지면 브로커가 `Basic.Cancel` 을 보낸다 (`add_on_cancel_callback`). 채널은 산다. 클라이언트 `basic_cancel` 뒤의 메시지는 큐에 남는다 (`test_consumer_cancel_from_broker`).

## 헷갈렸던 점 / 함정
- "consumer 하나가 메시지 1개를 받고 ack 안 한 상태" 를 만들려면 **prefetch 를 1 로** 해야 한다. 안 그러면 큐의 메시지가 전부 그 consumer 로 밀려 들어가 전부 unacked 가 된다.
- unacked 통계(`messages_unacknowledged`) 는 관리 API 에서 몇 초 늦게 반영된다. `wait_for` 로.
- 관리 HTTP API 호출마다 브로커 로그에 `User 'learn' authenticated successfully` 가 남는다. 로그를 검사할 때 잡음이 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `consume_n` 으로 1개 받고 cancel 하면 나머지 2개는 ready 로 남는다.
  **실제**: prefetch 가 없어 3개가 한꺼번에 전달돼 전부 unacked. cancel 은 전달된 메시지를 되돌리지 않는다. (`test_unacked_message_is_requeued_on_channel_close`)
- **오해**: `global_qos` 가 denied_by_default 이니 `basic_qos(global=True)` 는 채널 오류(540/406) 로 거부된다.
  **실제**: `QosOk` 를 받고 consumer 별 prefetch 로 처리되며 로그에만 error 가 남는다. (`test_global_qos_is_deprecated_and_downgraded`)
- 나머지(auto_ack 유실, requeue 는 앞자리·redelivered, prefetch 없는 라운드로빈) 는 맞았다.

## 대응 테스트
- [tests/test_04_consumers.py](../tests/test_04_consumers.py)

## 참고
- Consumers: https://www.rabbitmq.com/docs/consumers
- Consumer acknowledgements, prefetch: https://www.rabbitmq.com/docs/confirms#consumer-acknowledgements , https://www.rabbitmq.com/docs/consumer-prefetch
- Deprecated features (global_qos): https://www.rabbitmq.com/release-information/deprecated-features-list
- pika Channel (thread-safe): https://pika.readthedocs.io/en/stable/modules/adapters/thread_safe/
