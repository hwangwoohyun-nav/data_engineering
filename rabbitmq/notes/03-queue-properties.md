# 03. 큐와 메시지 속성

**한 줄 요약**: 큐의 생존은 `durable`(재시작 생존) / `exclusive`(연결과 함께) / `auto_delete`(마지막 consumer 와 함께) 세 플래그가 정하고, **메시지의 생존은 메시지마다** `delivery_mode=2`(persistent) 로 따로 정한다. durable 큐에 있어도 비영속 메시지는 재시작하면 사라진다. 같은 이름을 다른 속성으로 재선언하면 406.

## 핵심 개념
- **exclusive 큐**: 선언한 연결만 쓸 수 있고(다른 연결은 `405 RESOURCE_LOCKED`), 연결이 닫히면 삭제된다. `queue=""` 로 선언하면 서버가 `amq.gen-…` 이름을 준다 (`test_server_named_and_exclusive_queue`). RPC 응답 큐 패턴.
- **auto_delete 큐**: **마지막 consumer 가 떠날 때** 삭제. consumer 가 한 번도 붙지 않았으면 메시지가 있어도 남는다 (`test_auto_delete_queue_goes_with_last_consumer`). durable 과 함께 쓸 수 있다.
- **재선언 규칙**: 같은 이름 + 같은 속성은 멱등(현재 message/consumer 수를 돌려줌). durable/auto_delete/arguments 가 다르면 `406 PRECONDITION_FAILED inequivalent arg …`. 큐 종류(`x-queue-type`) 도 arguments 라 바꿀 수 없다 — 바꾸려면 지우고 다시 만든다. `amq.` 접두어는 예약(403), 이름은 255 바이트까지 (`test_redeclare_mismatch_and_reserved_names`).
- **purge/delete**: `queue_purge` 는 지운 개수를 돌려준다 (unacked 메시지는 안 지움). `queue_delete(if_empty=True)` 는 메시지가 있으면 406 "not empty", `if_unused=True` 는 consumer 가 있으면 406 "in use" (`test_purge_and_conditional_delete`).
- **arguments**: `x-max-length`, `x-message-ttl` 등 `x-` 인자는 관리 API 에 그대로 보인다. **오타는 잡아 주지 않는다** (`x-max-lenght` 도 저장만 됨). `x-queue-type` 을 안 주면 브로커가 `default_queue_type`(classic) 을 채워 넣어 arguments 에 나타난다 (`test_queue_arguments_visible_in_api`).
- **영속 메시지는 메시지 단위**: `delivery_mode=2` 만 디스크에 영속. properties 를 안 주면 `delivery_mode=None` = 비영속. 관리 API 의 `messages_persistent` 로 센다 (`test_persistent_flag_is_per_message`). 브로커 재시작 뒤 durable 큐에는 영속 메시지만 순서대로 남는다 (`test_durable_queue_keeps_only_persistent_messages_across_restart`).
- **재시작과 클라이언트**: 연결은 끊기고 pika 의 close 콜백에 `StreamLostError`(TCP 리셋) 또는 `ConnectionClosedByBroker(320 CONNECTION_FORCED)` 가 온다. 재접속은 클라이언트 몫 (11장).
- **Khepri 와 비영속 exchange**: `durable=False` exchange 는 4.4(Khepri) 에서 재시작 뒤에도 남아 있었다 (`durable` 플래그는 False 로 기록). Khepri 는 durable 엔티티만 다루는 설계라 메타데이터가 통째로 영속되는 것으로 보이며, 공식 문서엔 명시가 없다 — 관찰 결과로만 적어 둔다.

## 헷갈렸던 점 / 함정
- "durable 큐" 와 "persistent 메시지" 는 독립이다. 둘 다 켜야 재시작을 견딘다. 그리고 둘 다 켜도 **브로커가 디스크에 쓰기 전에** 죽으면 유실될 수 있다 → 05장 publisher confirm.
- 관리 API 의 큐 통계(`messages`, `messages_persistent`) 는 publish 직후 바로 반영되지 않는다. `wait_for` 로 기다린다.
- `docker restart` 뒤 포트는 바로 열리지만 AMQP 핸드셰이크가 잠깐 실패한다 (`IncompatibleProtocolError` 로그). 연결 성공 + 관리 API 200 을 같이 기다린다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 큐 arguments 는 내가 준 것만 저장된다.
  **실제**: `x-queue-type` 을 안 주면 브로커가 `"x-queue-type": "classic"` 을 채워 넣는다 (4.x 의 default_queue_type 주입). (`test_queue_arguments_visible_in_api`)
- **오해**: `durable=False` exchange 는 브로커 재시작 뒤 사라진다 (Mnesia 시절 문서 그대로).
  **실제**: 4.4(Khepri) 에서는 남아 있다. durable 플래그만 False. (`test_durable_queue_keeps_only_persistent_messages_across_restart`)
- 나머지 예측(비영속 메시지 유실, exclusive 405, auto_delete 는 마지막 consumer 때, `amq.` 403) 은 맞았다.

## 대응 테스트
- [tests/test_03_queue_properties.py](../tests/test_03_queue_properties.py) (마지막 테스트가 `docker restart learn-rabbitmq` 를 한다)

## 참고
- Queues (속성, 이름 규칙): https://www.rabbitmq.com/docs/queues
- 메시지 persistence: https://www.rabbitmq.com/docs/persistence-conf , https://www.rabbitmq.com/docs/queues#durability
- Deprecated feature 목록 (transient_nonexcl_queues): https://www.rabbitmq.com/release-information/deprecated-features-list
- Khepri 메타데이터 저장소: https://www.rabbitmq.com/docs/metadata-store
