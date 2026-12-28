# 01. AMQP 0-9-1 모델: 연결·채널·exchange·queue·binding

**한 줄 요약**: producer 는 **exchange** 에만 보내고, exchange 는 **binding(routing key 규칙)** 으로 **queue** 를 고른다. 바인딩에 안 걸린 메시지는 **조용히 버려지며** `mandatory` 를 켜야 `Basic.Return` 으로 되돌아온다. 메시지 = properties(헤더 등 메타데이터) + body(bytes). 채널 수준 오류는 채널만 닫고 연결은 산다.

## 핵심 개념
- **연결 안의 채널**: 채널 번호는 1부터, 한 연결에서 여러 채널이 독립적으로 동작한다. 한도는 핸드셰이크에서 **min(클라이언트, 서버)** 로 협상된다: pika 는 65535 를 제안하지만 4.x 서버 기본 `channel_max=256` 이라 256 (`test_channels_multiplex_one_connection`). `frame_max` 는 131072.
- **exchange → binding → queue**: `queue_bind(queue, exchange, routing_key)`. direct exchange 는 routing key 가 **정확히** 같은 바인딩에만 보낸다. 바인딩은 집합이라 같은 (exchange, queue, key) 를 두 번 걸어도 한 번만 전달. 한 큐에 바인딩이 여러 개여도 메시지 하나는 큐에 **1번만** 들어간다 (`test_exchange_queue_binding_routing`).
- **라우팅 실패는 오류가 아니다**: 바인딩 없는 key 로 보내면 메시지는 사라지고 publisher 는 모른다. `basic_publish(mandatory=True)` + `add_on_return_callback` 이면 브로커가 `Basic.Return(312 NO_ROUTE)` 로 메시지를 돌려준다. return 은 채널을 닫지 않는다 (`test_mandatory_returns_unroutable`).
- **publish 는 fire-and-forget**: 응답 프레임이 없어 호출은 항상 성공하고, 없는 exchange 로 보내면 브로커가 **비동기로** 채널을 `404 NOT_FOUND` 로 닫는다. 닫힘 이유는 그 뒤 처음 응답을 기다리는 RPC(`queue_declare` 등) 가 `ChannelClosedByBroker` 로 받는다. 이미 닫힌 걸 안 뒤의 RPC 는 `ChannelWrongStateError`, publish 는 경고 로그만 남기고 버려진다 (`test_publish_to_missing_exchange_closes_channel`).
- **선언 오류 코드** (`test_declare_errors`): 같은 이름을 다른 속성으로 재선언 → `406 PRECONDITION_FAILED inequivalent arg 'type'`. 모르는 exchange type 도 406. default exchange(`""`) 에 bind → `403 ACCESS_REFUSED`. `amq.*` 삭제 → 403. passive 선언으로 존재 확인: 없으면 404.
- **exchange 삭제는 바인딩을 지운다**: 큐는 남고 바인딩만 사라진다. 큐에는 항상 default exchange 바인딩(`source=""`) 이 있다. `exchange_delete(if_unused=True)` 는 바인딩이 있으면 406 (`test_deleting_exchange_removes_bindings`).
- **메시지 = properties + body**: `BasicProperties` 의 `content_type/encoding/headers/delivery_mode/priority/correlation_id/reply_to/expiration/message_id/timestamp/type/user_id/app_id` 는 브로커가 그대로 전달한다. `headers` 는 중첩 dict/list/None 도 된다 (AMQP field table). `user_id` 만 특별해서 연결 사용자와 다르면 `406 user_id property set to … but authenticated user was …` (`test_message_is_properties_plus_body`). body 는 항상 bytes 로 돌아오고 str 을 넘기면 UTF-8 로 인코딩된다.
- **delivery_tag**: 채널 단위 일련번호(1부터). ack 는 이 번호로 한다 (04장). `consumer_tag` 는 pika 가 `ctag1.…` 로 만든다 (`test_str_body_is_utf8_and_consume_delivers_in_order`).

## 헷갈렸던 점 / 함정
- pika `Connection` 의 `basic_publish` 는 닫힌 **채널** 에선 예외가 없다 (`_check_not_closed` 는 연결만 본다). "publish 했는데 안 간다" 면 채널이 닫힌 게 아닌지 `ch.is_open` 부터 본다. 신뢰성 있게 하려면 05장 publisher confirm.
- 닫힘 이유(`reply_code`) 를 테스트에서 받으려면 publish 직후 **같은 채널에서 바로 RPC** 를 호출해야 한다. 먼저 `wait_for(ch.is_closed)` 로 기다리면 RPC 는 `ChannelWrongStateError` 가 돼 이유를 잃는다.
- `mandatory` 는 "큐에 들어갔는가" 만 본다. 큐에 들어갔지만 consumer 가 없는 건 return 되지 않는다 (`immediate` 플래그는 RabbitMQ 가 지원 안 함).

## 오해 → 실제 (테스트로 확인)
- **오해**: 서버 기본 `channel_max` 는 2047 이라 협상 결과도 2047 (또는 pika 기본 0).
  **실제**: 4.4 서버 기본은 **256** (`application:get_env(rabbit, channel_max)` = 256), pika 는 65535 를 제안해 256 으로 협상된다. (`test_channels_multiplex_one_connection`)
- **오해**: 모르는 exchange type 은 `503 COMMAND_INVALID`.
  **실제**: `406 PRECONDITION_FAILED - unknown exchange type 'x-nope'`. 선언 인자 문제는 전부 406 으로 온다. (`test_declare_errors`)
- **오해**: 채널이 닫힌 뒤 `basic_publish` 를 부르면 `ChannelWrongStateError` 가 난다.
  **실제**: publish 는 예외 없이 버려지고(경고 로그), RPC 만 `ChannelWrongStateError`. (`test_publish_to_missing_exchange_closes_channel`)
- **오해**: `user_id` 를 다르게 넣어 publish 하면 `basic_get` 이 `ChannelWrongStateError` 를 낸다 (채널이 이미 닫혔으니).
  **실제**: 바로 이어진 RPC 는 브로커의 Channel.Close 이유를 받아 `ChannelClosedByBroker(406)` 을 낸다. (`test_message_is_properties_plus_body`)

## 대응 테스트
- [tests/test_01_amqp_model.py](../tests/test_01_amqp_model.py)

## 참고
- AMQP 0-9-1 모델 설명: https://www.rabbitmq.com/tutorials/amqp-concepts
- 채널: https://www.rabbitmq.com/docs/channels (channel_max)
- Publisher: mandatory/return: https://www.rabbitmq.com/docs/publishers#unroutable
- AMQP 0-9-1 레퍼런스 (reply code): https://www.rabbitmq.com/amqp-0-9-1-reference
- pika BasicProperties: https://pika.readthedocs.io/en/stable/modules/spec.html
