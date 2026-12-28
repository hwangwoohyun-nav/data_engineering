# 13. AMQP 1.0 과 MQTT

**한 줄 요약**: RabbitMQ 4.x 는 AMQP 1.0 을 플러그인 없이 **네이티브** 로 말한다(같은 5672 포트, 같은 큐). 주소는 `/queues/<q>`·`/exchanges/<ex>/<key>` 이고, 전달 결과는 accepted/rejected/released/modified 라는 **outcome** 으로 돌아오며, 큐 선언 같은 관리 작업도 AMQP 1.0 의 `/management` 링크로 한다. MQTT 플러그인은 구독을 `mqtt-subscription-<client id>qos<N>` 큐 + `amq.topic` 바인딩으로 바꾸고, 토픽 `/`→`.`, `+`→`*` 로 번역하므로 MQTT ↔ AMQP 0-9-1 ↔ AMQP 1.0 이 서로 메시지를 주고받는다. 프로토콜 사이의 속성 변환 규칙은 공식 conversions 문서에 표로 있다.

## 핵심 개념
- **클라이언트**: `rabbitmq-amqp-python-client 1.0.3` (qpid-proton 0.40 위에 RabbitMQ 전용 API). `Environment(uri="amqp://user:pw@host:port/")` → `connection()` + `dial()`, `management()`, `publisher(addr)`, `consumer(addr, message_handler=AMQPMessagingHandler)`. 관리 API 의 `protocol` 은 `AMQP 1-0`, 연결엔 `container_id` 가 붙는다 (`test_amqp1_connection_and_management_link`).
- **관리 링크**: `declare_queue(QuorumQueueSpecification/ClassicQueueSpecification/StreamSpecification)`, `declare_exchange(ExchangeSpecification(exchange_type=ExchangeType.topic))`, `bind(ExchangeToQueueBindingSpecification)` 은 `/bindings/...` 경로를 돌려주고 `unbind(path)`, `queue_info` 는 없는 큐면 `ValidationCodeException 404`.
- **주소 v2 와 publish outcome** (`test_amqp1_publish_outcomes`): `/queues/<q>` 는 큐가 있어야 하고, 없는 큐로 link 를 열면 delivery 가 아니라 **link attach 가 `amqp:not-found` 로 거부**된다. `/exchanges/<ex>/<key>` 로 보내 라우팅이 안 되면 **released**(0-9-1 의 basic.return 에 해당, 클라이언트는 `SendException(38)`), 없는 익스체인지는 **rejected**(`AmqpMessageRejectedException "no exchange ..."`). 익명 terminus(`publisher()`) 는 메시지의 `address` 로 목적지를 정한다. accepted 는 quorum 과반이 쓴 뒤 온다.
- **consumer outcome** (`test_amqp1_consume_dispositions`): `delivery_context.accept`(삭제) / `discard`(rejected → DLX 없으면 버림) / `requeue`(released) / `requeue_with_annotations`(modified, quorum 전용) / `discard_with_annotations`(modified + undeliverable-here). 재전달엔 `first_acquirer=False`, `x-acquired-count`, 내가 붙인 `x-opt-*` 애노테이션이 함께 온다. 브로커는 `x-routing-key`/`x-exchange` 애노테이션을 넣는다.
- **스트림 오프셋** (`test_amqp1_stream_offsets`): `StreamConsumerOptions(offset_specification=3 | OffsetSpecification.first/last/next | datetime)`, 메시지마다 `x-stream-offset` 애노테이션(`handler.offset` 으로도). accept 해도 스트림은 안 지워진다.
- **속성 변환** (`test_interop_properties_with_0_9_1`, 공식 표 참고): 1.0→0-9-1 은 `durable`→`delivery_mode 2`, `priority`, `application_properties`→`headers`, `id`→`message_id`, `ttl`→`expiration`(ms 문자열), `group_id`→`app_id`, `reply_to "/queues/x"`→`x`, `subject` 는 대응 없음. 0-9-1→1.0 은 `x-` 헤더→message annotations, 나머지 헤더→application-properties, `type`→annotation `x-basic-type`, `app_id`→`group_id`, `reply_to x`→`/queues/x`. 메시지는 원래 형식으로 저장되고 다른 프로토콜이 소비할 때 변환된다.
- **MQTT 구독 큐** (`test_mqtt_subscription_queues_and_topic_translation`): `mqtt-subscription-<client id>qos1` 은 classic·durable, 세션이 연결과 함께 끝나면 exclusive 라 연결이 끊기면 사라진다. QoS 0 + 세션 만료 0 이면 `rabbit_mqtt_qos0_queue`(흐름 제어 없는 의사 큐). 바인딩은 `amq.topic` 에 `learn/+/b`→`learn.*.b`. 관리 API 연결 `protocol` 은 `MQTT 5-0`, `client_properties.client_id`.
- **브리지와 QoS** (`test_mqtt_amqp_bridging_and_property_conversion`): 0-9-1 로 `amq.topic` 에 publish 하면 MQTT 구독자가 받고 `delivery_mode 1→QoS 0, 2→QoS 1` (구독 QoS 가 1 이어도 0 으로 온다). MQTT→0-9-1 은 QoS 1→`delivery_mode 2`, User Property→headers, Correlation Data→`correlation_id`, Response Topic→헤더 `x-reply-to-topic`(0-9-1 `reply_to` 는 큐 이름이라 쓰지 않는다), Content Type→`content_type`.
- **세션·retained·will** (`test_mqtt_session_retained_and_will`): MQTT 5 `SessionExpiryInterval > 0` + `clean_start=False` 면 구독 큐가 `x-expires`(만료 초×1000) 로 남아 오프라인 메시지를 모으고 재연결(`session_present=True`) 때 재구독 없이 준다. `clean_start=True` 로 붙으면 세션(큐) 삭제. retained 는 토픽별 마지막 값을 노드 로컬 저장소(기본 DETS) 에 두고 **정확한 토픽** 구독자에게만 준다(와일드카드 구독엔 안 줌), 빈 payload+retain 으로 삭제. will 은 TCP 가 비정상 종료되면 브로커가 대신 publish 한다.

## 헷갈렸던 점 / 함정
- URI 의 vhost: `amqp://u:p@h:5672/` 처럼 끝에 `/` 하나. `%2F` 를 쓰면 클라이언트가 다시 인코딩해 `%252F` 가 되어 거부된다.
- `requeue_with_annotations` 의 키는 `proton.symbol("x-opt-...")` 이어야 한다. 문자열 키를 주면 브로커 세션이 `function_clause` 로 닫히고 아무 오류도 클라이언트에 안 온다(메시지가 영영 안 온다).
- consumer 를 멈추는 법: `run()` 은 블로킹이고 handler 안에서 `stop()` 을 부르거나 다른 스레드에서 `stop()`+`close()` 하면 멈춘다. handler 에서 예외를 던져 `run()` 을 빠져나온 뒤 `close()` 하는 게 확실하다.
- publisher link 를 열어 둔 채 그 큐를 지우면 다음 관리 요청이 `LinkDetached amqp:resource-deleted` 로 터진다. publisher 를 먼저 닫는다.
- 클라이언트 1.0.3 의 `QuorumQueueSpecification(deliver_limit=)` 은 인자 이름을 `x-deliver-limit` 으로 보낸다(올바른 이름 `x-delivery-limit`). 브로커는 저장만 하고 기본 20 을 쓴다.
- proton `Message.ttl` 은 초 단위(0-9-1 expiration 은 ms). 관리 링크 `queue_info` 는 스트림의 `message_count` 를 0 으로 준다(HTTP 관리 API 의 `messages` 를 본다).
- MQTT 토픽에 `.` 이 있으면 라우팅 키 번역과 충돌한다. QoS 2 는 지원하지 않는다(MQTT 5 는 연결 종료).

## 오해 → 실제 (테스트로 확인)
- **오해**: 없는 큐 `/queues/x` 로 publish 하면 rejected outcome 이 온다.
  **실제**: link attach 가 `amqp:not-found` 로 거부된다(`LinkDetached`). 없는 익스체인지(익명 terminus) 는 rejected, 라우팅 실패는 released. (`test_amqp1_publish_outcomes`)
- **오해**: 애노테이션 키는 문자열이면 된다.
  **실제**: symbol 이어야 하고, 아니면 세션이 조용히 닫힌다. (`test_amqp1_consume_dispositions`)
- **오해**: AMQP 1.0 `subject` 는 0-9-1 `type` 으로 간다.
  **실제**: 대응 없음(None). 반대 방향 `type` 은 애노테이션 `x-basic-type`. (`test_interop_properties_with_0_9_1`)
- **오해**: QoS 1 로 구독하면 AMQP 에서 온 메시지도 QoS 1 로 받는다.
  **실제**: `delivery_mode` 가 QoS 를 정한다(1→QoS 0). (`test_mqtt_amqp_bridging_and_property_conversion`)
- 나머지(MQTT→AMQP 수신 가능, 구독 큐 이름/타입, 토픽 번역, 세션 큐 x-expires, retained 와 와일드카드) 는 맞았다.

## 대응 테스트
- [tests/test_13_amqp1_mqtt.py](../tests/test_13_amqp1_mqtt.py) (`python-qpid-proton` 은 sdist 라 `uv tool install cmake swig` 가 필요하다)

## 참고
- AMQP 1.0 (주소, outcome, modified): https://www.rabbitmq.com/docs/amqp
- 프로토콜 간 속성 변환: https://www.rabbitmq.com/docs/conversions
- Python AMQP 1.0 클라이언트: https://github.com/rabbitmq/rabbitmq-amqp-python-client
- MQTT 플러그인 (구독 큐, QoS 0 큐, 세션, retained): https://www.rabbitmq.com/docs/mqtt
- 스트림 필터/오프셋: https://www.rabbitmq.com/docs/stream-filtering
