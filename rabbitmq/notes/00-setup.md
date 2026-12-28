# 00. 환경: 단일 노드와 클라이언트

**한 줄 요약**: RabbitMQ 는 producer → **exchange** → (binding) → **queue** → consumer 로 메시지를 흘리는 브로커다. 클라이언트는 **연결(TCP) 안에 채널(가상 통로)** 을 여러 개 열어 쓰고, 큐에 들어간 메시지는 consumer 가 **ack** 해야 지워진다. 4.4 는 Khepri(Raft) 메타데이터 저장소를 쓰고, 영속이 아닌 일반 큐(transient) 선언을 기본으로 거부한다.

## 핵심 개념
- **구성 요소**: 브로커 하나가 vhost(이름 공간) → exchange/queue/binding 을 가진다. 내장 exchange 는 `""`(default, direct), `amq.direct/fanout/topic/headers/match` 등. default exchange 는 **routing key 와 같은 이름의 큐** 로 바로 보낸다 (`test_publish_get_roundtrip`).
- **연결과 채널**: 연결은 TCP + 인증 + vhost. 채널은 연결 안의 다중화된 통로라 채널 2개를 열어도 연결은 1개 (`test_connection_is_visible_to_broker`). 채널 수준 오류(없는 큐 404) 는 **그 채널만** 닫고 연결은 산다. 닫힌 채널을 다시 쓰면 pika 는 `ChannelWrongStateError`.
- **메시지는 라우팅 안 되면 버려진다**: default exchange 로 없는 큐 이름에 publish 해도 오류가 없다 (`test_publish_to_unknown_queue_is_dropped`). 알고 싶으면 `mandatory=True` + return 콜백 (01장).
- **basic_get 의 반환**: `(method, properties, body)`. `method.message_count` 는 가져간 뒤 큐에 **남은** 개수. 비어 있으면 `(None, None, None)`. `queue_declare(passive=True)` 로 현재 메시지/consumer 수를 읽을 수 있다.
- **계정**: 공식 이미지는 `RABBITMQ_DEFAULT_USER/PASS` 를 주면 `guest` 를 아예 만들지 않는다 (`test_default_user_replaces_guest`). guest 는 loopback 에서만 로그인되므로 호스트 → 컨테이너(도커 브리지 IP) 연결엔 어차피 못 쓴다. 비밀번호 오류는 `ProbableAuthenticationError`, 없는 vhost 는 `ProbableAccessDeniedError` 로 구분된다.
- **4.4 의 transient 큐 거부**: `durable=False` 이고 `exclusive` 도 아닌 큐 선언은 deprecated feature `transient_nonexcl_queues` 라 기본 거부. 채널이 아니라 **연결** 이 `541 INTERNAL_ERROR` 로 닫힌다 (`test_transient_queue_is_refused_in_4x`). 설정 `deprecated_features.permit.transient_nonexcl_queues = true` 로 허용할 수 있지만 이 레포는 기본값대로 두고 큐를 `durable=True` 로 만든다. exclusive 큐(`queue=""`, 서버가 `amq.gen-…` 이름 부여) 는 연결과 함께 사라지는 게 목적이라 transient 여도 된다.
- **관리 API/CLI**: `/api/overview`(버전, 리스너, `default_queue_type`=classic), `/api/nodes`(플러그인, 메모리/디스크 한도), `/api/queues/<vhost>/<name>`, `/api/connections`(통계 수집 주기 때문에 몇 초 뒤 보임). `rabbitmqctl list_queues`, `rabbitmq-diagnostics metadata_store_status`. 메타데이터 저장소는 Khepri (`rabbit_khepri:is_enabled()` = true), Mnesia 디렉터리 이름은 호환을 위해 남아 있다.
- **pika 1.5**: `BlockingConnection` 은 deprecated. `pika.Connection(params)` 은 IOLoop 를 백그라운드 스레드에서 돌리고 모든 메서드가 스레드 안전하다. consumer 콜백은 채널별 워커 스레드에서 **순서대로** 돈다. `start_consuming`/`process_data_events` 가 없으므로 테스트는 `threading.Event` 로 기다린다 (`conftest.consume_n`).

## 실습 순서
```bash
cd rabbitmq
docker compose up -d --wait                     # 브로커 (healthcheck 통과까지 대기)
uv sync && uv run pytest tests/test_00_setup.py -v
open http://127.0.0.1:19680                     # 관리 UI (learn / learn-rabbit-pw0)
docker exec learn-rabbitmq rabbitmqctl list_queues name messages
docker exec learn-rabbitmq rabbitmq-diagnostics metadata_store_status
docker compose down -v                          # 데이터까지 삭제
```

## 헷갈렸던 점 / 함정
- 호스트 포트는 기본 5672/15672 대신 19672/19680 을 썼다 (이 머신에 다른 서비스가 많다). 브로커는 호스트 매핑을 모르므로 `/api/overview` 의 리스너는 컨테이너 안 포트(5672 등) 로 나온다.
- 관리 API 의 `connections` 는 통계 이벤트 수집 뒤에 보이므로 연결 직후엔 빈 목록일 수 있다. `wait_for` 로 기다린다. pika 의 client product 이름은 `"Pika Python Client Library"`.
- `loopback_users.guest = false` 를 설정에 넣어 두었지만 `RABBITMQ_DEFAULT_USER` 를 쓰면 guest 가 없어 의미가 없다.
- `rabbitmq-diagnostics metadata_store_status` 는 ANSI 박스 문자를 섞어 출력하므로 노드 이름 포함 여부로만 검사한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: Kafka 처럼 `queue_declare(queue=name)` 만으로 큐가 생긴다 (durable 은 선택).
  **실제**: 4.4 는 non-durable·non-exclusive 큐를 거부하고 **연결** 을 `541 INTERNAL_ERROR … transient_nonexcl_queues is deprecated` 로 닫는다. `durable=True` 또는 `exclusive=True` 가 필요하다. (`test_transient_queue_is_refused_in_4x`)
- **오해**: pika 1.x 는 `BlockingConnection` 이 표준 API 다.
  **실제**: 1.5 부터 deprecated 경고가 나고 `pika.Connection`(스레드 안전) 이 표준. 콜백이 별도 스레드에서 돌아 `process_data_events` 루프가 없다. (conftest, `test_publish_get_roundtrip`)
- **오해**: 관리 API 의 `connections` 에는 연결 즉시 내 연결이 보인다.
  **실제**: 통계 수집 주기 때문에 몇 초 뒤에 보인다. (`test_connection_is_visible_to_broker`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- AMQP 0-9-1 모델: https://www.rabbitmq.com/tutorials/amqp-concepts
- Docker 이미지/설정: https://www.rabbitmq.com/docs/download , https://www.rabbitmq.com/docs/configure
- 접근 제어(guest loopback): https://www.rabbitmq.com/docs/access-control#loopback-users
- Deprecated features (transient 큐): https://www.rabbitmq.com/docs/deprecated-features
- Khepri: https://www.rabbitmq.com/docs/metadata-store
- 관리 HTTP API: https://www.rabbitmq.com/docs/management#http-api
- pika Connection (thread-safe): https://pika.readthedocs.io/en/stable/modules/adapters/thread_safe/
