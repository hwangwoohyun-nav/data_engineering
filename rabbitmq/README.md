# RabbitMQ

한 줄 요약: **메시지 브로커**. producer 가 exchange 에 보낸 메시지를 binding 규칙으로 queue 에 라우팅하고, consumer 가 가져가 ack 하면 지운다 (Kafka 의 "로그에 쌓고 오프셋으로 읽기" 와 반대 모델). 작업 큐/이벤트 알림/서비스 간 비동기 호출에 쓰이고, 4.x 부터 quorum queue(Raft) 와 stream(재읽기 가능한 로그) 이 중심이라 데이터 파이프라인의 입구로도 쓰이기에 배운다.

- 버전: 브로커 `rabbitmq:4.4.2-management` (Erlang/OTP 29, 메타데이터 저장소 Khepri, `docker-compose.yml` 로 고정), 클라이언트 `pika 1.5.2` (AMQP 0-9-1), `rstream 1.1.2` (Streams 프로토콜, 08장), `paho-mqtt 2.2.0` 과 `rabbitmq-amqp-python-client 1.0.3`(AMQP 1.0, qpid-proton 0.40 은 sdist 라 `uv tool install cmake swig` 필요) (13장), `confluent-kafka 2.16.2` (14장 비교), 관리 API 는 `requests` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 브로커 띄우기: `docker compose up -d --wait` (AMQP `127.0.0.1:19672`, 관리 UI/API `http://127.0.0.1:19680`, Prometheus `:19692`, Stream `:19552`, MQTT `:19883`). 계정은 `.env`(`.env.example` 참고) 또는 기본 `learn`/`learn-rabbit-pw0`. 내리기: `docker compose down -v`
- 11장은 3 노드 클러스터도 필요: `docker compose -f docker-compose.cluster.yml up -d --wait` (AMQP `127.0.0.1:29672~29674`, 관리 API `:29680~29682`, 단일 노드와 동시에 띄운다). 없으면 그 장만 skip
- 테스트: `uv sync && uv run pytest` (브로커가 없으면 skip). 테스트는 `learn-` 접두어 + uuid 큐/익스체인지를 만들고 끝나면 지운다.
- 공식 문서: https://www.rabbitmq.com/docs , pika: https://pika.readthedocs.io/en/stable/ , 관리 API: https://www.rabbitmq.com/docs/management#http-api

## 목차

네 묶음으로 간다. **AMQP 모델** (00~04: 환경, 연결/채널/exchange/queue/binding, exchange 종류, 큐·메시지 속성, consumer/ack/prefetch) → **신뢰성** (05~07: publisher confirm, quorum queue, DLX/TTL/길이 제한) → **큐 종류와 기능** (08~10: stream, priority/single active consumer, vhost/권한/정책) → **운영과 바깥** (11~14: 클러스터, 모니터링/알람, AMQP 1.0/MQTT, Shovel/Federation 과 Kafka 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 단일 노드와 클라이언트](notes/00-setup.md) | docker compose 로 브로커, 플러그인/리스너, guest 는 loopback 전용, pika 연결 → publish → get 왕복, 관리 API `overview`, `rabbitmqctl`/`rabbitmq-diagnostics`, Khepri | 메시지는 큐에 어떻게 들어가고 누가 지우나? | ✅ |
| 01 | [AMQP 0-9-1 모델: 연결·채널·exchange·queue·binding](notes/01-amqp-model.md) | 연결 안의 채널 다중화, 채널 오류는 채널만 닫음(404/406), default exchange 와 큐 이름 라우팅, binding, 라우팅 안 된 메시지는 버려짐(`mandatory` 로 return), 메시지 = properties + body | 큐 없는 routing key 로 publish 하면 오류가 나나? | ✅ |
| 02 | [Exchange 종류](notes/02-exchanges.md) | direct/fanout/topic/headers, topic 의 `*`/`#`, 같은 큐에 여러 바인딩이면 1번만 전달, exchange→exchange 바인딩, alternate exchange, `amq.*` 내장 익스체인지 | `a.#` 와 `a.*` 는 무엇이 다른가? | ✅ |
| 03 | [큐와 메시지 속성](notes/03-queue-properties.md) | durable/exclusive/auto-delete, 서버 명명 큐(`amq.gen-`), passive declare, 다른 속성으로 재선언 406, `delivery_mode=2` 영속 메시지와 브로커 재시작, 큐 arguments, 메시지 properties(content_type/headers/correlation_id/…) | durable 큐의 메시지는 재시작하면 남나? | ✅ |
| 04 | [Consumer: ack, prefetch, 재전달](notes/04-consumers.md) | `basic_get` vs `basic_consume`(push), auto_ack 유실, ack/nack/reject + requeue, 채널 닫힘 → unacked 재큐잉 + `redelivered`, prefetch(QoS) 와 라운드로빈, consumer cancel, 다중 ack | ack 안 하고 연결을 끊으면 메시지는? | ✅ |
| 05 | [Publisher confirm 과 트랜잭션](notes/05-publisher-confirms.md) | `confirm_delivery` 후 publish 가 ack 를 기다림, nack/return 조건, 배치 확인, `tx_select`/`tx_commit` 과 성능 차이, 비영속 메시지 + 재시작 = 유실, 영속 + confirm = 생존 | confirm 받은 메시지는 재시작 뒤에도 있나? | ✅ |
| 06 | [Quorum queue](notes/06-quorum-queues.md) | `x-queue-type=quorum`(Raft 복제 로그), classic 과 차이(exclusive/transient 불가, 4.x 기본 권장), `x-delivery-limit` 과 poison message → DLX, `x-dead-letter-strategy=at-least-once`, 메모리/디스크 레이아웃, `rabbitmq-queues` | 계속 nack 되는 메시지는 어떻게 되나? | ✅ |
| 07 | [Dead letter, TTL, 길이 제한](notes/07-dlx-ttl-limits.md) | `x-dead-letter-exchange`/routing-key, 큐 TTL vs 메시지 `expiration`, `x-death` 헤더 누적, `x-max-length`/`x-max-length-bytes` 와 `overflow`(drop-head/reject-publish), `x-expires` 로 큐 자동 삭제, TTL+DLX 로 지연 재시도 | 메시지 expiration 은 큐 머리에서만 지워지나? | ✅ |
| 08 | [Streams](notes/08-streams.md) | `x-queue-type=stream`, AMQP 로 읽을 땐 prefetch 필수 + `x-stream-offset`(first/last/next/숫자/timestamp), 재읽기(ack 는 커서 아님), `rstream` 프로토콜 클라이언트, retention(`x-max-age`/`x-max-length-bytes` 세그먼트 단위), filtering, super stream 파티션 | 스트림의 메시지는 ack 하면 사라지나? | ✅ |
| 09 | [우선순위, single active consumer, 순서 보장](notes/09-priority-sac.md) | `x-max-priority` 와 priority 속성, consumer priority(`x-priority`), `x-single-active-consumer` 로 순서 유지하며 failover, 한 채널 안 순서 보장과 재큐잉으로 깨지는 경우, exclusive consumer | consumer 2명이면 순서는 어떻게 되나? | ✅ |
| 10 | [가상 호스트, 사용자, 권한, 정책](notes/10-vhosts-permissions-policies.md) | vhost 격리, 사용자/태그, configure/write/read 정규식 권한과 403 ACCESS_REFUSED, topic 권한, policy 로 큐 속성 주입(큐 arguments 와 우선순위), operator policy, 정의 export/import | 정책과 큐 argument 가 충돌하면 누가 이기나? | ✅ |
| 11 | [클러스터와 고가용성](notes/11-clustering.md) | 3 노드 compose, `cluster_status`, quorum 큐 복제/리더 위치, 노드 kill → 리더 선출·소비 계속, classic 큐는 노드와 함께 사라짐, 클라이언트 재연결, Khepri 메타데이터, 노드 복귀 재동기화 | 리더 노드가 죽으면 소비자는 무엇을 보나? | ✅ |
| 12 | [운영과 모니터링](notes/12-operations.md) | 관리 API(queues/connections/channels/consumers), 메모리 high watermark 낮춰 알람 → publisher 차단(`connection.blocked`), 디스크 알람, Prometheus 메트릭, `rabbitmq-diagnostics`, 연결 강제 종료, 큐 purge, 메시지 rate | 메모리 알람이 뜨면 consumer 도 막히나? | ✅ |
| 13 | [AMQP 1.0 과 MQTT](notes/13-amqp1-mqtt.md) | 4.x 네이티브 AMQP 1.0 (주소 `/queues/`, `/exchanges/`), 0-9-1 과 같은 큐 공유, MQTT 플러그인(paho) 토픽 → `amq.topic` 라우팅, QoS, MQTT 구독 큐 종류 | MQTT 로 보낸 메시지를 AMQP 로 받을 수 있나? | ✅ |
| 14 | [Shovel, Federation, Kafka 와 비교](notes/14-shovel-federation-kafka.md) | 동적 shovel 로 큐 간/클러스터 간 이동, federation upstream, Kafka 와 모델 비교(큐 삭제 vs 로그 보존, competing consumer vs consumer group, stream 으로 재읽기), 선택 기준 | 같은 "pub/sub" 인데 Kafka 와 무엇이 다른가? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: 단일 노드와 클라이언트](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [AMQP 0-9-1 모델: 연결·채널·exchange·queue·binding](notes/01-amqp-model.md) | [test_01_amqp_model.py](tests/test_01_amqp_model.py) |
| 02 | [Exchange 종류](notes/02-exchanges.md) | [test_02_exchanges.py](tests/test_02_exchanges.py) |
| 03 | [큐와 메시지 속성](notes/03-queue-properties.md) | [test_03_queue_properties.py](tests/test_03_queue_properties.py) (브로커 재시작) |
| 04 | [Consumer: ack, prefetch, 재전달](notes/04-consumers.md) | [test_04_consumers.py](tests/test_04_consumers.py) |
| 05 | [Publisher confirm 과 트랜잭션](notes/05-publisher-confirms.md) | [test_05_publisher_confirms.py](tests/test_05_publisher_confirms.py) (docker kill) |
| 06 | [Quorum queue](notes/06-quorum-queues.md) | [test_06_quorum_queues.py](tests/test_06_quorum_queues.py) (브로커 재시작) |
| 07 | [Dead letter, TTL, 길이 제한](notes/07-dlx-ttl-limits.md) | [test_07_dlx_ttl_limits.py](tests/test_07_dlx_ttl_limits.py) |
| 08 | [Streams](notes/08-streams.md) | [test_08_streams.py](tests/test_08_streams.py) |
| 09 | [우선순위, single active consumer, 순서 보장](notes/09-priority-sac.md) | [test_09_priority_sac.py](tests/test_09_priority_sac.py) |
| 10 | [가상 호스트, 사용자, 권한, 정책](notes/10-vhosts-permissions-policies.md) | [test_10_vhosts_permissions_policies.py](tests/test_10_vhosts_permissions_policies.py) |
| 11 | [클러스터와 고가용성](notes/11-clustering.md) | [test_11_clustering.py](tests/test_11_clustering.py) (3 노드 클러스터, 노드 kill) |
| 12 | [운영과 모니터링](notes/12-operations.md) | [test_12_operations.py](tests/test_12_operations.py) (알람 on/off) |
| 13 | [AMQP 1.0 과 MQTT](notes/13-amqp1-mqtt.md) | [test_13_amqp1_mqtt.py](tests/test_13_amqp1_mqtt.py) (qpid-proton 빌드(cmake/swig)) |
| 14 | [Shovel, Federation, Kafka 와 비교](notes/14-shovel-federation-kafka.md) | [test_14_shovel_federation_kafka.py](tests/test_14_shovel_federation_kafka.py) (3 노드 클러스터, Kafka 없으면 비교 skip) |
