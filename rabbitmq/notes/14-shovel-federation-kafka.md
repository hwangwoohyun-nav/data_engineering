# 14. Shovel, Federation, Kafka 와 비교

**한 줄 요약**: 브로커 사이로 메시지를 옮기는 내장 수단은 둘이다. **Shovel** 은 "한 큐에서 꺼내 다른 곳으로 다시 publish 하는 consumer+publisher" 로 단순하고 한 방향이며, **Federation** 은 upstream 의 exchange/queue 를 downstream 이 "구독" 하는 것으로 downstream 의 바인딩(관심) 만큼만 끌어온다. Kafka 와의 가장 큰 차이는 **메시지의 수명**: RabbitMQ 큐는 ack 되면 지우고 consumer 들이 한 큐를 나눠 받지만(competing consumers), Kafka 토픽은 로그라 읽어도 남고 consumer group 마다 offset 으로 각자 전부 읽는다. RabbitMQ 에서 그 모델이 필요하면 stream 을 쓴다.

## 핵심 개념
- **동적 shovel** (`test_dynamic_shovel_same_broker_keeps_running`): 관리 API `PUT /api/parameters/shovel/<vhost>/<name>` 에 `src-uri/src-queue`, `dest-uri/dest-queue`, `ack-mode`(on-confirm: dest confirm 뒤 src ack / on-publish / no-ack) 를 주면 바로 뜬다. `"amqp://"` 는 같은 노드·같은 vhost. 상태는 `GET /api/shovels` (`state: running`, `type: dynamic`). 파라미터를 지우면 멈춘다. 정적 shovel 은 `rabbitmq.conf`/advanced.config 에 적고 재시작이 필요하다.
- **원격 + 옵션** (`test_dynamic_shovel_to_cluster_with_forward_headers_and_delete_after`): `dest-uri` 에 다른 클러스터 주소, `dest-queue-args` 로 dest 큐를 quorum 으로 선언, `src-delete-after: queue-length` 면 시작 시점 길이만큼 옮기고 **파라미터까지 스스로 지운다**(큐 마이그레이션 용). `dest-add-forward-headers` 는 `x-shovelled`(shovel 이름/노드/src·dest, URI 의 자격 증명은 가림) 와 `x-shovelled-timestamp`. 영속성(delivery_mode) 은 유지된다.
- **exchange federation** (`test_exchange_federation_from_cluster`): `PUT /api/parameters/federation-upstream/<vhost>/<name>` 에 `uri`(+`expires`, `max-hops`), 그리고 **정책** `federation-upstream`(또는 `federation-upstream-set`) 을 exchange 에 붙인다. 양쪽에 같은 이름의 exchange 가 있어야 하고, downstream 이 upstream 에 연결해(`GET /api/federation-links` 의 `status: running`) upstream 에 `federation: <ex> -> <node>` 큐(`x-internal-purpose`, `x-expires`) 와 downstream 바인딩을 복제한 바인딩을 만든다. 그래서 **downstream 에 바인딩된 키만** 넘어온다(`a.#` 만, `b.1` 은 안 옴). 메시지에 `x-received-from`(uri, exchange, cluster-name, vhost) 헤더가 붙고 `max-hops` 로 루프를 막는다. 정책을 떼면 링크가 사라진다.
- **queue federation** (`test_queue_federation_moves_messages_on_demand`): 정책을 큐에 붙이면 downstream 의 같은 이름 큐가 **consumer 가 있을 때만** upstream 큐에서 메시지를 끌어온다(이동, 복제 아님). consumer 가 없으면 upstream 에 그대로. 헤더 `x-original-exchange`/`x-original-routing-key`/`x-received-from(queue, visit-count)`.
- **Kafka 와 소비 모델** (`test_kafka_log_vs_rabbitmq_queue_consumption`): Kafka 는 토픽=파티션 로그, consumer group 별 offset commit, 다른 group 은 각자 전부 읽고 새 group 은 `auto.offset.reset` 으로 처음부터. RabbitMQ classic/quorum 큐는 consumer 들이 나눠 받고 ack 하면 삭제, "그룹마다 전부" 는 fanout + 큐 여러 개로 모델링. RabbitMQ **stream** 은 `x-stream-offset` 으로 Kafka 처럼 재읽기.
- **확인 단위** (`test_kafka_offset_commit_vs_rabbitmq_per_message_ack`): Kafka 의 commit 은 offset 하나("여기까지 처리") 라 가운데 하나만 다시 받을 수 없다(재시도는 앱/DLQ 토픽 몫). RabbitMQ 는 메시지마다 ack/nack 이고 `basic_nack(requeue=True)` 한 것만 `redelivered` 로 다시 온다.

## 선택 기준 (정리)
| 상황 | RabbitMQ | Kafka |
|---|---|---|
| 작업 큐, 요청/응답, 라우팅 규칙(topic/headers), 우선순위, TTL/DLX | 큐 + exchange 가 그대로 모델 | 직접 구현해야 함 |
| 이벤트 로그 보존·재처리, 다수 소비자가 각자 전부, 대용량 순차 처리 | stream (제한적 라우팅) | 기본 모델 |
| 메시지 단위 재시도/거부 | ack/nack/DLX | offset 기반, 앱이 처리 |
| 브로커 간 전달 | shovel/federation 내장 | MirrorMaker/Connect |

## 헷갈렸던 점 / 함정
- 단일 노드와 클러스터 컨테이너가 같은 docker 네트워크(`rabbitmq_default`) 에 있어서 `amqp://learn:…@rmq1:5672` 로 닿는다. 호스트 포트(29672) 로는 컨테이너 안에서 못 간다.
- `src-delete-after: queue-length` 는 "시작 시점 길이" 다. 그 뒤 들어온 메시지는 남는다.
- 관리 API 의 큐 `messages` 통계는 몇 초 늦다. 즉시 값은 `queue_declare(passive=True)` 의 `message_count`.
- federation 은 exchange 가 **양쪽에 모두** 있어야 하고, 정책이 붙은 뒤 링크가 뜨는 데 몇 초 걸린다.
- Kafka `Consumer.commit(offsets=[TopicPartition(t, 0, 2)])` 의 offset 은 "다음에 읽을" 위치라 2 를 주면 0,1 이 처리된 것이 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: queue federation 도 exchange federation 처럼 upstream 메시지가 downstream 으로 바로 복제된다.
  **실제**: downstream 에 consumer 가 있을 때만 끌어오고(이동), 없으면 upstream 에 남는다. (`test_queue_federation_moves_messages_on_demand`)
- **오해**: `src-delete-after` shovel 은 멈추기만 하고 파라미터는 남는다.
  **실제**: 파라미터도 삭제된다(404). (`test_dynamic_shovel_to_cluster_with_forward_headers_and_delete_after`)
- 나머지(shovel 즉시 기동·forward headers, federation 바인딩 복제와 선택 전달, Kafka group/offset vs ack) 는 맞았다.

## 대응 테스트
- [tests/test_14_shovel_federation_kafka.py](../tests/test_14_shovel_federation_kafka.py) (3 노드 클러스터 필요, Kafka 비교는 `127.0.0.1:19092` 가 없으면 skip)

## 참고
- Shovel: https://www.rabbitmq.com/docs/shovel , 동적 shovel: https://www.rabbitmq.com/docs/shovel-dynamic
- Federation: https://www.rabbitmq.com/docs/federation , exchange: https://www.rabbitmq.com/docs/federated-exchanges , queue: https://www.rabbitmq.com/docs/federated-queues
- Streams (Kafka 식 재읽기): https://www.rabbitmq.com/docs/streams
- Kafka consumer group / offset: https://kafka.apache.org/documentation/#design_consumerposition
