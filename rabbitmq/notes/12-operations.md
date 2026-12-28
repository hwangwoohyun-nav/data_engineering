# 12. 운영과 모니터링

**한 줄 요약**: 관리 HTTP API 는 큐/연결/채널/consumer 를 **페이지·열·정렬** 로 조회하고 연결 종료·purge·메시지 꺼내보기까지 된다. 메모리/디스크 **알람** 이 켜지면 브로커가 publish 하는 연결을 `connection.blocked` 로 막고(consumer 는 계속), vhost 한도로 연결/큐 수를 제한할 수 있다. 메트릭은 Prometheus 플러그인(`:15692/metrics`, 큐별은 `/metrics/detailed`), 진단은 `rabbitmq-diagnostics`. 4.3+ 의 consumer timeout 은 채널을 닫지 않고 그 consumer 만 cancel + requeue 한다.

## 핵심 개념
- **관리 API 조회**: `GET /api/queues/<vhost>?page=1&page_size=N&columns=name,messages&name=<검색>&use_regex=&sort=name` 은 `items`+`filtered_count/page_count` 페이지 응답. 통계 열(`messages`) 은 수집 전엔 빠진다. `/api/consumers`(channel_details, ack_required, prefetch), `/api/channels`, `/api/connections`(`user_provided_name` = 클라이언트의 `connection_name` 속성) (`test_management_api_listing_and_paging`). 큐의 `message_stats.publish/deliver_get` 과 `*_details.rate` 는 5초 수집 뒤 나타난다 (`test_message_rates_appear_in_stats`).
- **메모리 알람** (`test_memory_alarm_blocks_publishers_not_consumers`): `rabbitmqctl set_vm_memory_high_watermark absolute 1MB` 로 켜면 `nodes[].mem_alarm`, `rabbitmq-diagnostics alarms`("Memory alarm on node"), Prometheus `rabbitmq_alarms_memory_used_watermark 1`. `Connection.Blocked` 는 알람 중에 **publish 하는 순간 그 연결** 에 보내지고(미리 전 연결에 뿌리지 않음) pika 는 `add_on_connection_blocked_callback`. 막힌 연결의 publish 는 브로커가 소켓을 읽지 않아 큐에 안 들어가고, 알람이 풀리면 `Connection.Unblocked` 뒤 밀린 것이 들어간다. 관리 API 연결 `state` 는 `blocking`(통지됨)/`blocked`. consumer 는 계속 받는다 — 알람의 목적이 "들어오는 걸 막고 나가는 걸 돕는 것" 이므로.
- **디스크 알람**: `set_disk_free_limit 100000GB`(단위 kB/MB/GB, TB 는 안 됨) 로 free 보다 크게 두면 `disk_free_alarm` (`test_disk_alarm`). 되돌리기 50MB (`disk_free_limit.absolute` 설정값).
- **vhost 한도**: `PUT /api/vhost-limits/<v>/max-connections|max-queues {"value": n}`. 넘으면 연결은 `530 NOT_ALLOWED … connection limit (1) is reached`, 큐 선언은 406 (`test_vhost_limits`).
- **연결 강제 종료 / purge / 꺼내보기**: `DELETE /api/connections/<name>` + `X-Reason` 헤더 → 클라이언트는 `320 CONNECTION_FORCED - <reason>`. `DELETE /api/queues/<v>/<q>/contents` 는 purge, `POST …/get {"count","ackmode":"ack_requeue_true","encoding":"auto"}` 는 디버깅용 꺼내보기 (`test_force_close_connection_and_purge_via_api`).
- **Prometheus**: `/metrics` 는 노드 집계(`rabbitmq_queues`, `rabbitmq_queue_messages_ready`, `rabbitmq_build_info`, 알람). 큐별 라벨은 기본 꺼져 있고 `/metrics/detailed?family=queue_coarse_metrics&vhost=/` 로 family 를 골라 본다 (`rabbitmq_detailed_queue_messages_ready{vhost,queue}`) (`test_prometheus_metrics`).
- **CLI**: `rabbitmq-diagnostics check_running/listeners/alarms/memory_breakdown --formatter json`, `rabbitmqctl list_queues name messages type --formatter json`, `environment`(설정값, `consumer_timeout`=1800000) (`test_diagnostics_and_ctl`).
- **consumer timeout (4.3+)** (`test_consumer_timeout_per_queue`): ack 를 기한 안에 안 하면 quorum 큐가 그 consumer 에 `Basic.Cancel` 을 보내고 메시지를 requeue 한다. 채널/연결은 산다 (옛 버전은 채널을 406 으로 닫았다). 우선순위: consumer 인자 > 큐 인자 `x-consumer-timeout` > 정책 `consumer-timeout` > 전역 `consumer_timeout`(30분). **quorum 큐 전용** — classic 에 큐 인자를 주면 406 invalid arg. 5초 타임아웃이면 거의 정확히 5초 뒤 cancel. 재전달된 메시지는 `x-acquired-count` 만 있고 `x-delivery-count` 는 없다(실패 전달로 안 센다).

## 헷갈렸던 점 / 함정
- 알람 중 `basic_publish` 는 예외가 없다 (fire-and-forget + TCP 백프레셔). 막힌 걸 알려면 blocked 콜백이나 confirm 미도착으로 본다. pika `blocked_connection_timeout` 을 주면 그 시간 뒤 연결을 끊어 준다.
- 관리 API 로 "내 연결" 을 찾으려면 `client_properties={"connection_name": …}` 을 주고 `user_provided_name` 으로 찾는다. product 이름으로 고르면 테스트의 다른 연결을 끊게 된다.
- Prometheus 기본 `/metrics` 에 큐 이름이 없어서 "지표가 안 나온다" 고 느낀다. per-object 는 `/metrics/detailed` 또는 `prometheus.return_per_object_metrics = true`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 알람이 켜지면 publish 한 적 있는 모든 연결에 즉시 `connection.blocked` 가 간다.
  **실제**: 알람 중에 publish 하는 연결에 그때 간다 (5초 기다려도 안 오고 publish 뒤 바로 옴). (`test_memory_alarm_blocks_publishers_not_consumers`)
- **오해**: consumer timeout 은 채널을 `406 PRECONDITION_FAILED` 로 닫는다.
  **실제**: 4.3+ 는 consumer cancel + requeue, 채널 유지. 큐 인자는 quorum 전용. (`test_consumer_timeout_per_queue`)
- **오해**: `set_disk_free_limit 100TB` 처럼 TB 단위도 된다.
  **실제**: Bad argument. GB 까지. (`test_disk_alarm`)
- 나머지(디스크 알람, vhost 한도 530/406, 320 + X-Reason, Prometheus) 는 맞았다.

## 대응 테스트
- [tests/test_12_operations.py](../tests/test_12_operations.py) (메모리/디스크 알람을 켰다 끈다)

## 참고
- 관리 플러그인/HTTP API: https://www.rabbitmq.com/docs/management , https://www.rabbitmq.com/docs/http-api-reference
- 메모리 알람 / 디스크 알람 / blocked connections: https://www.rabbitmq.com/docs/alarms , https://www.rabbitmq.com/docs/connection-blocked
- vhost 한도: https://www.rabbitmq.com/docs/vhosts#limits
- Prometheus: https://www.rabbitmq.com/docs/prometheus
- Consumer timeout (4.3): https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout , https://blog.rabbitmq.com/blog/2026/04/23/rabbitmq-4.3-release#consumer-timeouts
- `rabbitmq-diagnostics`: https://www.rabbitmq.com/docs/man/rabbitmq-diagnostics.8
