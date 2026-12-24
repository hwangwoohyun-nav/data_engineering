# 12. 운영: 장애 허용 실행과 모니터링

**한 줄 요약**: 기본(파이프라인) 실행은 stage 들이 동시에 돌며 결과를 워커 메모리로 주고받아서 **워커 하나가 죽으면 쿼리가 통째로 실패**한다. 장애 허용 실행(FTE, `retry-policy=TASK`)은 stage 출력을 외부 exchange(S3)에 저장하고 **stage 를 차례로** 돌리므로 죽은 워커의 태스크만 다시 돌려 쿼리를 살린다. 대신 서버 설정이라 세션으로 못 켜고, 느리다. 관찰은 REST, `system.runtime.*`, JMX, event listener 로 한다.

## 핵심 개념
- **FTE 는 서버 설정**(`test_retry_policy_is_a_server_setting`): `retry_policy` 세션 속성은 없다(`SHOW SESSION LIKE 'retry_policy'` 가 빈 결과). `retry-policy=TASK` 와 `exchange-manager.properties`(여기선 S3 `learn-exchange` 버킷)를 둔 별도 클러스터 `--profile fte`(coordinator `127.0.0.1:18183` + worker) 로 띄웠다. 재시도 관련 세션 속성(`task_retry_attempts_per_task`, `retry_initial_delay` 10s 등)은 있다.
- **exchange spooling**(`test_exchange_data_is_spooled_to_s3_while_running`): 셔플이 있는 쿼리가 도는 동안 S3 에 `<해시>.<query_id>.external-exchange-<stage>.<attempt>/` 접두사가 생기고 끝나면 비동기로 지워진다(완료 직후엔 잠시 남아 있다).
- **워커 kill**(`test_task_retry_survives_worker_kill_but_pipelined_query_dies`): sf100 `count(*)`(3~4초) 도중 워커를 `docker kill` → `start` 하면 FTE 쿼리는 `failedTasks ≥ 1` 로 재시도해 성공한다(재시도 지연 10초 포함 ~28초). 같은 일을 기본 클러스터에 하면 `PAGE_TRANSPORT_ERROR`(죽은 워커의 결과를 못 가져옴) 로 바로 실패한다. 워커가 재시작되는 동안엔 `system.runtime.nodes` 조회조차 `503 still initializing` 으로 실패하므로 복귀 대기는 예외를 삼켜야 한다(`conftest.active_nodes`).
- **stage 순차 실행**(`test_monitoring_endpoints`): FTE 에서 실행 중인 쿼리의 `system.runtime.tasks` 를 보면 스캔 stage 의 task 하나뿐이다. 다음 stage 는 앞 stage 가 끝나야 시작된다.
- **HTTP event listener**(`test_http_event_listener_posts_created_and_completed`): `event-listener.name=http`, `http-event-listener.connect-ingest-uri=http://host.docker.internal:18555/events`(`extra_hosts: host-gateway` 로 컨테이너 → 호스트). 쿼리마다 `QueryCreated`(`metadata.queryState = QUEUED`, 키는 createTime/context/metadata 뿐) 와 `QueryCompleted`(`FINISHED`/`FAILED`, `statistics.cpuTime/completedSplits/...`, `ioMetadata.inputs[].catalogName`, 실패면 `failureInfo.errorCode = {code, name, type, fatal}`) 를 POST 한다. 감사 로그/비용 집계의 재료다. `http-event-listener.log-split` 는 484 에서 사라진 속성이라 넣으면 기동 실패.
- **REST/JMX/UI**: `/v1/info`(인증 없이, `starting`/`coordinator`/버전), `/v1/status`(`uptime`, `processors`, 메모리), `/v1/query`(목록, `state`), `/v1/query/{id}`(`queryStats.failedTasks` 등 전부), JMX `trino.execution:name=querymanager` 의 `completedqueries.totalcount`. Web UI API(`/ui/api/stats`: `activeWorkers`, `runningQueries`) 는 인증을 안 켰어도 `POST /ui/legacy/login`(아무 이름, 빈 비밀번호)로 받은 `Trino-UI-Token` 쿠키가 필요하다.

## 헷갈렸던 점 / 함정
- FTE 를 켜면 모든 쿼리가 exchange 를 거쳐 느려지고 메모리 사용 패턴도 바뀐다. 그래서 배치(ETL) 클러스터와 대화형 클러스터를 나누는 게 보통이다.
- `docker kill` 한 워커를 `start` 해도 coordinator 가 바로 태스크를 보내 `503` 을 받는다. 노드 상태가 `active` 로 돌아올 때까지 기다릴 것.
- `/v1/cluster` 는 404 다. 클러스터 요약은 `/ui/api/stats`.
- 이벤트 수신 포트(18555) 는 event listener 설정에 박혀 있어 테스트가 그 포트를 못 열면 skip 한다.

## 오해 → 실제
- **오해**: `retry_policy` 는 세션 속성으로 켤 수 있다.
  **실제**: 서버 설정(`retry-policy`)뿐이다. (`test_retry_policy_is_a_server_setting`)
- **오해**: 워커가 죽은 기본 클러스터의 쿼리는 `failedTasks = 0` 으로 실패한다.
  **실제**: 죽은 워커의 task 들이 failed 로 집계된 채(2) 쿼리가 실패한다. 테스트엔 시간(재시도 없이 즉시 실패)으로 적었다.
- **오해**: `failureInfo.failureType` 이 `USER_ERROR` 다.
  **실제**: `failureType` 은 예외 클래스(`io.trino.spi.TrinoException`), 분류는 `errorCode.type`. (`test_http_event_listener_posts_created_and_completed`)
- **오해**: 실행 중인 FTE 쿼리는 stage 마다 task 가 있어 `system.runtime.tasks` 가 2개 이상이다.
  **실제**: stage 를 차례로 돌려 하나뿐이다. (`test_monitoring_endpoints`)
- **오해**: `/ui/login` 에 POST 하면 로그인된다.
  **실제**: `/ui/legacy/login`. (`test_monitoring_endpoints`)
- **예측 (맞음)**: FTE 는 워커 kill 을 견디고 기본은 실패, exchange 파일은 S3 에 생겼다 지워짐, event listener 가 created/completed 를 보냄.

## 대응 테스트
- [tests/test_12_fte_monitoring.py](../tests/test_12_fte_monitoring.py)

## 참고
- 장애 허용 실행: https://trino.io/docs/current/admin/fault-tolerant-execution.html
- HTTP event listener: https://trino.io/docs/current/admin/event-listeners-http.html
- JMX 커넥터: https://trino.io/docs/current/connector/jmx.html
- Web UI: https://trino.io/docs/current/admin/web-interface.html
