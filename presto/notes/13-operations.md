# 13. 운영 — REST/JMX 로 보기, 워커 우아한 종료, 워커 상실

**한 줄 요약**: coordinator 의 REST(`/v1/info`, `/v1/cluster`, `/v1/node`, `/v1/query`) 와 `jmx` 카탈로그로 클러스터 상태를 읽는다. 워커에 `PUT /v1/info/state "SHUTTING_DOWN"` 을 보내면 새 태스크를 받지 않고 **실행 중인 쿼리를 끝낸 뒤** `shutdown.grace-period` 후 프로세스가 종료(exit 0)된다. 워커를 `docker kill` 하면 쿼리는 `query.remote-task.max-error-duration` 만큼 재시도하다 `TOO_MANY_REQUESTS_FAILED` 로 실패하고, 그 노드는 `/v1/node/failed` 에 남는다.

## 핵심 개념
- **REST 엔드포인트** (`X-Presto-User` 헤더만 있으면 된다):
  - `GET /v1/info` 버전·coordinator 여부·`starting`·uptime, `GET /v1/info/state` → `"ACTIVE"`, `GET /v1/status` 노드 id·메모리·CPU.
  - `GET /v1/cluster` 실행/대기/블록 쿼리 수, `activeWorkers`, 예약 메모리 (Web UI 상단 숫자와 같다).
  - `GET /v1/node` coordinator 가 heartbeat 를 보내는 노드 목록(`recentFailureRatio`, `age`). **워커가 죽었다 살아나면 같은 uri 의 옛 기록이 여러 개 남는다** (age 로 구분). `GET /v1/node/failed` 는 최근 실패한 노드만.
  - `GET /v1/query` 최근 쿼리 요약(`state`, `queryStats`, `session.user`), `GET /v1/query/<id>` 상세(스테이지 트리 `outputStage`), `DELETE /v1/query/<id>` 취소(204). `/v1/thread` 스레드 덤프, `/ui/` 는 Web UI.
  - `POST /v1/statement` 은 **쿼리를 등록만** 한다. 응답의 `nextUri`(`/v1/statement/queued/...`) 를 클라이언트가 따라가야 제출되고, 그 전엔 `/v1/query/<id>` 가 410 이고 목록에도 없다 (`test_graceful_shutdown_finishes_running_query_then_exits`).
- **jmx 카탈로그**: `jmx.current."<MBean 이름>"` 테이블에 `node` 열이 붙어 모든 노드의 값을 모아 준다. `java.lang:type=Runtime` 은 coordinator·worker 둘 다 있지만, `com.facebook.presto.execution:name=QueryManager` 는 **coordinator 에만** 있다. `SELECT count(*)` 처럼 열을 하나도 안 고르면 `must provide at least one column` 오류라서 열 이름을 적어야 한다. `jmx.history` 는 `jmx.dump-tables` 를 설정해야 테이블이 생긴다.
- **우아한 종료** (`shutdown.grace-period`, 기본 2분, 실습은 10초): 워커 자신의 8080 에 `PUT /v1/info/state` 본문 `"SHUTTING_DOWN"` → 200, 상태가 `"SHUTTING_DOWN"` 으로 바뀐다. 그 사이에도 `system.runtime.nodes` 에는 `active` 로 보인다. 실행 중이던 sf100 집계는 정상 완료(600,037,902 행) 되고, 끝난 뒤 grace-period 를 기다려 JVM 이 종료된다(컨테이너 `exited 0`). 워커가 0 개가 되면 새 쿼리는 `WAITING_FOR_RESOURCES` 로 `query-manager.required-workers-max-wait`(5분) 를 기다리다 `Insufficient active worker nodes` 로 실패한다.
- **워커 상실** (`docker kill`): coordinator 는 `query.remote-task.min/max-error-duration`(기본 1/5 분, 실습은 20/30 초) 동안 태스크 상태 조회를 재시도하고, 넘으면 쿼리를 `TOO_MANY_REQUESTS_FAILED` (`Encountered too many errors talking to a worker node...`) 로 실패시킨다. `/v1/node/failed` 에 `recentFailureRatio` 가 올라간 노드와 `lastFailureInfo`(`Connection refused` 등) 가 보이고 `/v1/cluster.activeWorkers` 가 0 이 된다. 워커를 다시 띄우면 discovery 로 재등록되어 `active` 2 노드가 된다.

## 헷갈렸던 점 / 함정
- 우아한 종료는 "진행 중 쿼리가 끝나면 즉시 종료" 가 아니라 **grace-period 를 더 기다린다** (기본 2분). 기본값 그대로 실습하면 컨테이너가 2분 넘게 살아 있어 죽은 줄 안다.
- 재시도 기본값이 5분이라 워커가 죽으면 쿼리가 5분 동안 매달린다. 빠른 실패를 원하면 `query.remote-task.max-error-duration` 을 줄인다 (단, 짧은 네트워크 끊김에도 실패한다).
- `docker compose up -d presto-worker` 는 설정 파일이 바뀌었으면 의존하는 `presto` 까지 재생성한다. 테스트 중 compose 파일을 고치면 안 된다.
- `/v1/node` 는 클러스터의 "현재 노드 목록" 이 아니다. 노드 목록은 `system.runtime.nodes` 로 본다.

## 오해 → 실제
- **오해**: `POST /v1/statement` 를 보내면 바로 쿼리가 실행되어 `/v1/query` 에 보인다.
  **실제**: `nextUri` 를 한 번은 따라가야 제출된다. 그 전엔 410 이고 목록에 없다.
- **오해**: 워커를 kill 하면 쿼리가 곧바로 `REMOTE_TASK_ERROR` 로 실패한다.
  **실제**: max-error-duration 만큼 재시도한 뒤 `TOO_MANY_REQUESTS_FAILED` 다 (`test_killed_worker_fails_query_and_shows_in_failed_nodes`, 실습 설정 30초 → 약 35초).
- **오해**: `QueryManager` MBean 은 노드마다 있다.
  **실제**: coordinator 에만 있다 (`test_jmx_catalog_exposes_both_nodes`).
- 맞은 예측: 우아한 종료 중 실행 쿼리 완료, 워커 0 개면 `WAITING_FOR_RESOURCES`, `/v1/node/failed` 에 기록.

## 대응 테스트
- [tests/test_13_operations.py](../tests/test_13_operations.py) (약 2분, 워커를 내렸다 되살린다)

## 참고
- Web UI / 쿼리 상태: https://prestodb.io/docs/current/admin/web-interface.html
- JMX 메트릭: https://prestodb.io/docs/current/admin/jmx-metrics.html , JMX 커넥터: https://prestodb.io/docs/current/connector/jmx.html
- 우아한 종료 (release 0.128): https://prestodb.io/docs/current/release/release-0.128.html
- 속성 (`shutdown.grace-period`, `query.remote-task.max-error-duration`): https://prestodb.io/docs/current/admin/properties.html
- 클라이언트 프로토콜: https://prestodb.io/docs/current/develop/client-protocol.html
