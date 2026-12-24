# 01. 쿼리 실행 모델: stage, task, split

**한 줄 요약**: coordinator 는 SQL 을 **fragment 들로 나눈 분산 계획**으로 만들고, 각 fragment 는 실행 시 **stage** 가 되어 worker 마다 **task** 하나로 돌며, task 는 커넥터가 쪼개 준 **split** 을 읽는다. stage 사이는 exchange(`RemoteSource`)로 이어진다.

## 핵심 개념
- **EXPLAIN 의 기본은 분산 계획**: `Fragment 0 [SINGLE]`, `Fragment 1 [tpch:orders:15000]` 처럼 fragment 단위로 나오고 `[]` 안은 그 fragment 의 파티셔닝(SINGLE = 한 task, 커넥터 이름 = 소스 파티셔닝). `count(*)` 는 소스 쪽 `Aggregate[type = PARTIAL]` 과 최종 `Aggregate[type = FINAL]` 두 단계로 나뉘고 사이에 `RemoteSource[sourceFragmentIds = [1]]` 가 있다 (`test_explain_is_distributed_plan_by_default`).
- **`EXPLAIN (TYPE IO, FORMAT JSON)`**: 입력 테이블 목록, 커넥터가 아는 열 제약(tpch 는 `orderstatus ∈ {F,O,P}` 를 알려 준다), 행 수 추정이 JSON 으로 나온다. 어떤 테이블/파티션을 건드릴지 미리 볼 때 쓴다.
- **EXPLAIN 은 실행하지 않고, EXPLAIN ANALYZE 는 실행한다**: 전자는 `processedRows=0`, 후자는 15,000 행을 실제로 읽고 stage 마다 `CPU:`, `Input: 15000 rows` 같은 실측치를 계획에 붙여 준다 (`test_explain_does_not_execute_but_explain_analyze_does`). 09장에서 이걸로 조인 전략을 본다.
- **stage → task → split**: worker 가 하나라 stage 마다 task 가 하나씩(`<query_id>.0`, `<query_id>.1`) 같은 노드에 생긴다. 소스 stage 의 split 수는 커넥터가 정한다: tpch 는 노드당 `tpch.splits-per-node` 개이고 기본값이 **그 노드의 CPU 코어 수**다 (`test_one_task_per_stage_per_worker_and_splits_equal_cores` 가 jmx 의 `availableprocessors` 와 비교). 클라이언트 `cursor.stats["rootStage"]` 에도 같은 stage 트리가 온다.
- **쿼리 상태 전이**: `QUEUED → PLANNING → STARTING → RUNNING → FINISHING → FINISHED`. `system.runtime.queries` 에서 `state` 와 단계별 시간(`queued_time_ms`, `analysis_time_ms`, `planning_time_ms`, `started`, `end`)을 볼 수 있다 (`test_query_lifecycle_states`).
- **취소 두 가지**: 클라이언트 `cancel()` 은 `DELETE /v1/query/{id}` 이고 서버 기록은 `FAILED` + `USER_CANCELED`. 관리자가 `CALL system.runtime.kill_query(query_id, message)` 로 죽이면 `FAILED` + **`ADMINISTRATIVELY_KILLED`** 이고 message 가 클라이언트 예외에 실린다. 둘 다 `error_type=USER_ERROR` 다 (`test_kill_query_fails_the_query_with_user_canceled`, `test_client_cancel_is_the_same_as_kill`).

## 헷갈렸던 점 / 함정
- **`execute()` 는 첫 결과 행이 올 때까지 막힌다**: 집계처럼 결과가 한 행인 쿼리는 `execute()` 가 돌아왔을 때 이미 `FINISHED` 다. 실행 중 상태를 보려면 스레드에서 돌리고 SQL 에 표식 주석을 심어 `system.runtime.queries` 에서 query_id 를 찾았다. 그 조회 자신도 표식을 담고 있어 걸리므로 `query NOT LIKE '%system.runtime.queries%'` 로 뺀다. (04장에서 클라이언트 프로토콜을 본다)
- **tpch 의 `count(*)` 는 터무니없이 빠르다**: 열을 하나도 읽지 않으면 생성기가 행 수만 만든다. sf100 `count(*)` 가 1초, 같은 테이블 `sum(extendedprice*discount)` 는 6초. "느린 쿼리" 가 필요하면 열을 실제로 쓰는 식으로.
- **`count(DISTINCT comment)` on sf10 은 메모리 한도(512MB/노드)에 걸려 `EXCEEDED_LOCAL_MEMORY_LIMIT`**: 10장에서 다시 본다.
- 상태 폴링 간격이 길면 PLANNING/STARTING 같은 짧은 상태를 놓친다. 테스트는 "본 상태들의 순서" 만 단정한다.

## 오해 → 실제
- **오해**: tpch 소스 stage 의 split 은 노드당 4개쯤일 것이다.
  **실제**: 노드당 **CPU 코어 수**(이 머신 48)만큼 생긴다. `tpch.splits-per-node` 기본값이 `availableProcessors` 다. (`test_one_task_per_stage_per_worker_and_splits_equal_cores`)
- **오해**: `kill_query` 로 죽이면 클라이언트 cancel 과 같은 `USER_CANCELED` 다.
  **실제**: `ADMINISTRATIVELY_KILLED` 로 구분된다. 누가 죽였는지 에러 코드만으로 알 수 있다. (`test_kill_query_fails_the_query_with_user_canceled`)
- **오해**: `EXPLAIN (TYPE LOGICAL)` 이 fragment 없는 논리 계획을 준다.
  **실제**: 484 에서는 "no longer supported" 경고와 함께 DISTRIBUTED 결과를 돌려준다. (`test_explain_is_distributed_plan_by_default`)
- **예측 (맞음)**: stage 2개, task 2개(worker 1대). 쿼리 상태는 QUEUED 에서 시작해 FINISHED 로 끝난다.

## 대응 테스트
- [tests/test_01_execution_model.py](../tests/test_01_execution_model.py)

## 참고
- 개념(stage/task/split/exchange): https://trino.io/docs/current/overview/concepts.html
- EXPLAIN: https://trino.io/docs/current/sql/explain.html , EXPLAIN ANALYZE: https://trino.io/docs/current/sql/explain-analyze.html
- system 커넥터(`runtime.queries/tasks`, `kill_query`): https://trino.io/docs/current/connector/system.html
- tpch 커넥터(`tpch.splits-per-node`): https://trino.io/docs/current/connector/tpch.html
