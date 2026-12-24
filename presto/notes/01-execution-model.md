# 01. 쿼리 실행 모델: stage, task, split

**한 줄 요약**: coordinator 는 SQL 을 **논리 계획 → 원격 교환(RemoteExchange) 지점에서 잘라 fragment 로 → 각 fragment 를 stage 로** 만들고, stage 마다 worker 에 task 를 보내며, task 는 split 단위로 데이터를 처리한다. `EXPLAIN` 이 계획을, `system.runtime.*` 와 `GET /v1/query/<id>` 가 실행 상태를 보여 준다.

## 핵심 개념
- **계획의 두 층**: `EXPLAIN (TYPE LOGICAL)` 은 트리 하나, `EXPLAIN (TYPE DISTRIBUTED)` 는 `Fragment N [종류]` 여러 개다. 논리 계획의 `RemoteStreamingExchange[... GATHER/REPARTITION]` 가 있는 자리가 분산 계획에서 fragment 경계(`RemoteSource[N]`) 가 된다. fragment 종류는 `SINGLE`(한 노드), `HASH`(해시 분배), `SOURCE`(split 이 있는 노드), `BROADCAST`, `ROUND_ROBIN`.
- **GROUP BY 는 fragment 3개**: `Fragment 2 [SOURCE]` 가 스캔 + `Aggregate(PARTIAL)`, `Fragment 1 [HASH]` 가 `Aggregate(FINAL)`, `Fragment 0 [SINGLE]` 이 `Output`. 단순 `SELECT *` 는 `SOURCE` + `SINGLE` 2개다.
- **stage = fragment 의 실행 인스턴스, task = stage 를 한 worker 에서 돌리는 단위, split = task 가 처리하는 데이터 조각**. worker 가 1대라 stage 마다 task 가 정확히 하나였고 전부 `presto-worker` 에서 돌았다 (`node-scheduler.include-coordinator=false` 라 coordinator 는 실행에 참여하지 않는다). task id 는 `<query_id>.<stage>.<stage 실행>.<task>.<시도>` 꼴이다.
- **split 수**: `SOURCE` stage 의 split 은 커넥터가 만든다. tpch 커넥터는 노드당 `tpch.splits-per-node`(기본 = 프로세서 수) 개를 만들어, 48 코어 머신에선 `nation` 25행을 읽는 데도 split 48개가 생긴다. 중간/출력 stage 의 "splits" 는 드라이버(파이프라인 인스턴스) 수다 (`task.concurrency` 기본 16). 클라이언트 `cursor.stats["totalSplits"]` 는 모든 stage 의 합(16+32+48=96) 이다.
- **부분 집계의 효과**: `count(*) FROM sf1.lineitem` 에서 SOURCE task 는 600만 행을 읽고 split 수만큼(48) 의 부분 count 행만 내보낸다. 출력 stage 는 그 48행을 받아 1행을 만든다 (`raw_input_rows`/`output_rows` 로 확인).
- **관찰 창구**: `system.runtime.queries`(state, user, source, queued_time_ms, analysis_time_ms, created/started/end), `system.runtime.tasks`(splits, completed_splits, raw_input_rows, output_rows, ...), `GET /v1/query/<id>`(`state`, `queryStats` 의 createTime/executionStartTime/endTime/totalTasks, `outputStage.subStages` 트리). `EXPLAIN ANALYZE` 는 **쿼리를 실제로 실행** 하고 fragment 마다 `[FINISHED]`, CPU, Input/Output 행 수를 붙여 보여 준다.
- **상태 전이** (Web UI 문서 기준): `QUEUED → PLANNING → STARTING → RUNNING (↔ BLOCKED) → FINISHING → FINISHED | FAILED`. `BLOCKED` 는 메모리/split/버퍼를 기다리거나 클라이언트가 결과를 느리게 가져갈 때 들어가는 정상 상태다. 끝 상태는 FINISHED 와 FAILED 둘뿐이다. 죽이는 방법은 두 가지인데 결과는 둘 다 `FAILED` 다:
  - `CALL system.runtime.kill_query(query_id => ..., message => ...)` → 클라이언트는 `ADMINISTRATIVELY_KILLED`(USER_ERROR, 코드 38) 를 받고 메시지에 `Query killed. Message: <message>` 가 들어간다.
  - 클라이언트 `cursor.cancel()`(`DELETE /v1/query/<id>`) → `USER_CANCELED`(코드 3), `Query was canceled`.
- **`EXPLAIN (TYPE VALIDATE)`** 는 계획만 세우고 `true` 를 돌려주며, 틀린 SQL 이면 실행과 같은 에러(`Column 'nope' cannot be resolved`) 를 낸다. **`TYPE IO, FORMAT JSON`** 은 읽는 테이블/열 제약(`inputTableColumnInfos`) 을 JSON 으로 준다.
- `tpch.tiny` 는 scale factor 0.01 이다 (계획에 `nation:sf0.01` 로 찍힌다). `sf1`, `sf10`, `sf1000` 은 그 자리에서 생성되므로 큰 sf 는 "오래 걸리는 쿼리" 를 만들 때 쓴다.

## 헷갈렸던 점 / 함정
- 논리 계획의 노드 이름은 문서 예시(`RemoteExchange[GATHER]`) 와 달리 0.300 에선 `RemoteStreamingExchange[PlanNodeId N][GATHER - COLUMNAR]` 다. 문자열을 정확히 맞추지 말고 정규식으로 본다.
- 48 코어 머신에선 sf10 lineitem(6천만 행) count 도 4초면 끝난다. 상태 전이를 관찰하려면 sf1000 처럼 큰 sf 로 "RUNNING 이 될 때까지" `wait_for` 한 뒤 죽인다. PLANNING 같은 중간 상태는 너무 짧아 폴링으로 못 잡는다.
- `cursor.cancel()` 뒤에도 `execute()` 는 서버의 에러 응답을 받아 `PrestoUserError(USER_CANCELED)` 를 던진다. 취소 = 예외다.
- 비-SOURCE stage 의 `splits` 컬럼은 데이터 split 이 아니라 드라이버 수라 "split 몇 개" 를 셀 때 섞으면 안 된다.

## 오해 → 실제
- **오해**: `system.runtime.queries` 에 `CANCELED` 같은 별도 상태가 있어서 kill 과 cancel 을 구분할 수 있다.
  **실제**: 둘 다 `FAILED` 다. 구분은 에러 코드(`ADMINISTRATIVELY_KILLED` 38 / `USER_CANCELED` 3) 로만 한다 (`test_kill_query_fails_the_query_with_the_given_message`, `test_client_cancel_is_also_a_failed_query`).
- **오해**: `nation` 25행을 읽는 SOURCE stage 는 split 이 한두 개일 것이다.
  **실제**: 48개 (tpch 커넥터가 노드당 프로세서 수만큼 split 을 만든다). 그래서 25행짜리 GROUP BY 도 `totalSplits` 가 96 이다 (`test_one_task_per_stage_on_the_only_worker`).

## 대응 테스트
- [tests/test_01_execution_model.py](../tests/test_01_execution_model.py)

## 참고
- 개념(stage/task/split/driver): https://prestodb.io/docs/current/overview/concepts.html
- 쿼리 상태 목록(Web UI): https://prestodb.io/docs/current/admin/web-interface.html
- EXPLAIN: https://prestodb.io/docs/current/sql/explain.html , EXPLAIN ANALYZE: https://prestodb.io/docs/current/sql/explain-analyze.html
- system 커넥터(runtime.queries/tasks, kill_query): https://prestodb.io/docs/current/connector/system.html
- REST Query 리소스: https://prestodb.io/docs/current/rest/query.html
- TPCH 커넥터(`tpch.splits-per-node`): https://prestodb.io/docs/current/connector/tpch.html
