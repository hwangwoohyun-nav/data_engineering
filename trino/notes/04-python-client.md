# 04. Python 클라이언트

**한 줄 요약**: `trino` 패키지는 **HTTP 프로토콜의 얇은 포장**이다. `POST /v1/statement` 로 쿼리를 내고 응답의 `nextUri` 를 끝까지 GET 하면서 페이지 단위로 결과를 받는다. `execute()` 는 첫 데이터 페이지가 올 때까지 막히고, 그 뒤는 클라이언트가 당기는 만큼 서버가 만든다.

## 핵심 개념
- **프로토콜 그대로**: `requests` 만으로도 된다. 첫 응답엔 `id`, `stats.state`(QUEUED…), `nextUri` 가 있고 보통 `data` 는 없다. `nextUri` 를 따라가며 `data` 를 모으고, 마지막 응답엔 `nextUri` 가 없고 `columns` 와 `state=FINISHED` 가 있다. tiny `lineitem` 60,175 행도 여러 페이지로 온다 (`test_raw_protocol_post_then_follow_next_uri`). 사용자는 `X-Trino-User` 헤더 하나로 정해진다 (인증 없음, 11장).
- **execute() 와 스트리밍**: 큰 SELECT 는 `execute()` 가 첫 페이지를 받고 돌아오며 쿼리는 아직 `RUNNING`. `fetchone()` 때마다 필요한 페이지를 더 받는다 (클라이언트가 안 받으면 서버 버퍼가 차서 멈추는 backpressure). 집계처럼 결과가 한 행이면 `execute()` 가 돌아왔을 때 결과는 다 나왔지만 **상태는 마지막 `nextUri` 를 받아야 FINISHED** 가 된다. `cursor.description` 은 `(이름, 타입, …)`, SELECT 의 `rowcount` 는 -1 (`test_execute_blocks_until_first_rows_then_streams`).
- **DML/DDL 결과**: `INSERT`/`CTAS` 는 영향 행 수를 한 행으로 돌려주고 클라이언트가 `rowcount` 와 `update_type`("INSERT", "CREATE TABLE") 에 넣는다 (`test_dml_reports_rowcount_and_update_type`). DDL 도 마지막 `nextUri` 까지 받아야 끝나므로 헬퍼 `run()` 은 항상 `fetchall()` 한다.
- **파라미터**: `cur.execute("SELECT ? + ?", (1, 2))` 는 클라이언트가 값을 끼워 넣는 게 아니라 서버의 `EXECUTE IMMEDIATE 'SELECT ? + ?, ?' USING 1,2,'O''Reilly'` 로 보낸다. 따옴표 처리는 서버 몫이고 `Decimal`/`date` 같은 타입도 리터럴로 변환된다. params 는 list/tuple 만 (`test_parameters_use_execute_immediate`). (옛 방식 `legacy_prepared_statements=True` 는 PREPARE/EXECUTE/DEALLOCATE 세 문장)
- **세션 속성**: `SET SESSION x = ...` 를 실행하면 서버가 `X-Trino-Set-Session` 헤더로 돌려주고 클라이언트가 `conn._client_session.properties` 에 기억해 다음 요청마다 보낸다. `RESET SESSION` 으로 지운다. 연결 때 `session_properties=`, `timezone=`, `source=`, `client_tags=` 로도 준다. 커넥터 속성은 `카탈로그.이름` 형식(`postgres.join_pushdown_enabled`). `query_max_execution_time='1s'` 를 걸면 느린 쿼리가 `EXCEEDED_TIME_LIMIT` 로 실패한다 (`test_session_properties_stick_to_the_connection`).
- **예외 계층**: `TrinoUserError`(ProgrammingError) / `TrinoInternalError`(InternalError) / `TrinoExternalError`(OperationalError, 커넥터 밖 시스템 오류) 는 모두 `TrinoQueryError` 이고 `error_name`, `error_type`, `error_code`(정수), `query_id`, `message` 를 가진다. 서버에 못 붙으면 `TrinoConnectionError`(OperationalError). DB-API 2.0 의 `DatabaseError` 계층에 맞춰져 있다 (`test_exception_hierarchy_and_error_fields`).
- **트랜잭션**: `connect(isolation_level=READ_UNCOMMITTED)` + `start_transaction()` 은 `START TRANSACTION` 을 보내고 트랜잭션 id 를 받는다. 하지만 memory 커넥터는 쓰기에 트랜잭션을 지원하지 않아 `AUTOCOMMIT_WRITE_CONFLICT`("Catalog only supports writes using autocommit") 다. 다중 문장 트랜잭션은 커넥터가 지원해야 한다 (`test_transactions_need_connector_support`).
- **타입 변환 끄기**: `legacy_primitive_types=True` 면 decimal/date/timestamp 가 서버 문자열 그대로 온다 (나노초 보존) (`test_legacy_primitive_types_returns_strings`).
- **SQLAlchemy**: `trino://user@host:port/catalog/schema` URL, `inspect()` 로 테이블/열 반영, `Table(..., autoload_with=engine)` 로 ORM 식 쿼리 (`test_sqlalchemy_dialect`). dbt-trino 도 이 클라이언트 위에 있다 (13장).

## 헷갈렸던 점 / 함정
- `system.runtime.queries` 엔 `source` 는 있지만 `client_tags` 열이 없다. 태그는 REST `GET /v1/query/{id}` 의 `session.clientTags` 로 본다.
- `tpch` 카탈로그엔 세션 속성이 없다(`tpch.splits_per_node` 는 카탈로그 속성). 커넥터 세션 속성 목록은 `SHOW SESSION LIKE 'postgres.%'` 로 확인한다.
- `SHOW SESSION` 의 기본값 표기는 `100.00d` 처럼 소수점이 붙는다.
- 커서를 fetch 하지 않고 닫으면 클라이언트가 `DELETE` 를 보내 서버엔 `USER_CANCELED` 로 남는다. DDL 도 `fetchall()` 까지 해야 "완료" 다.

## 오해 → 실제
- **오해**: 집계 쿼리는 `execute()` 가 돌아오면 `cursor.stats["state"]` 가 `FINISHED` 다 (01장에서 그렇게 봤다).
  **실제**: 01장은 `fetchall()` 뒤에 본 것이었다. `execute()` 직후엔 `RUNNING`/`FINISHING` 일 수 있고 마지막 `nextUri` 를 받아야 `FINISHED`. (`test_execute_blocks_until_first_rows_then_streams`)
- **오해**: 트랜잭션 안의 memory 쓰기는 `NOT_SUPPORTED` 다.
  **실제**: 전용 코드 `AUTOCOMMIT_WRITE_CONFLICT`. (`test_transactions_need_connector_support`)
- **오해**: `TrinoInternalError` 는 DB-API 의 `OperationalError` 다.
  **실제**: `InternalError`. `OperationalError` 는 `TrinoExternalError` 와 `TrinoConnectionError`. (`test_exception_hierarchy_and_error_fields`)
- **예측 (맞음)**: 결과는 nextUri 폴링으로 페이지 단위로 온다, `SET SESSION` 은 연결에 붙는다, 파라미터는 `EXECUTE IMMEDIATE ... USING`, memory 는 트랜잭션 쓰기 불가.

## 대응 테스트
- [tests/test_04_python_client.py](../tests/test_04_python_client.py)

## 참고
- 클라이언트 README: https://github.com/trinodb/trino-python-client
- 클라이언트 프로토콜: https://trino.io/docs/current/develop/client-protocol.html
- 세션 속성: https://trino.io/docs/current/sql/set-session.html , https://trino.io/docs/current/admin/properties.html
- EXECUTE IMMEDIATE: https://trino.io/docs/current/sql/execute-immediate.html
