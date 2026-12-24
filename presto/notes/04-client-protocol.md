# 04. Python 클라이언트와 REST 프로토콜

**한 줄 요약**: Presto 클라이언트는 전부 **`POST /v1/statement` 한 번 + `nextUri` 를 끝까지 따라가는 GET** 이다. `presto-python-client` 의 `execute()` 는 그 폴링을 끝까지 하고 모든 행을 메모리에 쌓은 뒤 돌아오며, 파라미터·세션 속성·트랜잭션도 전부 SQL 문과 `X-Presto-*` 헤더로 번역된다.

## 핵심 개념
- **프로토콜**: `POST /v1/statement`(본문 = SQL, 필수 헤더 `X-Presto-User`; 없으면 400 `User must be set`) → 응답에 `id`, `nextUri`, `stats.state`(처음엔 `WAITING_FOR_PREREQUISITES`). `nextUri` 는 `/v1/statement/queued/...` 였다가 `/v1/statement/executing/...` 로 바뀌고, 각 GET 응답에 `columns`(이름·타입·`typeSignature`), `data`(행 묶음), `stats` 가 실린다. `nextUri` 가 없으면 끝. 상태는 `QUEUED → RUNNING → FINISHED`. `DELETE nextUri`(또는 `/v1/query/<id>`) 가 취소다. `X-Presto-Source`, `X-Presto-Client-Tags` 는 `/v1/query/<id>` 의 `session.source`/`clientTags` 와 `system.runtime.queries.source` 로 보인다.
- **`execute()` 는 끝까지 간다**: `cursor.execute()` 가 돌아오면 이미 `cursor.stats["state"] == "FINISHED"` 이고 `system.runtime.queries` 도 FINISHED 다. 모든 행이 클라이언트 메모리에 있고 `fetchone/fetchmany/fetchall` 은 그 버퍼를 읽을 뿐이다. 큰 결과는 `LIMIT` 을 걸어야 한다. `rowcount` 는 항상 -1, `description` 은 `(name, type, None×5)` 7-튜플.
- **파라미터 = 서버 prepared statement**: `execute(sql, (1, 'ARG%'))` 는 `PREPARE st_<uuid> FROM <sql>` → `EXECUTE st_<uuid> USING 1,'ARG%'` → `DEALLOCATE PREPARE st_<uuid>` 세 쿼리를 보낸다 (`system.runtime.queries` 에 셋 다 남는다). 값은 클라이언트가 리터럴로 바꾼다: `date → DATE '...'`, `datetime → TIMESTAMP '...'`, `list → ARRAY[..]`, `dict → MAP(..)`, `None → NULL`. `decimal.Decimal` 은 `NotSupportedError`. `executemany` 도 `NotSupportedError`.
- **세션 속성**: `connect(session_properties={...})` 는 `X-Presto-Session: k=v,...` 헤더로 나간다. `SET SESSION k = v` 를 실행하면 서버가 `X-Presto-Set-Session` 으로 돌려주고 클라이언트가 헤더에 저장해 다음 쿼리부터 적용된다. `RESET SESSION` 은 `X-Presto-Clear-Session`. 없는 속성은 `SYNTAX_ERROR: Session property nope does not exist`. `SHOW SESSION` 의 열은 `(name, value, default, type, description)`.
- **예외 체계**: 쿼리 실패는 `PrestoUserError`/`PrestoExternalError`/`PrestoInternalError`(공통 부모 `PrestoQueryError`) 로, `error_name`(`SYNTAX_ERROR`), `error_code`(1), `error_type`(`USER_ERROR`), `query_id`, `failure_info`(dict) 를 갖는다. **PEP 249 의 `DatabaseError` 계열이 아니라** `except DatabaseError` 로 못 잡는다. 연결 실패는 `requests.exceptions.ConnectionError` 가 그대로 올라온다 (`max_attempts` 만큼 지수 백오프로 재시도한 뒤).
- **트랜잭션**: `isolation_level=IsolationLevel.SERIALIZABLE` 로 연결하면 `cursor()` 시점에 `START TRANSACTION` 을 보내고 응답 헤더 `X-Presto-Started-Transaction-Id` 를 받아 이후 요청의 `X-Presto-Transaction-Id` 로 붙인다. 하지만 클라이언트는 격리 수준을 문장에 넣지 않아 `system.runtime.transactions` 엔 서버 기본값 **`READ UNCOMMITTED`** 로 보인다. `commit()`/`rollback()` 은 `COMMIT`/`ROLLBACK` 문. 트랜잭션의 실제 의미는 커넥터에 달렸고, memory 커넥터의 `CREATE SCHEMA` 는 다른 연결에 즉시 보이며 `ROLLBACK` 해도 남는다. 기본 `isolation_level` 은 `AUTOCOMMIT`(0) 이고 autocommit 쿼리도 서버 안에선 짧은 트랜잭션으로 돈다 (`runtime.transactions` 에 잠깐 보인다).

## 헷갈렸던 점 / 함정
- 다 읽은 커서에 `fetchall()` 을 또 부르면 `TypeError: 'NoneType' object is not iterable` 다 (0.8.4 의 `PrestoResult.__iter__` 가 순회 뒤 `_rows = None` 으로 만든다). 결과는 한 번만 읽는다.
- `fetchone()` 이 "조금씩 가져온다" 고 믿으면 안 된다. HTTP 는 `execute()` 안에서 끝난다.
- 0.8.4 는 2023 년 릴리스고 README 의 지원 Python 버전(2.7~3.7) 은 오래된 문구다. 3.12 에서 동작은 하지만 Set-Catalog/Schema 미처리(02장)·`fetchall` 버그·`Decimal` 미지원처럼 손볼 곳이 있다.
- `X-Presto-*` 헤더 중 `User/Catalog/Schema/Source/Session/Transaction-Id` 는 `http_headers=` 로 덮어쓸 수 없다 (`ValueError`). `Client-Tags`, `Client-Info`, `Time-Zone` 은 넣을 수 있다.

## 오해 → 실제
- **오해**: `isolation_level=SERIALIZABLE` 로 연결하면 서버 트랜잭션도 SERIALIZABLE 이 된다.
  **실제**: 클라이언트는 `START TRANSACTION` 만 보내고 격리 수준을 붙이지 않는다. `system.runtime.transactions.isolation_level` 은 `READ UNCOMMITTED`(서버 기본). `isolation_level` 인자는 "트랜잭션을 열지 말지" 만 정한다 (`test_transactions_are_started_without_isolation_level`).
- **오해**: `ROLLBACK` 하면 트랜잭션 안에서 만든 memory 스키마가 사라진다.
  **실제**: 남는다. 커밋 전에도 다른 연결에서 보였다. memory 커넥터의 메타데이터 연산은 트랜잭션 격리가 없다 (같은 테스트).
- 맞은 예측: `execute()` 가 FINISHED 까지 폴링, 파라미터는 PREPARE/EXECUTE/DEALLOCATE 3 쿼리, `PrestoUserError` 는 `DatabaseError` 가 아님, `X-Presto-User` 없으면 400, REST 상태는 QUEUED→RUNNING→FINISHED.

## 대응 테스트
- [tests/test_04_client_protocol.py](../tests/test_04_client_protocol.py)

## 참고
- REST Statement 리소스: https://prestodb.io/docs/current/rest/statement.html , Query 리소스: https://prestodb.io/docs/current/rest/query.html
- python 클라이언트 소스(dbapi.py, client.py, transaction.py, exceptions.py): https://github.com/prestodb/presto-python-client
- PREPARE/EXECUTE/DEALLOCATE: https://prestodb.io/docs/current/sql/prepare.html , https://prestodb.io/docs/current/sql/execute.html
- SET SESSION / RESET SESSION / SHOW SESSION: https://prestodb.io/docs/current/sql/set-session.html
- START TRANSACTION: https://prestodb.io/docs/current/sql/start-transaction.html
- 헤더 목록: https://github.com/prestodb/presto/blob/0.300/presto-client/src/main/java/com/facebook/presto/client/PrestoHeaders.java
