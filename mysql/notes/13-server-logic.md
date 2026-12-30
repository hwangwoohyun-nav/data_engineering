# 13. 서버 쪽 로직: INSERT 변형, 저장 루틴, 트리거, 이벤트, 뷰, PREPARE, JSON Duality View

한 줄 요약: MySQL 의 "서버 안 로직" 은 대부분 **binlog 에는 결과 행만** 남는다(ROW 포맷): 프로시저 CALL, 트리거가 쓴 행, 이벤트가 쓴 행 모두 그냥 `Write_rows` 이고 레플리카는 트리거/이벤트를 다시 실행하지 않는다(이벤트는 `REPLICA_SIDE_DISABLED`). INSERT 변형은 affected rows 로 무슨 일이 있었는지 말한다(ODKU 1/2/0, REPLACE 2, IGNORE 0) 그리고 충돌한 INSERT 도 AUTO_INCREMENT 를 소모한다. 뷰는 MERGE 면 기반 인덱스를 타고 집계가 있으면 임시 테이블이며, 26.10 의 JSON Duality View 는 문서 하나의 INSERT/UPDATE/DELETE 를 기반 테이블 여러 행으로 분해한다.

## 핵심 개념

### INSERT 변형과 affected rows
| 문장 | 결과 | affected rows |
|---|---|---|
| `INSERT … ON DUPLICATE KEY UPDATE` | 새 행 / 갱신 / 값 동일 | 1 / 2 / 0 |
| `REPLACE` | 기존 행 DELETE + INSERT (AUTO_INCREMENT id 가 바뀐다) | 2 |
| `INSERT IGNORE` | 1062 가 경고로, 행 없음 | 0 |
- `VALUES(col)` 은 deprecated(1287) → `INSERT … VALUES (…) AS new ON DUPLICATE KEY UPDATE v = new.v`.
- 충돌한 INSERT 도 AUTO_INCREMENT 를 소모한다(`innodb_autoinc_lock_mode=2`): 반복 upsert 테이블은 id 가 성큼성큼 뛴다. 갱신된 행의 id 가 필요하면 `id = LAST_INSERT_ID(id)` 관용구.
- ROW binlog 에선 REPLACE 도 ODKU 도 `Update_rows` 다. UPDATE 의 affected rows 기본은 "실제로 바뀐 행" 이고 `CLIENT_FOUND_ROWS` 플래그를 주면 "매치한 행" (ORM 의 낙관적 잠금 검사에 중요).

### 저장 함수/프로시저
- binlog 가 켜져 있으면 함수는 `DETERMINISTIC`/`NO SQL`/`READS SQL DATA` 중 하나를 선언해야 한다(1418, `log_bin_trust_function_creators=0`). 프로시저는 결과 집합 여러 개 + `OUT` 인자를 돌려주고 클라이언트는 `nextset()` 으로 **끝까지 읽어야** 한다(안 읽으면 그 연결은 "Connection not available").
- `DEFINER` 가 없는 사용자여도 Note 1449 만 내고 만들어진다(`SET_ANY_DEFINER`). 기본 `SQL SECURITY DEFINER` 라 `EXECUTE` 권한만 있는 사용자가 함수 안에서 base 테이블을 읽을 수 있다(테이블 직접 SELECT 는 1142).
- ROW binlog 에 `CALL` 은 없고 프로시저가 만든 행 이벤트만 있다.

### 트리거
- `BEFORE` 는 `NEW` 를 고치고, 같은 시점의 트리거는 `PRECEDES/FOLLOWS` 로 순서(`ACTION_ORDER`) 를 정한다. `SIGNAL SQLSTATE '45000'` 으로 문장을 거부한다.
- 트리거가 쓴 행은 원 문장과 같은 트랜잭션의 행 이벤트로 binlog 에 들어간다. 레플리카엔 트리거 정의도 복제되지만 **행 이벤트를 적용할 뿐 트리거를 다시 실행하지 않는다**(`NOW(6)` 가 소스와 똑같다). 9.7+ 의 FK 캐스케이드 트리거는 `enable_cascade_triggers`(기본 OFF).

### 이벤트 스케줄러
- `event_scheduler=ON` 이면 `event_scheduler` 사용자 스레드가 돈다. `EVERY 1 SECOND` 는 1초마다, `AT …` 일회성은 끝나면 **삭제**(`ON COMPLETION NOT PRESERVE` 기본, binlog 에 `DROP EVENT IF EXISTS` 가 서버 이름으로 남는다) 되고 `PRESERVE` 면 `DISABLED` 로 남는다.
- 레플리카의 이벤트는 `REPLICA_SIDE_DISABLED`: 승격하면 `ALTER EVENT … ENABLE` 이 필요하다.

### 뷰
- MERGE 뷰는 뷰 조건이 기반 테이블 인덱스 조회로 합쳐지고(`Index lookup on base using grp`), 집계/DISTINCT/`ALGORITHM=TEMPTABLE` 뷰는 `Materialize` 뒤 테이블 스캔이며 갱신 불가(`IS_UPDATABLE=NO`, 1288).
- `WITH CHECK OPTION` 이 없으면 뷰 조건 밖의 행도 INSERT/UPDATE 되어 뷰에서 사라진다(있으면 1369). 기반 열을 지워도 뷰는 막지 않고 조회 때 1356, `CHECK TABLE` 은 `Corrupt`.
- 기본 `SQL SECURITY DEFINER`: 뷰에만 SELECT 권한이 있으면 base 를 못 읽는 사용자도 조회된다. `INVOKER` 뷰는 호출자 권한이라 1356.

### PREPARE 와 기타
- 서버 측 prepared statement 는 **세션 전용**(다른 세션에서 1243), DDL 도 된다(식별자 자리는 `?` 불가 1064), 서버 전체 한도 `max_prepared_stmt_count`(16382, 초과 1461 → 풀에서 PREPARE 누수 주의). connector 의 `cursor(prepared=True)` 는 `Com_stmt_prepare` 가 느는 진짜 바이너리 프로토콜이고 기본 cursor 는 클라이언트 쪽 문자열 치환이다.
- 재귀 CTE/윈도우/`LATERAL`(그룹별 top-1) 지원. 다중 문장은 서버가 `CLIENT_MULTI_STATEMENTS` 없이는 1064 로 거부하지만 **mysql-connector 26.10(C ext) 은 그 플래그를 기본으로 켠다** → 결과 집합을 다 읽지 않으면 다음 쿼리가 실패.
- `GET DIAGNOSTICS CONDITION 1 … MYSQL_ERRNO, MESSAGE_TEXT` + `CONTINUE HANDLER` 로 프로시저 안에서 오류를 잡는다. `GET_LOCK(name, timeout)` 은 서버 전역 이름 잠금(`metadata_locks` 의 `USER LEVEL LOCK`), 연결이 끊기면 풀린다. 쿼리 속성은 `INSTALL COMPONENT 'file://component_query_attributes'` 뒤 `cursor.add_attribute()` → `mysql_query_attribute_string()` 으로 읽는다(SQL 텍스트를 안 바꾸는 trace id 전달).

### JSON Duality View (26.10)
- `CREATE JSON DUALITY VIEW v AS SELECT JSON_DUALITY_OBJECT( WITH (INSERT, UPDATE, DELETE) '_id': pk, 'k': col, 'children': (SELECT JSON_ARRAYAGG(JSON_DUALITY_OBJECT(…)) FROM child WHERE child.fk = parent.pk)) FROM parent`. `information_schema.TABLES` 엔 `VIEW`, 구성은 `JSON_DUALITY_VIEWS`/`JSON_DUALITY_VIEW_TABLES`.
- 문서 하나를 INSERT 하면 기반 행 여러 개(affected 3), 문서로 UPDATE 하면 빠진 자식 행은 삭제된다. 문서엔 `_metadata.etag` 가 붙고 etag 없이 덮어쓰면 경고 6493. 다중 문서 INSERT 6482, `_id`(PK) 변경 6496, 태그 없는 뷰에 쓰기 6490, 루트 WHERE 6457.

## 헷갈렸던 점 / 함정
- 프로시저 CALL 뒤 결과를 끝까지 안 읽으면 그 연결이 조용히 죽는다(이 장의 테스트 헬퍼 `call()`).
- 뷰 ALGORITHM 은 `information_schema.VIEWS` 에 없다(`SHOW CREATE VIEW` 로).
- `information_schema.TABLES.AUTO_INCREMENT` 는 통계 캐시(`information_schema_stats_expiry`) 라 세션에서 0 으로 놓고 본다.

## 오해 → 실제
- 오해: mysql-connector 도 다른 드라이버처럼 `SELECT 1; SELECT 2` 를 플래그 없이는 거부한다. → 실제: 26.10 C 확장은 `CLIENT_MULTI_STATEMENTS` 를 기본으로 켜서 통과시키고 두 번째 결과를 안 읽으면 다음 쿼리가 실패한다. 서버 기본 거부는 PyMySQL 로 확인 (`test_cte_window_lateral_multi_statements_user_variables`).
- 오해: ODKU 에서 갱신으로 끝나면 AUTO_INCREMENT 는 소모되지 않는다. → 실제: 소모된다 (`test_insert_variants_affected_rows_and_auto_increment`).
- 오해: 레플리카는 받은 행 이벤트에 자기 트리거를 다시 건다. → 실제: 트리거가 쓴 행도 이벤트로 오므로 다시 실행하지 않는다 (`test_triggers`).
- 오해: `JSON_DUALITY_OBJECT` 는 `{…}` 객체 리터럴을 받는다. → 실제: 괄호 안에 `'key': expr` 쌍을 바로 쓰고 태그는 `WITH (INSERT, UPDATE, DELETE)` 로 앞에 둔다 (`test_json_duality_view`).

## 대응 테스트
- [tests/test_13_server_logic.py](../tests/test_13_server_logic.py)

## 참고
- INSERT … ON DUPLICATE KEY UPDATE: https://dev.mysql.com/doc/refman/26.10/en/insert-on-duplicate.html , REPLACE: https://dev.mysql.com/doc/refman/26.10/en/replace.html , affected rows: https://dev.mysql.com/doc/c-api/9.7/en/mysql-affected-rows.html
- 저장 루틴과 binlog: https://dev.mysql.com/doc/refman/26.10/en/stored-programs-logging.html , DEFINER/`SET_ANY_DEFINER`: https://dev.mysql.com/doc/refman/26.10/en/stored-objects-security.html
- 트리거: https://dev.mysql.com/doc/refman/26.10/en/create-trigger.html , 복제와 트리거: https://dev.mysql.com/doc/refman/26.10/en/replication-features-triggers.html , `enable_cascade_triggers`: https://dev.mysql.com/doc/refman/26.10/en/server-system-variables.html#sysvar_enable_cascade_triggers
- 이벤트 스케줄러: https://dev.mysql.com/doc/refman/26.10/en/event-scheduler.html , 복제와 이벤트: https://dev.mysql.com/doc/refman/26.10/en/replication-features-invoked.html
- 뷰 알고리즘: https://dev.mysql.com/doc/refman/26.10/en/view-algorithms.html , 갱신 가능 뷰: https://dev.mysql.com/doc/refman/26.10/en/view-updatability.html
- PREPARE: https://dev.mysql.com/doc/refman/26.10/en/sql-prepared-statements.html , LATERAL: https://dev.mysql.com/doc/refman/26.10/en/lateral-derived-tables.html , GET DIAGNOSTICS: https://dev.mysql.com/doc/refman/26.10/en/get-diagnostics.html , GET_LOCK: https://dev.mysql.com/doc/refman/26.10/en/locking-functions.html , 쿼리 속성: https://dev.mysql.com/doc/refman/26.10/en/query-attributes.html
- JSON Duality View: https://dev.mysql.com/doc/refman/26.10/en/json-duality-views.html , 구문: https://dev.mysql.com/doc/refman/26.10/en/create-json-duality-view.html , DML: https://dev.mysql.com/doc/refman/26.10/en/json-duality-views-updatable.html
