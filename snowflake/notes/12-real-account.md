# 12. 실 계정 전용 기능 (계정 필요)

> **상태: 미검증.** 이 레포 규칙은 "테스트로 통과한 것만 노트에 쓴다" 인데, 이 장은 fakesnow 가 흉내내지 못하는 기능이라 실 Snowflake 계정이 있어야 돈다. 작성 시점에 `.env` 가 없어 [tests/test_12_real_account.py](../tests/test_12_real_account.py) 는 **전부 skip** 됐다. 아래는 테스트가 검증하려는 **예측** 이고, 계정을 넣고 통과시킨 뒤 "오해 → 실제" 를 채워야 한다.

**한 줄 요약(예측)**: 컴퓨트(가상 웨어하우스)·시간(Time Travel)·변경(Stream/Task/Dynamic Table)·권한(RBAC) 은 Snowflake 서비스 계층의 기능이라 에뮬레이터 밖에 있다.

## 실행 방법
```bash
cd snowflake && cp .env.example .env   # SNOWFLAKE_ACCOUNT/USER/PASSWORD(또는 PRIVATE_KEY_FILE)/ROLE/WAREHOUSE
uv run pytest tests/test_12_real_account.py -v
```
테스트는 `LEARN_12_<id>` 접두어의 database/warehouse/role 을 만들고 끝나면 지운다. 웨어하우스·롤을 만들 권한(`ACCOUNTADMIN` 또는 `SYSADMIN`+`SECURITYADMIN`) 이 필요하다. **운영 계정에 돌리지 않는다.**

## 테스트가 확인하려는 것 (예측, 각 항목이 테스트 함수 하나)
- **가상 웨어하우스** (`test_virtual_warehouse_lifecycle`): `CREATE WAREHOUSE ... INITIALLY_SUSPENDED` → `SHOW WAREHOUSES` 에 `SUSPENDED`/`X-Small`; 쿼리를 보내면 `AUTO_RESUME` 으로 깨어남; `ALTER WAREHOUSE SUSPEND`/`SET WAREHOUSE_SIZE`. 크기는 credit 소모 속도를, `AUTO_SUSPEND` 는 유휴 비용을 정한다.
- **Time Travel / UNDROP** (`test_time_travel_and_undrop`): `SELECT ... BEFORE (STATEMENT => '<삭제 query id>')` 가 삭제 전 행 수를 돌려주고, `CREATE TABLE ... CLONE t BEFORE (...)` 로 과거 시점을 복제하며, `DROP` 뒤 `UNDROP TABLE` 이 되살린다. `DATA_RETENTION_TIME_IN_DAYS = 0` 인 transient 테이블은 Time Travel 이 없어 에러.
- **Zero-copy clone** (`test_zero_copy_clone_shares_storage_until_changed`): `information_schema.table_storage_metrics` 에서 clone 의 `bytes` 가 원본보다 작다(변경 전엔 0).
- **Stream** (`test_stream_captures_changes_and_is_consumed_by_dml`): `CREATE STREAM s ON TABLE t` 뒤 INSERT/UPDATE 가 `METADATA$ACTION`/`METADATA$ISUPDATE` 와 함께 보이고, `SYSTEM$STREAM_HAS_DATA` 가 TRUE; 스트림을 읽는 **DML** 이 오프셋을 전진시켜 비운다 (SELECT 만으로는 안 비움).
- **Task** (`test_task_runs_sql_on_a_schedule_or_on_demand`): 만들면 `suspended`, `EXECUTE TASK` 로 즉시 실행, `ALTER TASK RESUME` 으로 스케줄 시작.
- **Dynamic Table** (`test_dynamic_table_refreshes_from_its_query`): `TARGET_LAG` 과 웨어하우스를 가진 선언형 테이블. `ALTER DYNAMIC TABLE REFRESH` 로 즉시 갱신하면 원천 변경이 반영된다.
- **RBAC** (`test_rbac_grants_gate_access`): 새 롤은 DB `USAGE` 가 없으면 객체가 "존재하지 않거나 권한 없음" 으로 보이고, `USAGE ON DATABASE/SCHEMA` + `SELECT ON TABLE` 을 다 줘야 읽힌다. 권한은 롤에 붙고 롤을 사용자에게 준다.
- **쿼리 이력과 결과 재사용** (`test_query_history_and_result_cache`): `TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION())` 에 query id 별 상태/웨어하우스, `RESULT_SCAN(<query id>)` 로 이전 결과를 다시 읽기, `LAST_QUERY_ID()`.

## 헷갈렸던 점 / 함정 (문서 기준, 미검증)
- Time Travel 의 `OFFSET => -N` 은 초 단위이고 보존 기간 안에서만 된다. 테스트는 시간 경쟁을 피하려고 `STATEMENT => query id` 를 썼다.
- 스트림은 "읽으면 비워지는" 큐가 아니다. 같은 트랜잭션에서 스트림을 소스로 한 DML 이 끝나야 오프셋이 간다.
- `SHOW WAREHOUSES` 의 상태는 비동기라 `RESUMING`/`SUSPENDING` 중간값이 올 수 있어 테스트는 둘 다 허용했다.

## 오해 → 실제
- (계정으로 돌린 뒤 채운다.)

## 대응 테스트
- [tests/test_12_real_account.py](../tests/test_12_real_account.py) — `.env` 없으면 skip

## 참고
- 가상 웨어하우스: https://docs.snowflake.com/en/user-guide/warehouses-overview
- Time Travel (`AT`/`BEFORE`, `UNDROP`): https://docs.snowflake.com/en/user-guide/data-time-travel
- Zero-copy clone 과 스토리지: https://docs.snowflake.com/en/user-guide/object-clone
- Streams: https://docs.snowflake.com/en/user-guide/streams-intro , Tasks: https://docs.snowflake.com/en/user-guide/tasks-intro
- Dynamic tables: https://docs.snowflake.com/en/user-guide/dynamic-tables-about
- 접근 제어 (RBAC): https://docs.snowflake.com/en/user-guide/security-access-control-overview
- `QUERY_HISTORY`, `RESULT_SCAN`: https://docs.snowflake.com/en/sql-reference/functions/query_history , https://docs.snowflake.com/en/sql-reference/functions/result_scan
