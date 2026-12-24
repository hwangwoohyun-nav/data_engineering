# 08. DML 과 트랜잭션

**한 줄 요약**: DML 은 `INSERT`(OVERWRITE/SELECT), `UPDATE ... FROM`, `DELETE ... USING`, `MERGE`(matched/not matched/delete 3-way) 이고 결과로 영향 행 수를 돌려준다. 세션은 **autocommit** 이 기본이며 `BEGIN ... COMMIT/ROLLBACK` 또는 `conn.autocommit(False)` 로 묶는다. 커밋 전 변경은 다른 세션에 안 보이고 (READ COMMITTED), **트랜잭션 안의 DDL 은 그 자리에서 커밋** 된다.

## 핵심 개념
- **결과 행 = 영향 행 수**: `INSERT` → `(n,)`, `UPDATE` → `(rows updated, multi-joined rows updated)`, `DELETE` → `(n,)`, `MERGE` → `(inserted, updated, deleted)`. `cursor.rowcount` 도 같은 값. 조건에 안 맞으면 0, 에러 아님.
- **MERGE**: `MERGE INTO t USING src ON cond WHEN MATCHED AND c THEN DELETE WHEN MATCHED THEN UPDATE SET ... WHEN NOT MATCHED THEN INSERT ...`. 절은 위에서부터 평가된다 (DELETE 조건을 먼저). upsert 와 CDC 반영의 기본 도구이고 dbt incremental `merge` 전략이 이걸 만든다 (11장).
- **INSERT 변형**: 열 목록을 주면 빠진 열은 NULL/DEFAULT. `INSERT ... SELECT`. `INSERT OVERWRITE INTO t ...` 는 TRUNCATE + INSERT 를 한 문장(원자적)으로. 다중 행 `VALUES` 에 깨진 행이 하나라도 있으면 **전부** 안 들어간다.
- **UPDATE ... FROM / DELETE ... USING**: 다른 테이블/서브쿼리와 조인해서 변경.
- **autocommit**: 기본 ON. 각 문장이 끝나면 커밋되어 다른 세션에 바로 보인다. `BEGIN [TRANSACTION]` 으로 열면 `COMMIT`/`ROLLBACK` 까지 자기 세션만 본다. 커넥터 `conn.autocommit(False)` 는 세션 파라미터 `AUTOCOMMIT=FALSE` 를 보내 모든 문장을 암묵 트랜잭션에 넣고 `conn.commit()`/`conn.rollback()` 으로 끝낸다.
- **DDL 은 트랜잭션을 끝낸다**: `BEGIN` 안에서 `CREATE TABLE` 을 치면 그 전의 INSERT 가 커밋되고, 뒤의 `ROLLBACK` 은 되돌릴 게 없다. 마이그레이션 스크립트에서 "DDL + DML 을 한 트랜잭션으로" 는 안 된다.
- `DELETE` 는 트랜잭션 안에서 롤백되지만 `TRUNCATE` 는 DDL 이다.
- 격리: 다른 세션이 쓰는 중이어도 읽기는 마지막 커밋 상태를 본다. 같은 행을 두 트랜잭션이 UPDATE 하면 뒤 쪽이 락을 기다린다(`LOCK_TIMEOUT`, fakesnow 미지원).

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_08_dml_transactions.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    a = snowflake.connector.connect(**kw, database='D', schema='S'); b = snowflake.connector.connect(**kw, database='D', schema='S')
    ca, cb = a.cursor(), b.cursor(); ca.execute('create table t (id int)')
    ca.execute('begin'); ca.execute('insert into t values (1)')
    print('b sees:', cb.execute('select count(*) from t').fetchone()); ca.execute('commit'); print('b sees:', cb.execute('select count(*) from t').fetchone())"
```

## 헷갈렸던 점 / 함정
- `conn.autocommit(False)` 를 켜 두고 실패한 문장이 있으면 그 트랜잭션은 깨진 상태다. 반드시 `rollback()` 하고 다음으로 간다. (fakesnow 서버는 이 상태에서 500 을 돌려준다.)
- `BEGIN` 을 두 번 치면 Snowflake 는 "이미 트랜잭션 안" 이라고 경고만 하고 중첩은 안 된다 (fakesnow 는 500).
- `INSERT OVERWRITE` 는 테이블의 모든 데이터를 바꾸므로 Time Travel 로만 되돌릴 수 있다. 조건부 교체는 `MERGE` 나 `DELETE + INSERT` 를 한 트랜잭션에.
- `UPDATE` 의 두 번째 숫자(multi-joined rows updated) 는 `FROM` 조인에서 한 행이 여러 소스 행과 맞을 때 센다. 0 이 아니면 조인 키를 의심한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `UPDATE` 결과는 `(n,)` 한 칸이다.
  **실제**: `(rows updated, multi-joined rows updated)` 두 칸. `DELETE` 는 한 칸. (`test_update_delete_report_counts`)
- 맞은 예측: autocommit 기본 ON, BEGIN 안의 변경은 커밋 전 다른 세션에 안 보임 + ROLLBACK 으로 사라짐, 트랜잭션 안 DDL 이 커밋, MERGE 는 (inserted, updated, deleted), `conn.autocommit(False)` 뒤엔 `commit()` 전까지 안 보임, 다중 행 INSERT 는 전부 아니면 전무.

## 스스로 답해볼 질문
1. 일 배치가 "어제 파티션 DELETE → INSERT" 를 autocommit 상태로 두 문장으로 돌린다. 중간에 죽으면? 어떻게 고치나?
2. CDC 로 받은 (op, id, payload) 행들을 한 번의 `MERGE` 로 반영하려면 ON/WHEN 절을 어떻게 쓰나? 같은 id 가 소스에 두 번 있으면?
3. 마이그레이션에서 `BEGIN; ALTER TABLE ...; UPDATE ...; COMMIT;` 을 짰다. UPDATE 가 실패하면 ALTER 는 되돌아가나?

## 대응 테스트
- [tests/test_08_dml_transactions.py](../tests/test_08_dml_transactions.py)

## 참고
- 트랜잭션 (autocommit, DDL 의 암묵 커밋, 격리 수준): https://docs.snowflake.com/en/sql-reference/transactions
- `MERGE`: https://docs.snowflake.com/en/sql-reference/sql/merge
- `INSERT` (OVERWRITE, 다중 행): https://docs.snowflake.com/en/sql-reference/sql/insert
- `UPDATE ... FROM`: https://docs.snowflake.com/en/sql-reference/sql/update , `DELETE ... USING`: https://docs.snowflake.com/en/sql-reference/sql/delete
- 커넥터 `autocommit()`/`commit()`/`rollback()`: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#object-connection
