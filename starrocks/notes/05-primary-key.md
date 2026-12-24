# 05. Primary Key 테이블 심화

**한 줄 요약**: Primary Key 테이블은 쓸 때 PK 인덱스로 옛 행의 위치를 찾아 **DelVector 에 삭제 표시** 하고 새 행을 덧붙인다(delete + insert). 그래서 `UPDATE`/`DELETE`/부분 갱신/조건부 갱신이 모두 "적재" 의 변형이고, 물리 파일은 compaction 전까지 줄지 않는다.

## 핵심 개념
- **열 일부만 보내면**: 기본(`partial_update` 없음)은 **행 전체 교체** 라 안 보낸 열이 NULL/기본값이 된다. `partial_update: true` 를 주면 보낸 열만 바뀌고 나머지는 유지된다. 없던 키는 나머지 열이 NULL 인 새 행으로 들어간다. `partial_update_mode: column`(열 모드) 은 "열 몇 개 × 행 많이" 배치 갱신에 빠르고 의미는 같다.
- **`__op` 열**: 적재 데이터에 `__op`(0=upsert, 1=delete) 열을 섞어 한 번의 적재로 upsert 와 delete 를 같이 한다. 삭제만이면 `columns: id, __op = 'delete'` 처럼 키만 보낸다. CDC(Flink CDC, Routine Load) 가 쓰는 방식.
- **`merge_condition`**: 지정한 열(`version`) 값이 **기존 이상(≥)** 일 때만 갱신을 적용한다. 낮은 값은 조용히 무시되며 적재 자체는 `Success`. 순서가 뒤섞여 도착하는 이벤트의 "늦게 온 옛 값" 방지. `INSERT INTO t PROPERTIES ('merge_condition' = 'version')` 으로 INSERT 에도 쓴다.
- **`UPDATE` 형태**: `WHERE` 없는 전체 갱신, 서브쿼리 `WHERE id IN (SELECT ...)`, 조인 갱신 `UPDATE t SET v = s.x FROM s WHERE t.id = s.id` 가 모두 된다. 키 열은 못 바꾼다 (삭제 + 삽입으로).
- **물리적으로는**: `information_schema.be_tablets` 의 `NUM_ROW/NUM_ROWSET` 으로 본다. 3행 INSERT → `NUM_ROW 3, NUM_ROWSET 1`. 1행 DELETE → 논리 `count(*)` 는 2 지만 `NUM_ROW 3`, `NUM_ROWSET 2`(삭제 표시 rowset 추가). compaction 이 나중에 합치며 치운다. `SHOW TABLETS` 의 `RowCount` 는 PK 테이블에서 갱신되지 않는다(0).
- **PK 인덱스**: `enable_persistent_index=true`(기본) 로 디스크에 둔다. 적재 때만 메모리에 일부 올린다.

## 헷갈렸던 점 / 함정
- `partial_update` 없이 `columns: id, v` 만 보내는 실수는 조용히 다른 열을 NULL 로 만든다. 응답은 `Success`.
- `merge_condition` 으로 거부된 행도 `NumberLoadedRows` 에 포함돼 성공으로 보인다. 적용 여부는 조회로만 안다.
- `UPDATE` 뒤의 `NUM_ROW` 는 상황에 따라 3 또는 4 로 보였다(옛 행 표시 + 새 행). "물리 행은 줄지 않는다" 만 믿고 정확한 수는 믿지 말 것. `NUM_VERSION` 도 한 문장에 1~2 씩 올라 예측이 어렵다.
- compaction 이 돌면(`update_compaction_check_interval_seconds` 10초, 버전 5개 이상 등) 물리 수치가 갑자기 준다. 긴 테스트에서 "삭제 전 15행" 같은 수치가 사라졌다.

## 오해 → 실제 (테스트로 확인)
- **오해**: DELETE 뒤 `be_tablets.NUM_ROW` 가 논리 행 수와 같아지거나, 길게 쓴 테이블에서는 물리 행이 계속 쌓인다.
  **실제**: 바로 뒤에는 물리 3 / 논리 2 로 벌어지고 rowset 이 하나 늘지만, 버전이 쌓이면 compaction 이 곧 치워 수치가 줄어든다. 결정적으로 보려면 새 테이블에서 몇 번만 쓴 직후를 본다. (`test_delete_is_a_delete_vector_not_a_rewrite`)
- **오해**: `NUM_VERSION` 은 DML 한 문장에 정확히 1 씩 는다.
  **실제**: UPDATE/DELETE 는 2 씩 늘기도 한다. 테스트에서 버전 수 단정은 뺐다. (같은 테스트)

## 대응 테스트
- [tests/test_05_primary_key.py](../tests/test_05_primary_key.py)

## 참고
- Primary Key 테이블(동작 원리, DelVector): https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
- 적재로 데이터 바꾸기(`__op`, partial update, 조건부 갱신): https://docs.starrocks.io/docs/loading/Load_to_Primary_Key_tables/
- UPDATE: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/UPDATE/
- information_schema.be_tablets: https://docs.starrocks.io/docs/sql-reference/information_schema/be_tablets/
