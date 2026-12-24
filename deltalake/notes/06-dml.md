# 06. UPDATE / DELETE / MERGE

**한 줄 요약**: Delta 의 행 단위 변경은 전부 **copy-on-write** 다. 조건에 걸린 파일을 찾아(통계로 건너뛰고) 그 파일을 통째로 다시 쓴 뒤 `add` + `remove` 로 커밋한다. 한 행을 지워도 그 행이 든 파일 전체를 다시 쓴다. 이 비용을 줄이는 것이 07장 Deletion Vector 다.

## 핵심 개념
- **`dt.delete(predicate)`**: 메트릭 `num_removed_files / num_added_files / num_deleted_rows / num_copied_rows`. 1행 삭제에 `copied_rows 9` 가 핵심 숫자다.
- **`dt.update(updates={"v": "'y'"}, predicate=...)`**: SQL 식. 문자열 리터럴은 따옴표 안에. `new_values={"v": "z"}` 는 Python 값. 역시 파일 재작성.
- **`dt.merge(source, predicate, source_alias, target_alias)`** 빌더: `when_matched_update(updates)`, `when_matched_update_all()`, `when_matched_delete()`, `when_not_matched_insert(updates)`, `when_not_matched_insert_all()`, `when_not_matched_by_source_update()`, `when_not_matched_by_source_delete()`, 마지막에 `execute()`. 각 절에 `predicate=` 를 더 줄 수 있다.
- **MERGE 메트릭**: `num_target_files_scanned` 와 `num_target_files_skipped_during_scan` 이 "통계로 얼마나 건너뛰었나" 를, `num_target_rows_copied` 가 "변경 안 됐는데 다시 쓴 행" 을 보여 준다.
- **파일 격리**: 조건에 안 걸린 파일은 건드리지 않는다. `id = 5` 삭제는 0..9 파일만 재작성, 100..109 파일은 그대로. 파일을 작게·정렬해 두면 재작성 비용이 준다 (04장 skipping 과 같은 원리).
- **옛 버전 보존**: 지운/바꾼 행은 옛 parquet 에 그대로 있고 타임 트래블로 읽힌다. "삭제 = 데이터가 사라짐" 이 아니다 (GDPR 등은 vacuum 까지 해야 끝난다, 10장).
- **동기화 패턴**: 소스를 "현재 정답" 으로 두고 `when_matched_update_all + when_not_matched_insert_all + when_not_matched_by_source_delete` 를 묶으면 테이블 = 소스 가 된다. `by_source_delete` 에 `predicate` 로 범위(파티션)를 제한하지 않으면 소스 밖 전체가 지워진다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_06_dml.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
write_deltalake('/tmp/m', pa.table({'id':[1,2,3],'v':['a','b','c']}))
m = DeltaTable('/tmp/m').merge(pa.table({'id':[3,4],'v':['C','d']}), 't.id = s.id', source_alias='s', target_alias='t').when_matched_update_all().when_not_matched_insert_all().execute()
print({k: v for k, v in m.items() if k.startswith('num_')}); print(DeltaTable('/tmp/m').to_pyarrow_table(engine='datafusion').to_pydict())"
```

## 헷갈렸던 점 / 함정
- `update(updates=...)` 의 값은 **SQL 식** 이다. `{"v": "y"}` 라고 쓰면 열 `y` 를 참조하려다 실패한다. `"'y'"` 로 쓰거나 `new_values=` 를 쓴다.
- MERGE 의 `predicate` 에서 alias 를 쓰려면 `source_alias`/`target_alias` 를 **둘 다** 줘야 한다. 안 주면 `t.id` 를 못 푼다.
- `when_not_matched_by_source_delete()` 는 조건을 안 주면 소스에 없는 **모든** target 행을 지운다. 증분 소스(오늘 변경분)에 이걸 붙이면 어제 데이터가 다 사라진다. 반드시 `predicate="t.day = '...'"` 같은 범위를.
- 메트릭 dict 는 연산마다 키가 다르다 (`delete` 는 `num_deleted_rows`, `merge` 는 `num_target_rows_deleted`).
- 100,000 행 파일에서 1행 삭제: 새 파일 크기 ≈ 옛 파일 크기(600KB), 옛 파일도 디스크에 남는다. 디스크가 두 배가 되는 걸 보고 놀라지 말 것.

## 오해 → 실제 (테스트로 확인)
- **오해**: 한 행을 지우면 그 행 크기만큼만 쓴다.
  **실제**: 그 행이 든 파일 전체를 다시 쓴다 (600KB → 600KB). 옛 파일은 그대로. (`test_one_row_delete_rewrites_the_whole_file`)
- **오해**: delete 는 모든 파일을 스캔·재작성한다.
  **실제**: 통계로 걸러 1개 파일만 재작성, 나머지 파일은 로그에 그대로. (`test_delete_rewrites_only_the_file_that_holds_the_row`, `test_merge_upsert_inserts_new_and_updates_matched`)
- **오해**: 지운 행은 사라진다.
  **실제**: 버전 1 로 읽으면 20행 그대로. (`test_delete_rewrites_only_the_file_that_holds_the_row`)
- **오해**: `when_not_matched_by_source_delete` 는 소스와 겹치는 범위만 본다.
  **실제**: predicate 가 없으면 테이블 전체가 대상. 테스트는 `t.id < 100` 으로 제한해 7행만 지웠다. (`test_merge_can_delete_matched_and_not_matched_by_source`)

## 스스로 답해볼 질문
1. 매일 1억 행 테이블에서 1만 행을 UPDATE 한다. 파일 크기를 128MB 로 두는 것과 16MB 로 두는 것 중 어느 쪽이 싸고, 읽기에는 어느 쪽이 좋은가?
2. SCD Type 2 (이력 보존) 를 MERGE 로 구현하려면 어떤 절 조합이 필요한가? 한 번의 MERGE 로 되나?
3. MERGE 중에 다른 writer 가 같은 파일을 UPDATE 하면? (03장 규칙으로 답하기)

## 대응 테스트
- [tests/test_06_dml.py](../tests/test_06_dml.py)

## 참고
- delta-rs DML (delete/update/merge): https://delta-io.github.io/delta-rs/usage/deleting-rows-from-delta-lake-table/ , https://delta-io.github.io/delta-rs/usage/merging-tables/
- TableMerger API: https://delta-io.github.io/delta-rs/api/delta_table/delta_table_merger/
- Delta MERGE 의미론 (Spark 문서, 절 순서/조건): https://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge
