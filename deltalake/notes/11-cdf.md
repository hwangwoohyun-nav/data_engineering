# 11. Change Data Feed

**한 줄 요약**: `delta.enableChangeDataFeed=true` 면 UPDATE/DELETE/MERGE 커밋마다 바뀐 행의 전/후 이미지가 `_change_data/` 에 parquet 으로 남고(`cdc` 액션), `load_cdf(starting_version, ending_version)` 로 "버전 N 이후 바뀐 행만" 읽는다. 전체 테이블을 다시 읽지 않고 하류를 증분 갱신하는 기반이다.

## 핵심 개념
- **열**: 원래 열 + `_change_type`(insert / delete / update_preimage / update_postimage) + `_commit_version` + `_commit_timestamp`.
- **저장**: DML 커밋은 `add`, `remove`, **`cdc`**(경로 `_change_data/...`) 액션을 가진다. append 의 insert 는 add 파일 자체가 변경분이라 cdc 파일이 없다(0 비용). OPTIMIZE(`dataChange=false`)는 CDF 에 안 나온다.
- **읽기**: `load_cdf(starting_version=2, ending_version=3, predicate="id = 1", columns=[...])` → `RecordBatchReader`. `starting_timestamp`/`ending_timestamp` 도 된다.
- **켜기**: 생성 시 `configuration` 또는 `alter.set_table_properties`. `minWriterVersion 4`. **켜기 전 버전은 재구성하지 않는다** — `starting_version` 이 그 전이면 "does not have change data enabled" 에러.
- **소비자 패턴**: "마지막으로 본 버전" 만 저장 → `load_cdf(starting_version=seen+1)` → 같은 키는 마지막 변경이 이김(delete 는 None) → `seen = dt.version()`. 스트리밍 없이도 증분 처리가 된다.
- **Airflow 와 결합(14장 예정)**: 생산 DAG 가 Delta 에 쓰고 Asset 이벤트(airflow 05장)에 버전을 실어 보내면 소비 DAG 가 그 버전부터 CDF 를 읽는다.
- **비용**: DML 마다 변경 행을 한 번 더 쓴다(update 는 pre+post 2배). vacuum(10장)이 retention 지난 `_change_data` 도 지우므로 소비자는 그 안에 따라와야 한다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_11_cdf.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
write_deltalake('/tmp/c', pa.table({'id':[1,2],'v':['a','b']}), configuration={'delta.enableChangeDataFeed':'true'})
DeltaTable('/tmp/c').update(new_values={'v':'B'}, predicate='id = 2'); DeltaTable('/tmp/c').delete('id = 1')
print(pa.table(DeltaTable('/tmp/c').load_cdf(starting_version=1).read_all()).to_pylist())"
ls /tmp/c/_change_data
```

## 헷갈렸던 점 / 함정
- `load_cdf` 는 **RecordBatchReader** 를 돌려준다. `pa.table(reader.read_all())` 로 받고, 문자열은 string_view(01장 함정)라 `plain_strings` 로 캐스팅.
- 켜기 전 버전부터 읽으려 하면 에러다. "과거까지 소급해서 CDF 를 만들어 줄 것" 이라는 기대는 버린다. 소비자는 켠 버전 이후부터 시작한다.
- update 는 행 하나에 **두 줄**(preimage, postimage) 이다. 건수 집계할 때 2배로 세지 않도록.
- `_commit_version` 이 같은 행 안에서는 순서가 정의되지 않는다. 같은 커밋에서 insert 뒤 delete 같은 조합은 MERGE 의미론상 안 나오지만, 정렬에 기대지 말고 `_change_type` 로 판단한다.
- OPTIMIZE/vacuum/restore 는 CDF 에 안 나온다. restore 는 데이터가 바뀌는데도 CDF 가 없으므로 소비자는 restore 를 별도로 알아야 한다(history 의 RESTORE).

## 오해 → 실제 (테스트로 확인)
- **오해**: CDF 를 켜면 append 도 `_change_data` 파일을 만든다.
  **실제**: append 는 cdc 액션이 없다. update/delete/merge 만. (`test_dml_commits_write_a_cdc_file_but_appends_do_not`)
- **오해**: 켜면 과거 버전의 변경도 로그에서 재구성해 준다.
  **실제**: 켜기 전 버전은 에러. (`test_cdf_needs_the_property_from_the_version_you_start_at`)
- **오해**: OPTIMIZE 도 파일이 바뀌니 CDF 에 나온다.
  **실제**: `dataChange=false` 라 안 나온다. (`test_cdf_lists_every_row_change_with_pre_and_post_images`)

## 스스로 답해볼 질문
1. 하류 테이블이 "현재 상태" 가 아니라 "이력(SCD2)" 이면 CDF 의 preimage/postimage 를 어떻게 쓰나?
2. 소비자가 7일 동안 멈췄다 돌아왔는데 vacuum 이 `_change_data` 를 지웠다. 어떻게 복구하나?
3. CDF 없이 "버전 N 이후 추가된 행" 만 읽는 방법이 있나? (append 전용 테이블이면 add 파일만 읽기 — load_cdf 가 그렇게 한다)

## 대응 테스트
- [tests/test_11_cdf.py](../tests/test_11_cdf.py)

## 참고
- delta-rs CDF: https://delta-io.github.io/delta-rs/usage/read-cdf/
- DeltaTable.load_cdf API: https://delta-io.github.io/delta-rs/api/delta_table/
- Delta 프로토콜: Change Data Files (cdc 액션) — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-cdc-file
- Delta 문서: Change data feed — https://docs.delta.io/latest/delta-change-data-feed.html
