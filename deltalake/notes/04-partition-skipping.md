# 04. 파티션과 data skipping

**한 줄 요약**: 읽기 성능의 핵심은 "parquet 을 몇 개 여나" 다. 파티션은 열 값을 디렉터리(`city=seoul/`)와 로그의 `partitionValues` 로 빼서 디렉터리 단위로 건너뛰게 하고, 파일 통계(`add.stats` 의 min/max/nullCount)는 파티션이 없어도 조건에 안 맞는 파일을 열지 않게 한다. 둘 다 **로그만 읽고** 결정한다.

## 핵심 개념
- **파티션**: `write_deltalake(partition_by=["city"])`. 파티션 열은 parquet 파일 **안에 없고** 경로와 로그 `add.partitionValues` 에만 있다. `metaData.partitionColumns` 에 선언되어 이후 append 는 자동으로 따른다 (다른 `partition_by` 를 주면 `DeltaError`).
- **파티션 값은 로그에 문자열**: `{"year": "2025"}`. 읽을 때는 스키마 타입(int64)으로 돌아온다.
- **파일 통계**: 파일마다 `numRecords`, `minValues`, `maxValues`, `nullCount` (파티션 열 제외). `get_add_actions(flatten=True)` 로 표로 본다 (`min.id`, `max.id`).
- **pruning**: `file_uris(partition_filters=[...])`, `file_uris(file_pruning_predicate="id >= 205")`, `to_pyarrow_table(filters=...)`, `to_pyarrow_dataset().get_fragments(filter=...)`. 조건 `id >= 205` 에 파일 3개 중 1개만 남는다 — 그 파일의 max 가 조건을 만족할 가능성이 있을 때만 연다.
- **파티션 선택 기준**: 자주 필터하는 **저카디널리티** 열 (날짜, 지역). 고카디널리티(유저 id) 로 나누면 파일 폭증 — 행 1,000개가 파일 1,000개, 로그 380KB.
- **통계의 한계**: min/max 는 파일 안에서 값이 **모여 있을 때** 효과적이다. 섞여 있으면 모든 파일의 범위가 겹쳐 하나도 못 건너뛴다. 그래서 09장 Z-order/정렬이 있다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_04_partition_skipping.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
for lo in (0,100,200): write_deltalake('/tmp/r', pa.table({'id': list(range(lo, lo+10))}), mode='append' if lo else 'error')
dt = DeltaTable('/tmp/r'); print(pa.table(dt.get_add_actions(flatten=True)).to_pandas()[['path','min.id','max.id']])
print(dt.file_uris(file_pruning_predicate='id >= 205'))"
```

## 헷갈렸던 점 / 함정
- `to_pyarrow_table(partitions=...)` 는 deprecated 이고 datafusion 엔진은 `ValueError` 로 거부한다. `filters=` 하나로 파티션 조건과 일반 조건을 다 쓴다 (리스트 튜플 또는 SQL 문자열).
- `get_add_actions()` 는 arro3 테이블을 돌려준다. `pa.table(...)` 로 감싸야 `to_pydict()` 가 된다.
- 파티션 열은 parquet 안에 없으므로 parquet 파일을 **직접** 읽는 도구(`pq.read_table`)는 그 열을 모른다. 디렉터리 이름에서 복원하는 건 Delta/Hive 리더의 일.
- 파티션 필터로 디렉터리를 걸러도 그 디렉터리 안에 작은 파일이 1,000개면 여전히 느리다. 파티션은 "어느 디렉터리" 까지만 줄인다.
- 통계는 **파일 단위** 다. 파일 안의 row group 단위 skipping 은 parquet 리더(pyarrow) 가 따로 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 파티션 열도 parquet 에 같이 저장된다.
  **실제**: parquet 열은 `["id", "day"]` 뿐. 값은 경로와 로그에만 있다. (`test_partition_column_becomes_a_directory_and_leaves_the_parquet`)
- **오해**: 파티션이 없으면 조건이 있어도 모든 파일을 연다.
  **실제**: 파일 통계로 `id >= 205` 에 3개 중 1개만, `id < 0` 에 0개를 연다. (`test_file_stats_let_the_reader_skip_whole_files_without_partitions`)
- **오해**: 파티션 열의 타입은 로그에 그대로 보존된다.
  **실제**: 로그에는 항상 문자열이고 스키마로 다시 타입을 입힌다. (`test_partition_values_are_strings_in_the_log_but_typed_when_read`)
- **오해**: append 마다 `partition_by` 를 줘야 한다.
  **실제**: 테이블 메타데이터를 따른다. 다르게 주면 거부. (`test_append_follows_the_table_partitioning`)

## 스스로 답해볼 질문
1. 날짜 파티션 + 날짜 조건은 빠르다. 그런데 `where user_id = 42` 는 어떻게 빠르게 하나? (Z-order, bloom filter)
2. `nullCount` 통계는 어떤 쿼리를 건너뛰게 해 주나? (`where x is not null`)
3. 파티션 열을 나중에 바꾸고 싶으면? (overwrite 로 재작성, 또는 새 테이블)

## 대응 테스트
- [tests/test_04_partition_skipping.py](../tests/test_04_partition_skipping.py)

## 참고
- delta-rs: 파티션 쓰기/읽기 — https://delta-io.github.io/delta-rs/usage/writing/ , https://delta-io.github.io/delta-rs/usage/querying-delta-tables/
- DeltaTable.file_uris / get_add_actions API: https://delta-io.github.io/delta-rs/api/delta_table/
- Delta 프로토콜: Per-file Statistics — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics
- Delta Lake 파티셔닝 가이드: https://delta.io/blog/delta-lake-partitioning/
