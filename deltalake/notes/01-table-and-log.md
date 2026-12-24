# 01. Delta 테이블 = Parquet + 트랜잭션 로그

**한 줄 요약**: Delta 테이블은 평범한 parquet 파일들과 `_delta_log/` 안의 JSON 로그다. "지금 테이블에 어떤 파일이 들어 있나" 는 로그가 정하고, 쓰기는 파일을 바꾸는 게 아니라 로그에 add/remove 를 **덧붙이는** 것이다. 그래서 버전이 생기고, 타임 트래블이 되고, 쓰다 실패해도 테이블이 깨지지 않는다.

## 핵심 개념
- **레이아웃**: `t/part-....snappy.parquet` (데이터) + `t/_delta_log/00000000000000000000.json`, `...001.json` (버전마다 한 파일, 20자리 0 채움). `DeltaTable.is_deltatable(path)` 는 `_delta_log` 유무로 판단한다.
- **액션**: 로그 파일은 JSON Lines 이고 각 줄이 액션 하나다.
  - `protocol` (minReaderVersion/minWriterVersion: 이 테이블을 읽고 쓰려면 클라이언트가 지원해야 하는 기능 수준)
  - `metaData` (id, schemaString, partitionColumns, configuration)
  - `add` (path, size, partitionValues, dataChange, **stats**: numRecords/minValues/maxValues/nullCount)
  - `remove` (더 이상 테이블에 속하지 않는 파일. 디스크에서 지우지는 않는다 → vacuum 의 몫)
  - `commitInfo` (operation, operationParameters.mode, operationMetrics, clientVersion)
- **스냅샷**: 버전 N 의 테이블 = 0..N 로그를 순서대로 재생해 남은 add 파일 집합. `DeltaTable(path)` 가 이 일을 하고 `file_uris()` 가 그 결과다.
- **쓰기 모드**: `write_deltalake(path, data, mode=...)` — `error`(기본, 있으면 실패), `append`(add 만), `overwrite`(기존 파일 전부 remove + add), `ignore`.
- **스키마 강제**: 열 개수/타입이 다르면 `SchemaMismatchError`. 실패한 쓰기는 로그에 아무것도 남기지 않는다 (원자성).
- **타임 트래블**: `DeltaTable(path, version=1)`, `dt.load_as_version(0)`, `dt.history()` (최신이 먼저).
- **stats 의 용도**: 쿼리 `where id > 100` 이면 `maxValues.id < 100` 인 파일은 열지도 않는다 (data skipping). 뒤 장(파티션/Z-order)에서 다룬다.

## 실습 순서
```bash
cd deltalake && uv sync
uv run pytest tests/test_01_table_and_log.py -v
# 로그를 눈으로 보기
uv run python -c "
import pyarrow as pa; from deltalake import write_deltalake
write_deltalake('/tmp/t', pa.table({'id':[1,2]})); write_deltalake('/tmp/t', pa.table({'id':[3]}), mode='append')"
cat /tmp/t/_delta_log/*.json | python3 -m json.tool --json-lines | head -60
```

## 헷갈렸던 점 / 함정
- **`to_pyarrow_table()` 의 기본 엔진(pyarrow)은 deprecated** 다. `engine="datafusion"` 을 명시해야 경고가 없다. 두 엔진은 타입 변환 edge case 가 다르다고 문서가 말한다.
- **(2026-12-24) datafusion 엔진은 문자열을 `string_view` 타입으로 돌려준다.** 로그의 스키마는 `string` 인데 읽은 결과는 `string_view` 라서 pyarrow 27 의 `sort_by()`/`take()` 가 `ArrowNotImplementedError: array_take ... (string_view, uint64)` 로 죽는다. 정렬/필터 전에 `tbl.cast(...)` 로 `string` 으로 바꾸거나 polars/pandas 로 넘긴다. 테스트의 `plain_strings()` 참고.
- `dt.schema()` 는 pyarrow 스키마가 아니라 **arro3** 스키마다 (`Schema.to_arrow()` 도 arro3). pyarrow 가 필요하면 `pa.schema(dt.schema().to_arrow())` 로 감싼다.
- 로그 파일의 액션 순서는 `commitInfo` 가 **먼저** 다 (스파크 구현과 같다). 액션을 dict 로 모을 때 순서에 기대지 말 것.
- `mode="overwrite"` 뒤에도 디스크 parquet 은 3개 그대로다. 용량이 안 줄어든다고 놀라지 말 것 — `remove` 는 논리 삭제이고 물리 삭제는 `vacuum`(뒤 장).
- `metadata().name` 은 `write_deltalake(name=...)` 을 주지 않으면 `None`. 테이블 이름은 경로가 아니다.
- delta-rs(`deltalake` 패키지)와 Spark 의 `delta-spark` 는 같은 포맷을 읽고 쓰지만 API 가 완전히 다르다. 이 주제는 delta-rs 기준이고, 포맷(로그/액션)은 공통이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: overwrite 는 기존 parquet 파일을 지우고 새로 쓴다.
  **실제**: 파일은 그대로 두고 로그에 `remove` 2개 + `add` 1개를 기록한다. 디스크에는 parquet 3개, 테이블이 보는 파일은 1개. (`test_append_adds_a_file_and_overwrite_removes_old_ones_logically`)
- **오해**: 버전 0 로그에는 데이터 파일 정보만 있다.
  **실제**: `protocol`, `metaData`(스키마 JSON), `add`(파일별 min/max/null 통계), `commitInfo` 네 가지가 들어간다. (`test_version_0_records_protocol_metadata_and_added_files`)
- **오해**: 스키마가 안 맞는 append 는 열을 null 로 채워 들어간다.
  **실제**: `SchemaMismatchError` 로 거부되고 버전은 그대로다. 자동 확장은 `schema_mode="merge"` 를 줘야 한다 (뒤 장). (`test_schema_is_enforced_on_write`)
- **오해**: 테이블 스키마가 `string` 이면 읽은 pyarrow 테이블도 `string` 이다.
  **실제**: datafusion 엔진은 `string_view` 로 돌려주고 pyarrow 의 `sort_by` 가 실패한다. (`test_datafusion_engine_returns_string_view_which_pyarrow_sort_cannot_take`)

## 스스로 답해볼 질문
1. 버전이 10,000 개가 되면 `DeltaTable(path)` 는 로그 파일 10,000 개를 읽나? 어떻게 줄이나? (checkpoint)
2. 두 프로세스가 동시에 version 3 을 쓰려 하면 무슨 일이 생기나? (낙관적 동시성, 로그 파일 이름 충돌)
3. `remove` 된 파일을 바로 지워도 되나? 타임 트래블과 지금 읽고 있는 쿼리는?

## 대응 테스트
- [tests/test_01_table_and_log.py](../tests/test_01_table_and_log.py)

## 참고
- delta-rs Python 문서 (Usage): https://delta-io.github.io/delta-rs/usage/
- write_deltalake API: https://delta-io.github.io/delta-rs/api/delta_writer/
- DeltaTable API: https://delta-io.github.io/delta-rs/api/delta_table/
- Querying / engine 선택: https://delta-io.github.io/delta-rs/usage/querying-delta-tables/
- Delta 트랜잭션 로그 프로토콜 (액션 정의): https://github.com/delta-io/delta/blob/master/PROTOCOL.md
- Delta Lake 공식 "Understanding the transaction log": https://delta.io/blog/2023-02-01-delta-lake-transaction-log/
