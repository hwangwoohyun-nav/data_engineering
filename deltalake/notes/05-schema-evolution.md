# 05. 스키마 진화와 제약

**한 줄 요약**: 스키마는 로그의 `metaData.schemaString` 이 정한다. 열을 추가하면 새 `metaData` 액션이 커밋될 뿐 옛 parquet 은 그대로이고, 리더가 없는 열을 null 로 채운다. 제약(NOT NULL, CHECK)은 테이블 속성/스키마에 저장되어 **커밋 전에** 행을 검사한다.

## 핵심 개념
- **기본은 강제**: 열이 많거나 적으면 `SchemaMismatchError`. 타입이 넓어지는 방향(int32 → long)은 캐스트해 받아 준다. string → long 은 거부.
- **`schema_mode="merge"`**: 새 열을 추가하며 쓴다. 옛 행은 그 열이 null. 기존 열의 **타입은 못 바꾼다**.
- **`schema_mode="overwrite"`**: 스키마를 통째로 바꾼다. `mode="overwrite"` 와만 조합된다 (append 와는 "Schema overwrite not supported for Append"). 옛 버전은 옛 스키마로 읽힌다 (타임 트래블은 스키마도 함께 되돌린다).
- **`alter.add_columns([Field(...)])`**: 데이터 없이 열만 추가하는 메타데이터 커밋 (`ADD COLUMN`). parquet 은 하나도 다시 쓰지 않는다.
- **CHECK 제약**: `alter.add_constraint({"name": "id > 0"})` → `delta.constraints.name` 속성 + `minWriterVersion 3`. 어기는 쓰기는 "rows failed validation check" 로 커밋 전에 실패. 기존 행이 어기면 제약 추가 자체가 거부. `drop_constraint(name)`.
- **NOT NULL**: arrow 스키마의 `nullable=False` 가 로그의 `"nullable": false` 가 된다. 실제 null 이 들어오면 거부, 타입이 nullable 이어도 값에 null 이 없으면 통과.
- **옛 파일과 새 스키마**: 열 추가 뒤에도 옛 parquet 은 `["id","name"]` 그대로. "스키마 진화 = 파일 재작성" 이 아니다. 열 **삭제/이름 변경** 은 column mapping(별도 protocol feature)이 필요하고 delta-rs 1.7 의 `alter` 에는 없다 (overwrite 로 재작성).

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_05_schema_evolution.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
write_deltalake('/tmp/s', pa.table({'id':[1]})); write_deltalake('/tmp/s', pa.table({'id':[2],'age':[3]}), mode='append', schema_mode='merge')
print(DeltaTable('/tmp/s').to_pyarrow_table(engine='datafusion').to_pydict()); print([f.name for f in DeltaTable('/tmp/s').schema().fields])"
```

## 헷갈렸던 점 / 함정
- `DeltaTable.history()` 는 1.7 에서 **generator** 다. `history()[0]` 은 `TypeError`. `next(iter(dt.history()))` 또는 `list(...)`.
- `schema_mode="merge"` 가 타입 불일치까지 해결해 줄 것 같지만 아니다. "Cannot cast string 'x' to value of Int64" 로 실패한다. 타입을 바꾸려면 overwrite 로 재작성.
- 함수가 들어간 CHECK 식(`length(name) < 2`)은 delta-rs 1.7 에서 "Unable to convert expression to string" 으로 추가가 안 됐다. 단순 비교식만 믿을 것.
- NOT NULL 은 `write_deltalake` 에 넘기는 **arrow 스키마** 에서 온다. pandas 로 만들면 모두 nullable 이라 제약이 안 생긴다. `pa.schema([pa.field(..., nullable=False)])` 로 명시.
- 제약 추가는 `minWriterVersion` 을 3 으로 올린다. 옛 클라이언트(writer v2) 는 이 테이블에 더 이상 못 쓴다. 제약은 "읽는 쪽" 이 아니라 "쓰는 쪽" 의 요구 사항이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 열을 추가하면 모든 parquet 이 새 스키마로 다시 써진다.
  **실제**: 옛 parquet 은 그대로(열 2개). 리더가 null 을 채운다. (`test_new_column_needs_schema_mode_merge_and_old_files_are_not_rewritten`, `test_alter_add_columns_is_a_metadata_only_commit`)
- **오해**: `schema_mode="overwrite"` 는 append 에도 쓸 수 있다.
  **실제**: `mode="overwrite"` 와만 된다. (`test_schema_overwrite_replaces_the_schema_only_with_mode_overwrite`)
- **오해**: 제약을 어기는 행은 들어간 뒤 읽을 때 걸러진다.
  **실제**: 커밋 전에 거부되고 버전은 그대로. 기존 행이 어기면 제약 추가도 거부. (`test_check_constraint_rejects_bad_rows_before_commit`)
- **오해**: 타입이 nullable 이면 NOT NULL 열에 못 쓴다.
  **실제**: 값에 null 이 없으면 통과. 검사는 타입이 아니라 값. (`test_not_null_comes_from_the_arrow_schema`)

## 스스로 답해볼 질문
1. 열 이름을 바꾸고 싶다. column mapping 이 없는 delta-rs 에서 가장 싼 방법은? 옛 버전 타임 트래블은 어떻게 되나?
2. `schema_mode="merge"` 로 실수로 오타 열(`nmae`)이 들어갔다. 되돌리는 방법은? (restore, 10장)
3. 제약 검사는 어디서 실행되나(writer 프로세스)? 리더가 제약을 어기는 옛 데이터를 만날 수 있나?

## 대응 테스트
- [tests/test_05_schema_evolution.py](../tests/test_05_schema_evolution.py)

## 참고
- delta-rs 쓰기 옵션 (schema_mode): https://delta-io.github.io/delta-rs/usage/writing/
- TableAlterer (add_columns, add_constraint, drop_constraint): https://delta-io.github.io/delta-rs/api/delta_table/delta_table_alterer/
- Delta 제약 (CHECK, NOT NULL): https://docs.delta.io/latest/delta-constraints.html
- 프로토콜: Column Mapping / Schema Serialization — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format
