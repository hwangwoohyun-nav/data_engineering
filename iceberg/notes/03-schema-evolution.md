# 03. 스키마 진화와 열 ID

한 줄 요약: Iceberg 는 열을 **이름이 아니라 ID** 로 추적한다. 그래서 rename/add/drop/승격은 metadata.json 의 `schemas` 목록에 새 스키마를 하나 추가할 뿐 parquet 은 한 바이트도 다시 쓰지 않고, 옛 파일은 읽을 때 ID 로 맞춰 본다.

## 핵심 개념

- `table.update_schema()` 컨텍스트: `add_column, delete_column, rename_column, update_column(type/required/doc), move_first/move_before/move_after, make_column_optional, union_by_name(arrow 스키마), set_identifier_fields`. 블록을 나가면 한 번에 커밋된다. **스냅샷은 생기지 않는다** (데이터가 안 바뀌니까). metadata.json 만 새로 쓰고 `current-schema-id` 가 바뀐다.
- parquet 파일의 각 열에는 `PARQUET:field_id` 메타데이터로 Iceberg 열 ID 가 박혀 있다. 읽을 때 현재 스키마의 ID ↔ 파일의 field_id 로 매칭하므로 parquet 안 열 이름이 옛 이름이어도 된다.
- **rename**: parquet 그대로, 스캔 결과만 새 이름. ID 는 유지.
- **add_column**: 새 ID(`last-column-id`+1). 옛 파일에는 그 ID 가 없으니 null 로 읽힌다. required 열 추가는 `ValueError: Incompatible change: cannot add required column` — `update_schema(allow_incompatible_changes=True)` 로만 가능.
- **delete_column** 뒤 같은 이름으로 **다시 add** 하면 새 ID 를 받는다. 옛 ID 의 데이터는 parquet 에 남아 있어도 되살아나지 않는다 (null).
- **타입 승격**: `int → long`, `float → double` (그리고 decimal precision 확대) 만 허용. 역방향·`int → string` 은 `ValidationError`. 옛 int32 parquet 은 long 으로 읽힌다.
- **nullability**: `required → optional` 은 `make_column_optional`. `optional → required` 는 `ValueError: Cannot change column nullability`.
- **append 시 호환성**: arrow 테이블에 테이블에 없는 열이 있으면 `PyArrow table contains more columns: ... (hint, use union_by_name)`. optional 열이 빠진 건 허용(null). 타입은 정확히 맞아야 한다 (int 열에 int64 arrow 를 주면 `optional int ≠ optional long` 거부).

## 실습 순서

1. rename 뒤 parquet 파일 목록·parquet 스키마·스캔 결과·`schemas()` 를 비교한다.
2. `pq.read_schema` 로 `PARQUET:field_id` 를 확인한다.
3. add → 옛 행 null, required add 거부, drop 후 re-add 로 새 ID.
4. 승격 규칙을 성공/실패로 확인하고 `move_first`, `union_by_name` 을 써 본다.

## 헷갈렸던 점 / 함정

- arrow 의 기본 정수는 int64 라 Iceberg `IntegerType` 열에 그냥 `pa.array([30])` 을 넣으면 거부된다. `pa.array([30], pa.int32())` 로 타입을 맞춘다. (반대로 Iceberg 쪽을 long 으로 승격하면 그 뒤로는 int64 를 받는다.)
- 승격 실패는 `ValidationError`, nullability 실패는 평범한 `ValueError`. 둘 다 `ValueError` 로 잡힌다(`ValidationError` 는 `ValueError` 의 자식).
- `update_schema()` 안에서 여러 변경을 하면 한 스키마 버전으로 묶인다. 변경마다 블록을 따로 열면 `schemas()` 가 그만큼 늘어난다.
- 스키마 변경은 스냅샷을 만들지 않으므로 "타임 트래블로 옛 스키마를 본다" 는 생각은 틀리다. 옛 스냅샷의 `schema_id` 로 그 시점 스키마를 찾을 수 있을 뿐이다.

## 오해 → 실제

- 오해: 빈 테이블에는 required 열을 추가할 수 있을 것이다. → 실제: 빈 테이블에도 거부된다. 데이터 유무를 보지 않고 규칙으로 막으며, `allow_incompatible_changes=True` 로만 허용된다.
- (맞은 예측) rename 은 parquet 을 다시 쓰지 않고 parquet 안의 열 이름은 옛 이름 그대로다. drop 후 re-add 는 새 ID. int→long/float→double 만 승격.

## 스스로 답해볼 질문

- 열 이름을 바꾸면 parquet 을 다시 쓰나? → 아니다. ID 매칭이라 metadata.json 만 바뀐다.
- 열을 지웠다가 같은 이름으로 다시 만들면 옛 값이 돌아오나? → 아니다. 새 ID 라 null.
- Delta Lake 와 뭐가 다른가? → Delta 는 기본이 이름 매칭이라 rename 에 column mapping 을 켜야 한다. Iceberg 는 처음부터 ID 다 (13장).

## 대응 테스트

- [tests/test_03_schema_evolution.py](../tests/test_03_schema_evolution.py)

## 참고

- 스펙 — Schema Evolution: https://iceberg.apache.org/spec/#schema-evolution
- 스펙 — Column Projection (field id 매칭): https://iceberg.apache.org/spec/#column-projection
- pyiceberg schema evolution: https://py.iceberg.apache.org/api/#schema-evolution
