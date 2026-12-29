# 11. 중첩 타입과 레벨

**한 줄 요약**: Parquet 은 중첩 타입을 **leaf 열들로 평탄화**하고, 각 leaf 값마다 definition level(어느 깊이까지 "존재" 하는가) 과 repetition level(어느 깊이의 반복이 새로 시작되는가) 을 함께 저장한다 (Dremel). 빈 리스트와 null 리스트는 값이 아니라 **레벨로만** 구별되고, required 로 선언하면 레벨이 줄어든다.

## 핵심 개념
- **스키마**: list → `optional group l (List) { repeated group list { optional int64 element } }` 3 단계. map → `optional group m (Map) { repeated group key_value { required binary key; optional int64 value } }`. struct → 이름 그대로 group 이고 필드마다 leaf. leaf 경로는 `l.list.element`, `m.key_value.key`, `s.a` 처럼 점으로 잇는다 (`ParquetSchema.column(i).path`).
- **max definition level** = 경로상 optional/repeated 노드 수. `l.list.element` = 3 (optional l, repeated list, optional element), struct 필드 `s.a` = 2, map key = 2(key 는 required), value = 3, list<list<int>> 의 leaf = 5, list<struct<a>> 의 `a` = 4. **max repetition level** = 경로상 repeated 수 (list 1, list<list> 2).
- **레벨 읽기** (`[[1,2], [], None, [3], [None]]`):
  | 값 자리 | rep | def | 뜻 |
  |---|---|---|---|
  | 1 | 0 | 3 | 새 행, 값 |
  | 2 | 1 | 3 | 같은 리스트의 다음 원소 |
  | – | 0 | 1 | 새 행, 리스트는 있지만 비어 있음 |
  | – | 0 | 0 | 새 행, 리스트가 null |
  | 3 | 0 | 3 | |
  | – | 0 | 2 | 새 행, 리스트는 있고 원소가 null |
  페이지 `num_values` 는 자리 수 6, `num_rows` 는 5, `num_nulls` 는 "값이 없는 자리" 3. 실제 값 바이트는 1,2,3 세 개뿐이다.
- **통계 `null_count`** 도 leaf 기준 "값 없는 자리" 라서 null 원소뿐 아니라 빈 리스트·null 리스트도 센다 (3).
- **required 의 효과**: `pa.field(nullable=False)` 로 쓰면 그 단계가 사라진다. required list + required element 는 maxdef 1 (0 = 빈 리스트). 전부 required 인 struct 필드는 maxdef 0 이고 **레벨 바이트 자체가 없다** (`definition_levels_byte_length == 0`).
- **레벨 바이트**: data page v2 본문 앞에 `[rep levels][def levels]` 가 RLE/bit-packed 하이브리드(비트 폭 = ceil(log2(max+1))) 로, 길이는 헤더의 `repetition_levels_byte_length`/`definition_levels_byte_length`. 예: rep `03 02`(bit-packed 1 그룹, 1 비트: 0,1,0,0,0,0), def `03 1f 0b`(2 비트: 3,3,1,0 → 0x1f, 3,2,0,0 → 0x0b). `parquet_bytes.rle_hybrid()` 로 푼다.
- **중첩 필드 필터**: `pq.read_table(filters=[("s.a", ">", 7)])` 는 `s.a` 를 열 이름으로 찾아 실패하고, `pc.field("s", "a") > 7`(FieldRef 튜플) 을 `filters=`/`dataset.to_table(filter=)` 에 줘야 한다. Dataset fragment 의 `row_groups[i].statistics` 는 **중첩 leaf 를 노출하지 않지만**, 스캐너는 footer 의 leaf 통계로 row group 을 평탄 열과 똑같이 건너뛴다 (읽은 바이트 동일).
- 이름: 기본 `element`(규격), `use_compliant_nested_type=False` 면 `item` (02장).

## 헷갈렸던 점 / 함정
- "null_count = null 원소 수" 가 아니다. 리스트 열의 null_count 를 보고 원소 null 수를 추정하면 틀린다.
- `num_values`(자리 수) 와 행 수가 다르므로, 리스트 열의 chunk `num_values` 로 행 수를 셀 수 없다. 행 수는 `RowGroup.num_rows`.

## 오해 → 실제
- **오해**: leaf 통계의 `null_count` 는 null 인 원소만 셀 것이다.
  **실제**: definition level 이 최대가 아닌 자리를 전부 센다 — `[[1,2], [], None, [3], [None]]` 에서 3. `test_list_is_three_levels_with_definition_and_repetition`.
- **오해**: fragment 통계에 중첩 leaf 가 없으니 중첩 필드 필터는 row group 을 못 건너뛸 것이다.
  **실제**: 평탄 열 필터와 읽은 바이트가 같다. 노출만 안 할 뿐 프루닝은 된다. `test_filtering_nested_fields`.

## 대응 테스트
- [tests/test_11_nested_levels.py](../tests/test_11_nested_levels.py)

## 참고
- 중첩 인코딩(Dremel 레벨): https://parquet.apache.org/docs/file-format/nested-encoding/
- LIST/MAP 논리 타입 규칙: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#nested-types
- Dremel 논문: https://research.google/pubs/dremel-interactive-analysis-of-web-scale-datasets-2/
