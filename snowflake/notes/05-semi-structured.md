# 05. 반정형 데이터

**한 줄 요약**: `VARIANT` 열에는 JSON 객체/배열/스칼라가 모두 들어가고, `v:a.b[0]` 경로로 꺼낸 값은 **캐스트(`::type`) 하기 전까지 VARIANT** 다 (문자열이면 따옴표째 `"a"`). JSON `null` 은 SQL NULL 과 다른 값이며, `LATERAL FLATTEN` 이 배열/객체를 행으로 펼친다.

## 핵심 개념
- **세 타입**: `VARIANT`(무엇이든), `ARRAY`(= 배열인 VARIANT), `OBJECT`(= 객체인 VARIANT). `PARSE_JSON(text)` 로 만들고, 커넥터는 결과를 **JSON 문자열(str)** 로 준다 (`description` 의 `type_code` 는 `VARIANT`). `TO_JSON(v)`/`v::string` 은 직렬화.
- **경로 표기** (모두 같은 뜻): `v:obj.x.y`, `v:obj:x:y`, `v['obj']['x']`, `v:"obj"."x"`, `GET_PATH(v, 'obj.x.y')`, 배열은 `v:arr[0]`, `v:arr[2].k`. 키는 **대소문자를 구분** 한다 (`v:Name` → NULL). 없는 키/인덱스는 SQL NULL.
- **경로 결과는 VARIANT**: `v:name` → `"a"`(따옴표 포함), `v:name::string` → `a`. 비교·산술·조인 키로 쓰려면 캐스트한다: `v:n::int = 1`, `v:n::int + 1`, `v:f::number(10,2)` → `Decimal('1.50')`, `v:f::int` → 2(반올림), `v:n::boolean`. 캐스트 없이 `INSERT ... SELECT v:name` 하면 문자열 열에 따옴표째 `"a"` 가 들어간다 (테스트 `typed.name`).
- **JSON null ≠ SQL NULL**: `v:nul IS NULL` 은 FALSE, `IS_NULL_VALUE(v:nul)` 이 TRUE, `COUNT(v:nul)` 은 센다. **캐스트하면 SQL NULL** 이 된다 (`v:nul::string IS NULL`). 없는 키는 SQL NULL 이라 `IS_NULL_VALUE` 도 NULL.
- **FLATTEN**: `FROM t, LATERAL FLATTEN(input => v:arr) f` 또는 `TABLE(FLATTEN(...))`. 출력 열 `SEQ, KEY, PATH, INDEX, VALUE, THIS`. 배열이면 `index`/`path='[0]'` 가 채워지고 `key` 는 NULL, 객체면 `key` 가 채워진다. `value` 역시 VARIANT (캐스트 필요). 기본은 inner 라서 input 이 NULL/없는 행은 사라진다 (`OUTER => TRUE` 로 유지, fakesnow 미구현).
- **만들기/모으기**: `OBJECT_CONSTRUCT('a', 1, 'b', NULL)` → `{"a":1}` (NULL 값은 **버림**), `OBJECT_CONSTRUCT_KEEP_NULL` 은 유지. `ARRAY_CONSTRUCT(1,'a',NULL)` → `[1,"a",null]`. `ARRAY_AGG(x) WITHIN GROUP (ORDER BY ...)`, `OBJECT_AGG(key, value)`, `ARRAY_SIZE`(배열 아니면 NULL), `TO_VARIANT`, `TRY_PARSE_JSON`(깨진 JSON 은 NULL, `PARSE_JSON` 은 에러).

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_05_semi_structured.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    cur = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    cur.execute('create table j (v variant)'); cur.execute('insert into j select parse_json(\'{\"name\":\"a\",\"nul\":null,\"arr\":[1,2]}\')')
    print(cur.execute('select v:name, v:name::string, v:nul is null, is_null_value(v:nul), v:nul::string is null from j').fetchone())
    print(cur.execute('select f.index, f.value::int from j, lateral flatten(input => v:arr) f').fetchall())"
```

## 헷갈렸던 점 / 함정
- `WHERE v:name = 'a'` 는 Snowflake 에선 되지만(VARIANT 와 문자열 비교 시 암묵 변환) 명시 캐스트 `v:name::string = 'a'` 가 안전하다. fakesnow 는 캐스트 없는 비교가 깨진다.
- 경로 결과를 그대로 다른 테이블에 넣으면 문자열에 따옴표가 남는다. 적재 시 반드시 `::string`.
- JSON 숫자는 `1.0` 과 `1.10` 처럼 표기가 보존된다 (`:n::string` → `'1.0'`). 숫자로 비교하려면 캐스트.
- fakesnow 기준 차이 (실 계정에서 확인할 것): `TYPEOF` 가 항상 `JSON` (Snowflake 는 `OBJECT`/`ARRAY`/`VARCHAR`/`INTEGER`/`DECIMAL`/`BOOLEAN`/`NULL_VALUE`), `OBJECT_KEYS`/`OBJECT_INSERT`/`ARRAY_CONTAINS`/`ARRAY_CAT`/`STRTOK_TO_ARRAY` 미지원, `FLATTEN(path => ...)` 과 `OUTER => TRUE` 무시, `PARSE_JSON('"a"')::string` 이 따옴표를 남김(열 경로는 정상), `ARRAY`/`OBJECT` 열이 `DESCRIBE` 에 `VARIANT` 로 보임, 19자리 넘는 JSON 숫자 실패.

## 오해 → 실제 (테스트로 확인)
- **오해**: `ARRAY_SIZE(v)` 는 v 가 배열이 아니면 에러다.
  **실제**: NULL. 객체에 `ARRAY_SIZE` 를 하면 조용히 NULL 이 온다. (`test_constructing_and_aggregating_json`)
- **오해**: 없는 키에 `IS_NULL_VALUE` 를 하면 FALSE.
  **실제**: NULL (입력이 SQL NULL 이므로). "JSON null 인가" 와 "키가 없나" 는 `IS_NULL_VALUE` 와 `IS NULL` 로 따로 물어야 한다. (`test_json_null_is_not_sql_null_until_cast`)
- 맞은 예측: `v:name` 은 `"a"` 이고 `::string` 이 `a`, JSON null 은 `IS NULL` 거짓/`IS_NULL_VALUE` 참/캐스트하면 SQL NULL, 키 대소문자 구분, `OBJECT_CONSTRUCT` 는 NULL 값 버림, FLATTEN 의 `index` vs `key`.

## 스스로 답해볼 질문
1. 이벤트 로그 `{"user": {"id": 1}, "items": [{"sku": "a", "qty": 2}]}` 를 `(user_id, sku, qty)` 행으로 펴는 쿼리를 써 보라. items 가 빈 배열인 이벤트는 어떻게 되나?
2. `v:price` 로 정렬하면 숫자 순서인가 문자열 순서인가? 왜 캐스트가 필요한가?
3. 원본 JSON 을 VARIANT 로 두는 것과 적재 때 열로 펴는 것(04장 `MATCH_BY_COLUMN_NAME`)의 장단점은?

## 대응 테스트
- [tests/test_05_semi_structured.py](../tests/test_05_semi_structured.py)

## 참고
- 반정형 타입 (VARIANT/OBJECT/ARRAY): https://docs.snowflake.com/en/sql-reference/data-types-semistructured
- 경로 표기와 캐스트: https://docs.snowflake.com/en/user-guide/querying-semistructured
- NULL 값 (JSON null vs SQL NULL): https://docs.snowflake.com/en/user-guide/semistructured-considerations#null-values
- `FLATTEN`: https://docs.snowflake.com/en/sql-reference/functions/flatten
- `OBJECT_CONSTRUCT`/`ARRAY_CONSTRUCT`/`ARRAY_AGG`/`OBJECT_AGG`: https://docs.snowflake.com/en/sql-reference/functions-semistructured
