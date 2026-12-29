# 07. DuckDB 만의 SQL

**한 줄 요약**: DuckDB 의 SQL 은 PostgreSQL 방언 위에 **타이핑을 줄이는 문법**(FROM-first, `EXCLUDE`/`REPLACE`, `GROUP BY ALL`, `QUALIFY`, `COLUMNS()`, prefix alias, 점 호출) 과 **중첩 타입 + 람다**(LIST/STRUCT/MAP/UNION, list comprehension), 분석용 조인(ASOF/POSITIONAL/2.0 NEAREST), 매크로/변수/재귀 CTE(`USING KEY`), 그리고 2.0 에 들어온 **데이터 수정 CTE·트리거·`$var`·중첩 스키마** 를 얹은 것이다. 전부 in-memory 에서 1 초 안에 확인된다.

## 핵심 개념

### SELECT 를 짧게 (`test_select_shortcuts`)
- `FROM sales SELECT cat, sum(amt) GROUP BY ALL ORDER BY ALL` — FROM 을 먼저, SELECT 는 생략 가능(`FROM t` 만으로 `SELECT *`), 집계 외 열은 `GROUP BY ALL` 이 알아서.
- `SELECT * EXCLUDE (d) REPLACE (amt * 2 AS amt)`, `QUALIFY row_number() OVER (...) = 1`(윈도우 결과로 거르기, 서브쿼리 불필요).
- `COLUMNS(lambda c: c LIKE 'a%')`/`COLUMNS('regex')` 로 열 이름 패턴 선택 + `max(COLUMNS(...))` 로 여러 열에 같은 집계.
- `SELECT x: 1, y: 'a'`(prefix alias), 끝 쉼표 허용, `'abc'.upper()`/`[1,2].len()` 점 호출, 문자열/리스트 슬라이스 `'hello'[2:3]`, `[..][-2:]`.
- `try(expr)`/`try_cast` 는 오류 대신 NULL. `//` 정수 나눗셈, `^` 는 거듭제곱(DOUBLE), `~` 정규식(2.0 부분 매칭). `SUMMARIZE t` 는 열별 min/max/approx_unique/분위수 테이블.

### 중첩 타입과 람다 (`test_nested_types_and_lambdas`)
- `[x * 2 FOR x IN [1,2,3] IF x > 1]`, `list_transform(l, lambda x: x + 1)`, `list_filter`, `list_reduce(l, lambda a, b: a + b)`.
- `{'a': 1}.a`, `MAP {'k': 1}['k']`, `union_value(str := 'y')::UNION(num INT, str VARCHAR)` + `union_tag`.
- `unnest(list)` 는 행을 늘리고 `unnest(struct)` 는 열을 늘린다. `recursive := true` 는 리스트→struct 까지 펴지만 struct 안의 리스트는 값으로 남긴다.
- JSON: `->` 는 JSON, `->>` 는 텍스트, `json_extract(j, '$.a')`.

### PIVOT, 윈도우 (`test_pivot_unpivot_and_window_frames`)
- `PIVOT sales ON cat USING sum(amt) GROUP BY id` 는 값 목록을 **실행 시점에** 알아낸다(열이 동적). `UNPIVOT (...) ON a, b INTO NAME k VALUE v`.
- 윈도우 프레임 `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW`, `GROUP BY CUBE`.

### 조인 (`test_asof_positional_nearest_joins`)
- **ASOF JOIN** `ON t.sym = p.sym AND t.ts >= p.ts`: 같은 키에서 조건을 만족하는 **가장 가까운 한 행**(시세 붙이기). 부등식 하나가 꼭 있어야 한다.
- **POSITIONAL JOIN**: 행 번호로 짝(두 열을 나란히 붙일 때).
- **NEAREST JOIN**(2.0): `JOIN prices p NEAREST 1 BY DISTANCE abs(epoch(t.ts - p.ts))` — ON 이 없고 거리(낮을수록)/`BY SIMILARITY`(높을수록) 식으로 k 개를 고른다. 벡터 검색용(`array_cosine_similarity`) 이지만 숫자 거리면 뭐든 된다. `NEAREST 2` 면 행이 2 배.

### 매크로, 재귀 CTE, 변수 (`test_macros_recursive_cte_variables`)
- `CREATE MACRO add1(x) AS x + 1`(스칼라), `CREATE MACRO top_cat(n) AS TABLE SELECT ... LIMIT n`(테이블, `FROM top_cat(1)`). 매크로는 실행 때 인라인된다.
- `WITH RECURSIVE r(n, cnt) USING KEY (n)`: 키별로 최신 행만 유지하는 재귀(그래프 탐색의 방문 집합). 보통 재귀는 모든 중간 행을 합친다.
- `SET VARIABLE thr = 15` → `getvariable('thr')` 또는 2.0 의 **`$thr`**. `duckdb_variables()`.

### 쓰기 문법 (`test_merge_returning_and_data_modifying_cte`)
- `MERGE INTO ... USING ... ON ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`, `RETURNING merge_action, id` 로 무슨 일이 났는지. (2.0.0 의 "다중 매치 오류" 는 2.0.1 에서 되돌려졌다 — 1.x 처럼 매치마다 갱신.)
- `INSERT INTO t BY NAME SELECT ...`(열 이름으로 맞춤), `UPDATE ... RETURNING`.
- **데이터 수정 CTE**(2.0): `WITH del AS (DELETE FROM sales WHERE id = 9 RETURNING *) INSERT INTO archive SELECT * FROM del` — 지우면서 옮기기가 한 문장.

### 트리거 (`test_triggers`, 2.0)
- `CREATE TRIGGER t AFTER INSERT ON sales FOR EACH ROW INSERT INTO log VALUES ('ins ' || NEW.id)` — 본문은 **SQL 문 하나**(BEGIN/END, EXECUTE 없음). 행 단위는 `NEW.col`/`OLD.col`.
- 문 단위: `AFTER DELETE ON sales REFERENCING OLD TABLE AS o FOR EACH STATEMENT INSERT INTO cnt SELECT count(*) FROM o`(전이 테이블).
- 제한: `BEFORE ... FOR EACH ROW` 미지원, `UPDATE FOR EACH ROW` 미지원, 트리거 있는 테이블엔 `MERGE INTO` 불가, 뷰/INSTEAD OF/임시 트리거 없음. `duckdb_triggers()`(action_timing, event_manipulation, for_each, sql), `DROP TRIGGER t ON sales`.

### 중첩 스키마 (`test_nested_schemas`, 2.0)
- `CREATE SCHEMA finance; CREATE SCHEMA finance.reports; CREATE TABLE finance.reports.q3 (...)`. 카탈로그엔 `duckdb_schemas().parent_schema` 로만 중첩이 보이고 `schema_name` 은 `reports`, `duckdb_tables().schema_name` 도 `reports` 다.

## 헷갈렸던 점 / 함정
- `unnest(struct)` 는 SELECT 의 최상위에서만 된다(`typeof(unnest(...))` 는 binder 오류).
- NEAREST 조인은 키 조건이 없다(`ON` 을 쓰면 문법 오류). 심볼별로 묶으려면 거리 식에 같은 심볼 여부를 넣거나 WHERE 로 거른다.
- 트리거 본문에 두 문장을 넣고 싶으면 트리거를 두 개 만든다(생성 순서대로 실행).

## 오해 → 실제
- **오해**: 트리거 본문은 `EXECUTE (...)` 나 `BEGIN ... END` 로 감싼다.
  **실제**: SQL 문 하나를 그대로 쓴다 (`test_triggers`).
- **오해**: NEAREST 조인도 `ON` 조건에 거리를 쓴다.
  **실제**: `JOIN b NEAREST k BY DISTANCE <식>` 이고 ON 이 없다 (`test_asof_positional_nearest_joins`).
- **오해**: 중첩 스키마는 `duckdb_schemas()` 에 `finance.reports` 로 보인다.
  **실제**: 이름은 `reports`, 부모는 `parent_schema` 열 (`test_nested_schemas`).
- **오해**: `unnest(..., recursive := true)` 는 struct 안의 리스트까지 행으로 편다.
  **실제**: 리스트→struct 는 펴고 안쪽 리스트는 값으로 남긴다 (`test_nested_types_and_lambdas`).

## 대응 테스트
- [tests/test_07_friendly_sql.py](../tests/test_07_friendly_sql.py)

## 참고
- Friendly SQL 목록: https://duckdb.org/docs/stable/sql/dialect/friendly_sql
- SELECT(`EXCLUDE`/`REPLACE`/`COLUMNS`/`QUALIFY`): https://duckdb.org/docs/stable/sql/query_syntax/select , https://duckdb.org/docs/stable/sql/query_syntax/qualify
- 람다: https://duckdb.org/docs/stable/sql/functions/lambda , 리스트/struct/map/union: https://duckdb.org/docs/stable/sql/data_types/overview
- PIVOT: https://duckdb.org/docs/stable/sql/statements/pivot , ASOF: https://duckdb.org/docs/stable/guides/sql_features/asof_join , FROM/조인(NEAREST): https://duckdb.org/docs/2.0/sql/query_syntax/from.html
- 매크로: https://duckdb.org/docs/stable/sql/statements/create_macro , 재귀 CTE/`USING KEY`: https://duckdb.org/docs/stable/sql/query_syntax/with , 변수: https://duckdb.org/docs/stable/sql/statements/set_variable
- MERGE: https://duckdb.org/docs/stable/sql/statements/merge_into , 트리거: https://duckdb.org/docs/2.0/sql/statements/create_trigger.html , 스키마: https://duckdb.org/docs/2.0/sql/statements/create_schema.html
