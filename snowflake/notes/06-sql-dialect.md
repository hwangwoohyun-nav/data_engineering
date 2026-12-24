# 06. Snowflake SQL 방언

**한 줄 요약**: Snowflake SQL 은 ANSI 에 "덜 쓰게 해 주는" 확장을 얹었다. `QUALIFY`(window 결과 필터), `SELECT * EXCLUDE/RENAME/REPLACE`, `GROUP BY ALL`, `IFF`/`NVL`/`DECODE`, `DATEADD`/`DATEDIFF`, `LISTAGG`, `ILIKE`, `TOP`, `SAMPLE`, `PIVOT`, `MINUS`, `ASOF JOIN`, `OBJECT_CONSTRUCT(*)`. 정규식은 **문자열 전체** 에 걸리고, `DESC` 정렬은 **NULL 이 먼저** 온다.

## 핵심 개념
- **QUALIFY**: `WHERE` 가 행을, `HAVING` 이 그룹을 거르듯 `QUALIFY` 는 **window 함수 결과** 를 거른다. "그룹별 상위 1건" 을 서브쿼리 없이: `... QUALIFY ROW_NUMBER() OVER (PARTITION BY cust ORDER BY amt DESC) = 1`. SELECT 의 별칭(`r`)도 쓸 수 있다.
- **SELECT \***: `* EXCLUDE (a, b)`, `* RENAME (a AS x)`, `* REPLACE (expr AS a)`, 섞어서 `* EXCLUDE d RENAME cust AS c`. 열이 많은 테이블에서 "하나만 빼고" 가 한 줄. `table.* EXCLUDE (...)` 도 된다.
- **GROUP BY ALL**: SELECT 의 비집계 열 전부로 묶는다. `GROUP BY 1, 2` 위치 지정도 된다.
- **조건 축약**: `IFF(cond, a, b)` = 2분기 CASE, `NVL`/`IFNULL`/`COALESCE`, `NVL2(x, if_not_null, if_null)`, `ZEROIFNULL`, `NULLIF`, `DECODE(expr, v1, r1, v2, r2, default)`. `NULL > 15` 는 NULL 이라 `IFF` 는 else 쪽으로 간다.
- **날짜**: `DATEADD(part, n, d)` = `d + n`(day) = `d + INTERVAL 'n day'`. `DATEDIFF(part, a, b)` 는 **경계를 넘은 횟수** 라 `2023-12-31 → 2024-01-01` 이 1년. `DATEADD(month, 1, '01-31')` 은 월말로 보정(2-29). `DATE_TRUNC`, `LAST_DAY`, `YEAR()`/`DAYNAME()`, `TIME_SLICE(ts, 15, 'minute')`(버킷), `date - date` 는 일수.
- **문자열**: `ILIKE`(대소문자 무시), `LIKE ANY ('a%', 'b%')`, `RLIKE`/`REGEXP_LIKE` 는 **패턴이 전체 문자열과 일치** 해야 한다 (`'ann' RLIKE 'a'` 는 거짓, `'a.*'` 는 참). `SPLIT_PART(s, '-', -1)`(음수 = 뒤에서), `REGEXP_SUBSTR`, `INITCAP`, `CONCAT_WS`, `'a' || 1`(숫자도 붙는다), `LPAD`.
- **행 고르기**: `TOP n`(= LIMIT), `SAMPLE (n ROWS)`/`SAMPLE (p)`(확률 %), `VALUES (1,'a'),(2,'b') AS t(n, s)`(별칭 없으면 `COLUMN1, COLUMN2`), `MINUS` = `EXCEPT`.
- **PIVOT/UNPIVOT**: `FROM (subquery) PIVOT (SUM(amt) FOR region IN ('east', 'west'))` — 서브쿼리에서 필요한 열만 남겨야 나머지 열이 그룹 키로 끼지 않는다. `UNPIVOT (amt FOR region IN (east, west))` 는 열 이름이 값이 되므로 **대문자** `'EAST'`.
- **window/집계 추가분**: `LAG/LEAD`, `ROWS BETWEEN`, `COUNT_IF`, `MEDIAN`, `MIN_BY/MAX_BY`, `APPROX_COUNT_DISTINCT`, `LISTAGG(DISTINCT x, ',') WITHIN GROUP (ORDER BY x)`, `TABLE(GENERATOR(ROWCOUNT => n))` + `SEQ4()`/`UNIFORM()` 으로 더미 행.
- **조인**: `ASOF JOIN ... MATCH_CONDITION (o.d >= r.at)` — "그 시점 이전의 최신 값" 을 서브쿼리 없이 (환율/가격 이력에 필수). 재귀 CTE `WITH RECURSIVE`.
- **NULL 정렬**: 기본이 `ASC NULLS LAST`, **`DESC NULLS FIRST`**. `ORDER BY amt DESC LIMIT 1` 이 NULL 행을 돌려준다. `NULLS LAST` 를 붙인다.
- `OBJECT_CONSTRUCT(*)` 는 행 전체를 JSON 으로 (NULL 열은 빠짐, 05장 규칙).

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_06_sql_dialect.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    cur = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    cur.execute(\"create table o as select * from values (1,'ann',10),(2,'ann',30),(3,'bob',20) as t(id, cust, amt)\")
    print(cur.execute('select * exclude (id) from o qualify row_number() over (partition by cust order by amt desc) = 1').fetchall())
    print(cur.execute('select id from o order by amt desc limit 1').fetchall(), cur.execute(\"select 'ann' rlike 'a', 'ann' rlike 'a.*'\").fetchall())"
```

## 헷갈렸던 점 / 함정
- `RLIKE`/`REGEXP_LIKE`/`REGEXP_SUBSTR` 의 anchoring: 다른 DB 의 `~`/`REGEXP` 처럼 부분 일치가 아니다. 부분 일치는 `.*pat.*` 또는 `REGEXP_SUBSTR(...) IS NOT NULL`/`REGEXP_COUNT > 0`.
- `DATEDIFF` 는 "경과 시간" 이 아니라 "경계 횟수". 나이·개월 계산에 그대로 쓰면 틀린다 (`MONTHS_BETWEEN` 은 소수로 준다).
- `PIVOT` 을 테이블에 바로 걸면 SELECT 되지 않은 열(id, d)이 그룹 키가 되어 행이 안 합쳐진다. 서브쿼리로 열을 줄인다.
- `UNPIVOT` 의 값은 열 이름(대문자) 이다. 소문자 라벨이 필요하면 `LOWER()`.
- fakesnow 기준 차이: `DATEADD(day, 1, date)` 가 DATE 가 아니라 TIMESTAMP 로 온다 (Snowflake 는 입력 타입 유지) — 테스트는 `::date` 로 맞췄다. `TO_CHAR(d, 'YYYY-MM')` 포맷 무시, `RATIO_TO_REPORT`/`HLL`/`WIDTH_BUCKET`/`MATCH_RECOGNIZE`/`COLLATE`/`'1' + 2` 암묵 변환 미지원, `MODE` 동률 선택이 다를 수 있다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `'ann' RLIKE 'a'` 는 참이다 (부분 일치).
  **실제**: 거짓. Snowflake 정규식 함수는 전체 일치. `'a.*'` 라야 참. (`test_listagg_and_string_matching`)
- **오해**: `ORDER BY amt DESC LIMIT 1` 은 최대값 행을 준다.
  **실제**: NULL 행(id 4). DESC 는 NULLS FIRST 가 기본. (`test_object_construct_star_and_null_ordering`)
- **오해**: `DATEDIFF(year, '2023-12-31', '2024-01-01')` 은 0.
  **실제**: 1. 연도 경계를 한 번 넘었다. (`test_date_arithmetic_has_three_spellings`)
- 맞은 예측: `QUALIFY` 로 서브쿼리 제거, `EXCLUDE/RENAME/REPLACE`, `GROUP BY ALL`, `IFF`/`NVL`/`DECODE`, `LISTAGG`/`PIVOT`/`SAMPLE`/`TOP`/`MINUS`, 날짜 더하기 세 표기 동일.

## 스스로 답해볼 질문
1. "고객별 최근 주문" 을 `QUALIFY` 로, 그리고 표준 SQL 로 써서 비교해 보라. 성능은 같은가?
2. `WHERE email RLIKE '@company\\.com'` 이 아무것도 안 돌려준다. 왜? 세 가지 고치는 법은?
3. 시세 테이블에서 체결 시각 직전 가격을 붙일 때 `ASOF JOIN` 과 "window + 자기 조인" 의 차이는?

## 대응 테스트
- [tests/test_06_sql_dialect.py](../tests/test_06_sql_dialect.py)

## 참고
- `QUALIFY`: https://docs.snowflake.com/en/sql-reference/constructs/qualify
- `SELECT * EXCLUDE/RENAME/REPLACE`: https://docs.snowflake.com/en/sql-reference/sql/select#parameters
- `GROUP BY ALL`: https://docs.snowflake.com/en/sql-reference/constructs/group-by
- 조건 함수 (`IFF`, `NVL`, `DECODE`): https://docs.snowflake.com/en/sql-reference/functions-conditional-expression
- `DATEADD`/`DATEDIFF`: https://docs.snowflake.com/en/sql-reference/functions/dateadd , https://docs.snowflake.com/en/sql-reference/functions/datediff
- 정규식 anchoring: https://docs.snowflake.com/en/sql-reference/functions-regexp#general-usage-notes
- `PIVOT`/`UNPIVOT`: https://docs.snowflake.com/en/sql-reference/constructs/pivot
- `ASOF JOIN`: https://docs.snowflake.com/en/sql-reference/constructs/asof-join
- NULL 정렬 기본값: https://docs.snowflake.com/en/sql-reference/constructs/order-by#usage-notes
