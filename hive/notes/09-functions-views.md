# 09. 함수, UDF, 뷰

**한 줄 요약**: 내장 함수는 `SHOW FUNCTIONS LIKE 'date%'`(SQL 와일드카드) 와 `DESCRIBE FUNCTION EXTENDED` 로 찾고, 세션용 `TEMPORARY MACRO` 와 메타스토어에 저장되는 영구 `FUNCTION`(이름이 `db.함수`) 으로 확장한다. `TRANSFORM` 은 행을 외부 명령에 탭 구분 텍스트로 흘려 보낸다. 뷰는 저장된 SQL(디렉터리 없음), materialized view 는 결과를 저장한 테이블이며 원본이 ACID 일 때만 쿼리 재작성에 쓰인다.

## 핵심 개념
- **함수 찾기**: `SHOW FUNCTIONS LIKE 'date%'` 는 SQL `LIKE` 와일드카드(`%` 만, `_` 는 리터럴, 대소문자 무시, `|` 로 여러 패턴). 공식 문서의 "Java 정규식" 설명과 다르게 `date.*` 는 빈 결과다. `DESCRIBE FUNCTION EXTENDED f` 는 시그니처·예시·`Function class`·`Function type:BUILTIN|PERSISTENT` 를 보여 준다.
- **자주 쓰는 내장 함수**: `get_json_object(json, '$.a.c[1]')` 은 **항상 STRING** (없으면 NULL), `json_tuple` 은 `LATERAL VIEW` 로 여러 키를 한 번에. `regexp_extract(s, re, group)`, `regexp_replace`, `split`(배열), `concat_ws` 는 NULL 을 건너뜀, `from_unixtime`, `date_format`, `to_date`, `months_between`, `translate`, `initcap`, `instr`.
- **TEMPORARY MACRO**: `CREATE TEMPORARY MACRO tax(amount DOUBLE, rate DOUBLE) amount * rate` — 세션 안에서만 보인다 (다른 세션은 `Invalid function`).
- **영구 함수**: `CREATE FUNCTION shout AS '<클래스>' [USING JAR '...']`. 메타스토어 `FUNCS` 에 `db.shout` 로 저장돼 다른 세션/DB 에서는 `db.shout(...)` 로 부른다. 클래스를 못 찾으면 등록 자체가 거부된다. classpath 에 이미 있는 클래스(예: `GenericUDFUpper`) 면 jar 없이도 된다.
- **TRANSFORM**: `SELECT TRANSFORM (cols) USING 'cmd' AS (a INT, b STRING) FROM t` — 입력 열을 탭 구분 텍스트로 stdin 에 쓰고 stdout 을 다시 행으로 파싱한다. `AS` 에 타입을 안 주면 전부 STRING, 열 수가 입력과 달라도 된다.
- **뷰**: `Table Type: VIRTUAL_VIEW`, 디렉터리 없음. `DESCRIBE FORMATTED` 에 `Original Query` 와 모든 이름을 한정한 `Expanded Query` 가 있다. 매 쿼리마다 원본을 읽는다 (계획의 `insideView TRUE`). `SELECT *` 뷰는 **생성 시점 열 목록으로 고정** 되어 원본에 열을 더해도 안 보인다 → `ALTER VIEW v AS …` 로 다시 만든다. INSERT 불가, `SHOW VIEWS` 와 `SHOW TABLES` 양쪽에 나온다.
- **Materialized view**: `CREATE MATERIALIZED VIEW mv STORED AS ORC AS …` → `MATERIALIZED_VIEW` 타입, 디렉터리에 결과 저장. 같은 집계를 묻는 쿼리는 CBO 가 MV 스캔으로 **재작성**(계획에 `alias: db.mv`, `Group By` 없음). 원본에 INSERT 가 들어오면 낡은 MV 는 재작성에 안 쓰이고(직접 읽으면 낡은 값) `ALTER MATERIALIZED VIEW mv REBUILD` 뒤에 다시 쓰인다. 원본이 non-ACID 면 생성 자체가 거부된다 (`transactional` 필요).
- **쿼리 결과 캐시**: `hive.query.results.cache.enabled=true` 기본. 같은 쿼리를 다시 돌리면 계획이 `Cached Query Result` 가 되고 원본 테이블이 바뀌면 무효화된다. 계획을 볼 때는 꺼야 한다.

## 헷갈렸던 점 / 함정
- `SHOW FUNCTIONS LIKE` 패턴은 정규식이 아니다. `date*` 도 `date.*` 도 빈 결과.
- 영구 함수는 **현재 DB 에 종속**된다. 다른 DB 에서는 접두어 없이 못 부른다.
- 계획에서 뷰/MV 가 쓰였는지는 트리 형식(`hive.explain.user=true`) 에 안 나온다. `SET hive.explain.user=false` 로 고전 형식의 `alias:` 를 본다.
- MV REBUILD 뒤 같은 쿼리의 계획이 `Cached Query Result` 로 나와 MV 재작성이 안 된 것처럼 보인다. 결과 캐시 때문이다.

## 오해 → 실제
- **오해**: `SHOW FUNCTIONS LIKE` 는 Java 정규식(`date.*`)이다.
  **실제**: SQL `%` 와일드카드. `test_show_and_describe_function`.
- **오해**: MV REBUILD 뒤 바로 MV 재작성 계획이 보인다.
  **실제**: 결과 캐시가 먼저 답한다. `test_materialized_view_rewrites_queries_until_source_changes`.
- (맞은 예측) 매크로는 세션 범위, 영구 함수는 `db.이름`, TRANSFORM 은 타입 없으면 STRING, `SELECT *` 뷰 열 고정, MV 는 원본 변경 뒤 재작성 중단·REBUILD 로 복구, non-ACID 원본 MV 거부.

## 대응 테스트
- [tests/test_09_functions_views.py](../tests/test_09_functions_views.py)

## 참고
- 내장 함수: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+UDF
- 함수 DDL(CREATE FUNCTION/MACRO): https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-Create/Drop/ReloadFunction
- TRANSFORM: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Transform
- 뷰: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-Create/Drop/AlterView , Materialized view: https://cwiki.apache.org/confluence/display/Hive/Materialized+views
- 결과 캐시: https://cwiki.apache.org/confluence/display/Hive/Configuration+Properties#ConfigurationProperties-hive.query.results.cache.enabled
