# 09. 데이터 타입

한 줄 요약: PostgreSQL 의 타입은 "저장 형식 + 연산자 + 콜레이션" 묶음이다. 돈은 `numeric`, 시각은 `timestamptz`(UTC 저장, 세션 TZ 로 표시), 반정형은 `jsonb`(정규화 + GIN), 구간은 range/multirange + EXCLUDE, 키는 identity/uuidv7. 함정은 대부분 **암시적 변환**(리터럴은 numeric, 문자열 경계는 세션 TZ, varchar 캐스트는 자름) 과 **콜레이션**(정렬 순서와 LIKE 인덱스) 에 있다.

## 핵심 개념

### 숫자
- `0.1 + 0.2` 는 `float8` 에선 `0.30000000000000004`, `numeric` 에선 정확. **소수/지수 리터럴(`1.5`, `1.5e10`) 은 전부 numeric** 이고 float 는 캐스트해야 한다. `numeric(5,2)` 로의 반올림은 half away from zero(`1.005 → 1.01`).
- 정수 나눗셈은 0 쪽으로 버림(`7/2 = 3`, `-7/2 = -3`), `7/2.0` 은 numeric. **int4 오버플로는 오류**(`22003`), wrap 하지 않는다. psycopg 는 `Decimal` 을 numeric 으로 보내고 scale 을 보존한다(`1.10`).
- 크기: `numeric` 은 가변(4B varlena 헤더 + 2B 단위 digit, 1 → 8B, 30자리 → 22B), `float8` 은 8B. 돈 계산엔 numeric, 집계·통계엔 float.

### 문자열
- `char(n)` 은 공백 패딩이지만 비교/`length` 는 패딩을 무시하고 text 연산으로 가면 패딩이 사라진다. 쓰지 말 것. `varchar(n)` 은 **명시적 캐스트는 조용히 자르고**(`'abcd'::varchar(3) = 'abc'`) **열에 대입할 때는 `22001` 오류**(넘친 게 공백이면 허용). `text` 가 기본.
- `length` 는 문자 수, `octet_length` 는 바이트(UTF8 한글 3B). `ILIKE` 는 대소문자 무시. `bytea` 는 `'\xDEAD'` 또는 psycopg `bytes`.

### 시각
- `timestamptz` 는 **UTC 로 저장** 하고 세션 `timezone` 으로 해석/표시한다. 같은 문자열 `'2024-06-01 12:00'` 을 UTC 세션에서 넣으면 12:00Z, KST 세션에서 넣으면 03:00Z. `timestamp`(without tz) 는 문자열 그대로 저장(벽시계). 둘 다 8B int64 마이크로초. psycopg 는 tz 를 aware datetime 으로 준다. 운영에선 timestamptz + UTC 세션이 안전.
- `now()` 는 **트랜잭션 시작 시각** 으로 고정(한 트랜잭션 안에서 같은 값), 실제 시각은 `clock_timestamp()`. `date + interval '1 month'` 는 월말 보정(1/31 + 1 month = 2/29), `date - date` 는 정수 일수. DST 가 있는 TZ 에선 `+ interval '1 day'`(같은 벽시계 시각, 23시간) 과 `+ interval '24 hours'` 가 다르다.

### 배열, jsonb, range
- 배열은 **1-based**, 범위 밖 첨자는 NULL, 슬라이스 `[2:3]`, `@>`/`&&`/`= ANY`, `unnest`/`array_agg(ORDER BY)`. 다차원은 직사각형이어야. psycopg 는 Python list 를 배열로 보내는데 작은 int 는 `smallint[]` 로 추론되므로 `::int[]` 캐스트가 안전.
- `jsonb` 는 **정규화** 한다: 키를 길이→바이트 순으로 정렬, 중복 키는 마지막, 공백 제거(`json` 은 원문 보존). `->`(jsonb) vs `->>`(text), `#>>'{n,0}'`, `@>`(포함), `?`(키 존재), jsonpath(`@?`, `jsonb_path_query_array`), `||`/`-`/`jsonb_set`. **`-` 가 `||` 보다 먼저 묶인다** → 괄호. psycopg 는 `Jsonb(dict)` 로 보낸다.
- jsonb GIN: 기본 `jsonb_ops` 는 키와 값을 따로 색인해 `?`/`@>` 모두 지원, `jsonb_path_ops` 는 경로+값 해시만 색인해 **더 작고 `@>` 전용**(`?` 는 못 쓴다). 둘 다 있으면 `@>` 는 작은 쪽을 고른다.
- range 는 이산형이면 `[)` 로 정규화(`int4range(1,5,'[]') = [1,6)`), `@>`/`&&`/`isempty`. multirange 는 `{[1,2),[6,8)}`, **multirange − multirange 만 있고 multirange − range 연산자는 없다**. `EXCLUDE USING gist (room WITH =, during WITH &&)`(btree_gist 필요) 로 "같은 방 겹치는 예약 금지"(`23P01`); 경계가 맞닿는 `[10,12)`/`[12,13)` 은 겹침이 아니다.

### enum, 도메인
- enum 은 선언 순서로 정렬(`enumsortorder`, 중간 삽입은 1.5 같은 소수), 잘못된 값은 `22P02`. **`ADD VALUE` 는 트랜잭션 안에서 가능하지만 그 트랜잭션에서 새 값을 쓰면 `55P04`**, **`DROP VALUE` 는 파싱되지만 "not implemented"**(RENAME 만). 값이 자주 바뀌면 참조 테이블이 낫다.
- 도메인은 CHECK 가 붙은 타입 별칭(`positive_int`). 위반은 `23514` 에 도메인 이름이 찍힌다.

### identity, uuid, 생성 열
- `GENERATED ALWAYS AS IDENTITY` 는 시퀀스를 쓴다. **시퀀스는 트랜잭션 밖** 이라 롤백해도 번호가 소비돼 구멍이 난다(1, 3). 직접 값을 넣으려면 `OVERRIDING SYSTEM VALUE`(아니면 `428C9`), 그러면 시퀀스는 그 값을 몰라 나중에 충돌 → `setval(seq, max(id))`. `pg_get_serial_sequence`, `attidentity = 'a'`, 한 문장 안에서도 행마다 `nextval`, `currval` 은 세션의 마지막 값.
- `uuidv7()`(18+) 은 시간순 단조라 B-tree 에 유리하고 `uuid_extract_timestamp` 로 시각을 꺼낸다. `uuidv4()` = `gen_random_uuid()` 는 무작위. 16B.
- 생성 열: `STORED` 는 디스크에 저장(인덱스 가능), **18+ 기본은 VIRTUAL**(읽을 때 계산, 튜플 `lp_len` 36 = a,b,s 만; 행 값으로 꺼내면 40). 19.0 에선 virtual 열에 인덱스를 못 만든다. 생성 열에 직접 대입은 `428C9`.

### NULL, 콜레이션
- `NULL = NULL` 은 NULL, `IS DISTINCT FROM` 은 NULL 안전. 집계는 NULL 을 건너뛴다(`count(*)` 3, `count(x)` 2). **`2 NOT IN (1, NULL)` 은 NULL**(= false 처럼 걸러짐) 이 NOT IN 함정. `ORDER BY` ASC 는 NULL 이 마지막(`NULLS FIRST` 로 바꿈). `UNIQUE` 는 NULL 끼리 구분(중복 허용), `UNIQUE NULLS NOT DISTINCT`(15+) 면 하나만. `concat` 은 NULL 을 빈 문자열로, `||` 는 NULL.
- 콜레이션은 정렬/비교 규칙. 공식 이미지 DB 는 libc `en_US.utf8`: 대소문자를 섞어 사전순, **기호 `_` 는 1차 비교에서 무시** 돼 `_x` 가 `x` 자리로 가고 한글이 숫자보다 앞. `"C"` 는 바이트 순(숫자 < 대문자 < `_` < 소문자 < 한글). ICU(`en-x-icu`) 는 기호 < 숫자 < 라틴 < 한글, `ko-x-icu` 는 한글이 라틴보다 앞. 콜레이션이 다르면 **인덱스 순서가 달라** 같은 데이터도 결과 순서가 바뀐다(glibc 업그레이드 시 인덱스 손상 이슈의 원인).
- `LIKE 'name1%'` 는 C 가 아닌 콜레이션의 B-tree 로는 **Index Cond 가 되지 않는다**(인덱스 전체 + Filter). `text_pattern_ops` 인덱스(C 순서) 를 만들면 `~>=~ 'name1' AND ~<~ 'name2'` 범위 조건으로 쓴다. 같은 열에 `=` 용과 LIKE 용 두 인덱스가 필요할 수 있다.

## 헷갈렸던 점 / 함정
- `SHOW lc_collate` 는 19 에서 파라미터가 아니다. DB 콜레이션은 `pg_database.datcollate`/`datlocprovider`.
- `pg_column_size(t.*)` 는 virtual 생성 열을 계산해 포함하므로 "저장 안 됨" 의 증거가 아니다. pageinspect `lp_len` 으로 봐야 한다.
- psycopg 는 Python int 를 값 크기에 맞춰 `smallint`/`int`/`bigint` 로 보낸다. `pg_typeof(%s)` 로 확인하고 필요하면 캐스트.

## 오해 → 실제
- 오해: `1.5e0` 은 float8 리터럴이다. → 실제: 지수 표기도 numeric (`test_numeric_vs_float_and_integer_division`).
- 오해: `'abcd'::varchar(3)` 은 22001 오류다. → 실제: 명시적 캐스트는 조용히 자르고, 열 대입만 오류 (`test_text_varchar_char`).
- 오해: `a || b - 'k'` 는 왼쪽부터 묶인다. → 실제: `-` 가 먼저 (`test_jsonb_normalization_operators_and_path`).
- 오해: `multirange - range` 연산자가 있다. → 실제: multirange 끼리만 (`test_range_multirange_and_exclusion_constraint`).
- 오해: `ALTER TYPE ... DROP VALUE` 는 문법 오류다. → 실제: `0A000 not implemented` (`test_enum_and_domain`).
- 오해: en_US 콜레이션은 `_x` 를 앞에 둔다. → 실제: glibc 는 기호를 무시해 `x` 자리, 한글이 맨 앞. ICU 는 기호가 앞 (`test_collation_affects_order_and_like_index`).
- 오해: en_US 인덱스로 LIKE 접두사는 Seq Scan 이 된다. → 실제: `enable_seqscan = off` 면 인덱스 전체를 Bitmap 으로 읽고 Filter 한다. 핵심은 "Index Cond 가 없다" 는 것.
- 나머지(timestamptz 세션 TZ 해석, now() 고정, DST 1 day ≠ 24 hours, 배열 1-based, jsonb 정규화/path_ops 크기·`?` 미지원, EXCLUDE 23P01, enum 55P04, identity 구멍/428C9/setval, uuidv7 단조, virtual 기본·인덱스 불가, NOT IN NULL, UNIQUE NULLS NOT DISTINCT) 는 예측대로.

## 대응 테스트
- [tests/test_09_types.py](../tests/test_09_types.py)

## 참고
- 데이터 타입 총람: https://www.postgresql.org/docs/19/datatype.html (numeric: datatype-numeric, character: datatype-character, datetime: datatype-datetime, json: datatype-json, range: rangetypes, enum: datatype-enum, uuid: datatype-uuid)
- 생성 열: https://www.postgresql.org/docs/19/ddl-generated-columns.html , identity: https://www.postgresql.org/docs/19/ddl-identity-columns.html
- jsonb 인덱싱(jsonb_ops vs jsonb_path_ops): https://www.postgresql.org/docs/19/datatype-json.html#JSON-INDEXING , jsonpath: https://www.postgresql.org/docs/19/functions-json.html
- 콜레이션: https://www.postgresql.org/docs/19/collation.html , 연산자 클래스(text_pattern_ops): https://www.postgresql.org/docs/19/indexes-opclass.html
- ALTER TYPE(enum): https://www.postgresql.org/docs/19/sql-altertype.html , 시퀀스 함수: https://www.postgresql.org/docs/19/functions-sequence.html , UUID 함수: https://www.postgresql.org/docs/19/functions-uuid.html
- psycopg 3 타입 적응: https://www.psycopg.org/psycopg3/docs/basic/adapt.html
