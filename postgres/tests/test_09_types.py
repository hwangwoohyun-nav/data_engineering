"""notes/09-types.md 의 증거. 숫자/문자/시각/배열/jsonb/range/enum/도메인/identity/uuidv7/생성 열/NULL/콜레이션의 동작을 확인한다."""
import datetime as dt
import decimal
import uuid

import psycopg
import pytest
from psycopg.types.json import Jsonb
from psycopg.types.range import Range

from conftest import connect, q, q1, rows, run


@pytest.fixture(scope="module", autouse=True)
def setup(conn):
    run(conn, "CREATE EXTENSION btree_gist")
    run(conn, "SET timezone = 'UTC'")


def plan(conn, sql):
    return "\n".join(r[0] for r in q(conn, "EXPLAIN " + sql))


# ---- 숫자 ----

def test_numeric_vs_float_and_integer_division(conn):
    assert q(conn, "SELECT 0.1::float8 + 0.2::float8 = 0.3::float8, 0.1::numeric + 0.2::numeric = 0.3::numeric") == [(False, True)]
    assert q1(conn, "SELECT (0.1::float8 + 0.2::float8)::text") == "0.30000000000000004"
    assert q1(conn, "SELECT 1.005::numeric(5,2)") == decimal.Decimal("1.01")                     # numeric 은 반올림(half away from zero)
    assert q(conn, "SELECT pg_typeof(1.5)::text, pg_typeof(1.5e10)::text, pg_typeof(1.5::float8)::text") == [("numeric", "numeric", "double precision")]   # 소수/지수 리터럴은 모두 numeric (float 는 캐스트해야)
    assert q(conn, "SELECT 7 / 2, 7 / 2.0, 7 % 2, -7 / 2") == [(3, decimal.Decimal("3.5"), 1, -3)]      # 정수 나눗셈은 0 쪽으로 버림
    assert q1(conn, "SELECT pg_typeof(%s)::text", (decimal.Decimal("1.10"),)) == "numeric" and q1(conn, "SELECT %s::text", (decimal.Decimal("1.10"),)) == "1.10"   # scale 보존
    with pytest.raises(psycopg.errors.NumericValueOutOfRange):
        q1(conn, "SELECT 2147483647 + 1")                                                            # int4 overflow 는 오류 (wrap 하지 않는다)
    assert q1(conn, "SELECT 2147483647 + 1::bigint") == 2147483648
    assert q(conn, "SELECT pg_column_size(1::numeric), pg_column_size(123456789012345678901234567890::numeric), pg_column_size(1::float8)") == [(8, 22, 8)]   # numeric 은 가변(4B 헤더 + 2B 단위 자리), float8 은 고정 8B


def test_text_varchar_char(conn):
    assert q(conn, "SELECT 'a'::char(3) = 'a  '::char(3), length('a'::char(3)), octet_length('a'::char(3))") == [(True, 1, 3)]   # char(n) 은 공백 패딩, 비교/길이에선 무시
    assert q1(conn, "SELECT 'a'::char(3) || 'b'") == "ab"                                             # text 연산으로 가면 패딩이 사라진다
    assert q1(conn, "SELECT 'abcd'::varchar(3)") == "abc"                                              # 명시적 캐스트는 조용히 자른다
    run(conn, "CREATE TABLE t09_vc (v varchar(3))")
    with pytest.raises(psycopg.errors.StringDataRightTruncation) as e:
        run(conn, "INSERT INTO t09_vc VALUES ('abcd')")                                                 # 열에 넣을 때(대입 캐스트) 는 22001
    assert e.value.sqlstate == "22001"
    run(conn, "INSERT INTO t09_vc VALUES ('abc  ')")                                                     # 넘친 게 공백이면 잘라 준다
    assert q1(conn, "SELECT v FROM t09_vc") == "abc"
    assert q(conn, "SELECT length('한글'), octet_length('한글'), bit_length('한글')") == [(2, 6, 48)]   # 문자 수 vs 바이트 (UTF8)
    assert q1(conn, "SELECT 'Ab' ILIKE 'a%'") is True and q1(conn, "SELECT 'Ab' LIKE 'a%'") is False
    assert q1(conn, "SELECT '\\xDEAD'::bytea") == b"\xde\xad" and q1(conn, "SELECT %s::bytea", (b"\x00\x01",)) == b"\x00\x01"


# ---- 시각 ----

def test_timestamp_vs_timestamptz(conn):
    run(conn, "CREATE TABLE t09_ts (plain timestamp, tz timestamptz)")
    run(conn, "INSERT INTO t09_ts VALUES ('2024-06-01 12:00', '2024-06-01 12:00')")                    # 세션 TZ = UTC 로 해석
    run(conn, "SET timezone = 'Asia/Seoul'")
    assert q(conn, "SELECT plain::text, tz::text FROM t09_ts") == [("2024-06-01 12:00:00", "2024-06-01 21:00:00+09")]   # tz 는 UTC 로 저장돼 세션 TZ 로 표시, plain 은 그대로
    assert q1(conn, "SELECT plain FROM t09_ts") == dt.datetime(2024, 6, 1, 12, 0)
    v = q1(conn, "SELECT tz FROM t09_ts")
    assert v.tzinfo is not None and v.utcoffset() == dt.timedelta(hours=9) and v.astimezone(dt.timezone.utc).hour == 12   # psycopg: aware datetime
    run(conn, "INSERT INTO t09_ts VALUES ('2024-06-01 12:00', '2024-06-01 12:00')")                    # 이번엔 KST 로 해석
    assert q(conn, "SELECT tz AT TIME ZONE 'UTC' FROM t09_ts ORDER BY tz") == [(dt.datetime(2024, 6, 1, 3, 0),), (dt.datetime(2024, 6, 1, 12, 0),)]
    assert q1(conn, "SELECT '2024-06-01 12:00+00'::timestamptz = '2024-06-01 21:00+09'::timestamptz") is True   # 같은 순간
    assert q(conn, "SELECT pg_column_size(now()), pg_column_size(localtimestamp)") == [(8, 8)]        # 둘 다 8B (int64 마이크로초)
    run(conn, "SET timezone = 'UTC'")
    run(conn, "DROP TABLE t09_ts")


def test_now_is_transaction_time_and_interval_math(db, conn):
    c = connect(db, autocommit=False)
    t1 = q1(c, "SELECT now()")
    q1(c, "SELECT pg_sleep(0.2)")
    t2, clock = q(c, "SELECT now(), clock_timestamp()")[0]
    assert t1 == t2 and clock > t1 + dt.timedelta(milliseconds=150)                                    # now() = 트랜잭션 시작 시각 고정, clock_timestamp() 는 실제 시각
    c.rollback()
    c.close()
    assert q(conn, "SELECT ('2024-01-31'::date + interval '1 month')::date, ('2024-02-29'::date + interval '1 year')::date") == [(dt.date(2024, 2, 29), dt.date(2025, 2, 28))]   # 월말 보정
    assert q1(conn, "SELECT '2024-03-01'::date - '2024-02-01'::date") == 29                             # date - date = 일수(int)
    assert q1(conn, "SELECT justify_interval(interval '36 hours')::text") == "1 day 12:00:00"
    assert q1(conn, "SELECT date_trunc('month', '2024-06-17 10:00'::timestamp)") == dt.datetime(2024, 6, 1)
    assert q1(conn, "SELECT extract(epoch FROM '2024-01-01 00:00+00'::timestamptz)") == decimal.Decimal("1704067200.000000")
    run(conn, "SET timezone = 'America/New_York'")
    assert q1(conn, "SELECT ('2024-03-10 00:00'::timestamptz + interval '1 day')::text") == "2024-03-11 00:00:00-04"   # DST: 하루 더하면 23시간 지난 같은 벽시계 시각
    assert q1(conn, "SELECT ('2024-03-10 00:00'::timestamptz + interval '24 hours')::text") == "2024-03-11 01:00:00-04"
    run(conn, "SET timezone = 'UTC'")


# ---- 배열, jsonb, range ----

def test_arrays(conn):
    assert q(conn, "SELECT (ARRAY[10, 20, 30])[1], (ARRAY[10, 20, 30])[0], (ARRAY[10, 20, 30])[2:3], cardinality(ARRAY[10, 20, 30])") == [(10, None, [20, 30], 3)]   # 1-based, 범위 밖은 NULL
    assert q1(conn, "SELECT ARRAY[1, 2] @> ARRAY[2] AND ARRAY[1, 2] && ARRAY[2, 3] AND 2 = ANY(ARRAY[1, 2])") is True
    assert q(conn, "SELECT unnest(ARRAY['a', 'b']) ORDER BY 1") == [("a",), ("b",)]
    assert q1(conn, "SELECT array_agg(x ORDER BY x DESC) FROM unnest(ARRAY[3, 1, 2]) x") == [3, 2, 1]
    assert q1(conn, "SELECT %s::int[]", ([1, 2, 3],)) == [1, 2, 3] and q1(conn, "SELECT pg_typeof(%s)::text", ([1, 2],)) == "smallint[]"   # psycopg 는 작은 int 를 int2 로 보낸다
    assert q1(conn, "SELECT ARRAY[[1, 2], [3, 4]]") == [[1, 2], [3, 4]] and q1(conn, "SELECT array_dims(ARRAY[[1, 2], [3, 4]])") == "[1:2][1:2]"
    with pytest.raises(psycopg.errors.ArraySubscriptError):
        q1(conn, "SELECT ARRAY[[1, 2], [3]]")                                                          # 다차원은 직사각형이어야


def test_jsonb_normalization_operators_and_path(conn):
    assert q1(conn, """SELECT '{"b": 1, "a": {"y": 2, "x": 1}, "a": 3, "bb": 4}'::jsonb::text""") == '{"a": 3, "b": 1, "bb": 4}'   # 키 정렬(길이 → 바이트), 중복은 마지막이 이긴다
    assert q1(conn, """SELECT '{"b": 1, "a": 2}'::json::text""") == '{"b": 1, "a": 2}'                  # json 은 원문 보존
    assert q(conn, """SELECT d -> 'a', d ->> 'a', d #>> '{n, 0}', d -> 'zzz', jsonb_typeof(d -> 'n') FROM (SELECT '{"a": 1, "n": [10, 20]}'::jsonb d) s""") == [(1, "1", "10", None, "array")]   # -> 는 jsonb, ->> 는 text
    assert q1(conn, """SELECT '{"a": 1, "b": {"c": 2}}'::jsonb @> '{"b": {"c": 2}}'""") is True
    assert q1(conn, """SELECT '{"a": 1}'::jsonb ? 'a'""") is True
    assert q1(conn, """SELECT jsonb_path_query_array('{"items": [{"p": 5}, {"p": 15}]}', '$.items[*] ? (@.p > 10).p')""") == [15]   # jsonpath
    assert q1(conn, """SELECT '{"items": [{"p": 5}]}'::jsonb @? '$.items[*] ? (@.p > 3)'""") is True
    assert q1(conn, """SELECT ('{"a": 1}'::jsonb || '{"b": 2}'::jsonb) - 'a'""") == {"b": 2}
    assert q1(conn, """SELECT '{"a": 1}'::jsonb || '{"b": 2}'::jsonb - 'a'""") == {"a": 1, "b": 2}      # - 가 || 보다 먼저 묶인다 (괄호 필수)
    assert q1(conn, """SELECT jsonb_set('{"a": {"b": 1}}', '{a,b}', '9')""") == {"a": {"b": 9}}
    assert q1(conn, "SELECT %s -> 'k'", (Jsonb({"k": [1, 2]}),)) == [1, 2]                              # psycopg: Jsonb() 로 감싸 보낸다
    run(conn, "CREATE TABLE t09_doc (d jsonb)")
    run(conn, """INSERT INTO t09_doc SELECT jsonb_build_object('id', i, 'tags', ARRAY['t' || (i % 5)], 'meta', jsonb_build_object('k', i % 3)) FROM generate_series(1, 20000) i""")
    run(conn, "CREATE INDEX t09_doc_gin ON t09_doc USING gin (d)")
    run(conn, "CREATE INDEX t09_doc_gin_path ON t09_doc USING gin (d jsonb_path_ops)")
    run(conn, "ANALYZE t09_doc")
    assert q1(conn, "SELECT pg_relation_size('t09_doc_gin_path') < pg_relation_size('t09_doc_gin')")     # path_ops: 경로+값 해시만 → 작다
    run(conn, "SET enable_seqscan = off")
    assert "t09_doc_gin_path" in plan(conn, """SELECT * FROM t09_doc WHERE d @> '{"meta": {"k": 1}}'""")   # @> 는 둘 다 지원, 작은 쪽을 고른다
    p = plan(conn, """SELECT * FROM t09_doc WHERE d ? 'meta'""")
    assert "t09_doc_gin" in p and "gin_path" not in p                                                   # ? (키 존재) 는 기본 ops 만
    run(conn, "RESET enable_seqscan")


def test_range_multirange_and_exclusion_constraint(conn):
    assert q(conn, "SELECT int4range(1, 5)::text, int4range(1, 5, '[]')::text, int4range(1, 5) @> 5, int4range(1, 5) && int4range(4, 9), isempty(int4range(3, 3))") == [("[1,5)", "[1,6)", False, True, True)]   # 이산형은 [) 로 정규화
    assert q1(conn, "SELECT (int4multirange(int4range(1, 3), int4range(5, 8)) - int4multirange(int4range(2, 6)))::text") == "{[1,2),[6,8)}"   # multirange - multirange 만 있다 (multirange - range 연산자는 없다)
    r = q1(conn, "SELECT tstzrange('2024-01-01 00:00+00', '2024-01-02 00:00+00')")
    assert isinstance(r, Range) and r.lower_inc and not r.upper_inc
    run(conn, "CREATE TABLE booking (room int, during tstzrange, EXCLUDE USING gist (room WITH =, during WITH &&))")   # btree_gist 로 = 와 && 를 한 인덱스에
    run(conn, "INSERT INTO booking VALUES (1, '[2024-01-01 10:00+00, 2024-01-01 12:00+00)')")
    run(conn, "INSERT INTO booking VALUES (1, '[2024-01-01 12:00+00, 2024-01-01 13:00+00)')")           # 경계가 맞닿는 건 겹침이 아니다
    with pytest.raises(psycopg.errors.ExclusionViolation) as e:
        run(conn, "INSERT INTO booking VALUES (1, '[2024-01-01 11:00+00, 2024-01-01 11:30+00)')")
    assert e.value.sqlstate == "23P01"
    run(conn, "INSERT INTO booking VALUES (2, '[2024-01-01 11:00+00, 2024-01-01 11:30+00)')")           # 다른 방은 OK


# ---- enum, 도메인 ----

def test_enum_and_domain(conn):
    run(conn, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')")
    assert q(conn, "SELECT m FROM unnest(ARRAY['happy', 'sad', 'ok']::mood[]) m ORDER BY m") == [("sad",), ("ok",), ("happy",)]   # 정렬은 선언 순서
    assert q1(conn, "SELECT 'happy'::mood > 'sad'::mood") is True
    with pytest.raises(psycopg.errors.InvalidTextRepresentation):
        q1(conn, "SELECT 'angry'::mood")
    run(conn, "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'")                                              # 중간 삽입 가능 (enumsortorder 가 소수)
    assert q(conn, "SELECT enumlabel, enumsortorder FROM pg_enum WHERE enumtypid = 'mood'::regtype ORDER BY 2") == [("sad", 1.0), ("meh", 1.5), ("ok", 2.0), ("happy", 3.0)]
    c = connect(conn.info.dbname, autocommit=False)
    run(c, "ALTER TYPE mood ADD VALUE 'wow'")
    with pytest.raises(psycopg.errors.UnsafeNewEnumValueUsage):
        q1(c, "SELECT 'wow'::mood")                                                                      # 같은 트랜잭션 안에선 새 값을 못 쓴다 (55P04)
    c.rollback()
    c.close()
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="dropping an enum value is not implemented"):
        run(conn, "ALTER TYPE mood DROP VALUE 'meh'")                                                     # 문법은 파싱되지만 구현이 없다 (RENAME VALUE 만)
    run(conn, "CREATE DOMAIN positive_int AS int CHECK (VALUE > 0)")
    run(conn, "CREATE TABLE t09_dom (n positive_int)")
    with pytest.raises(psycopg.errors.CheckViolation) as e:
        run(conn, "INSERT INTO t09_dom VALUES (0)")
    assert "positive_int" in str(e.value)
    assert q1(conn, "SELECT pg_typeof(n)::text FROM (SELECT 1::positive_int n) s") == "positive_int"


# ---- identity / 시퀀스 / uuid / 생성 열 ----

def test_identity_sequence_consumption_and_override(db, conn):
    run(conn, "CREATE TABLE t09_id (id int GENERATED ALWAYS AS IDENTITY, v text)")
    run(conn, "INSERT INTO t09_id (v) VALUES ('a')")
    c = connect(db, autocommit=False)
    run(c, "INSERT INTO t09_id (v) VALUES ('rolled back')")
    c.rollback()
    c.close()                                                                                             # 2 를 소비하고 롤백
    run(conn, "INSERT INTO t09_id (v) VALUES ('b')")
    assert q(conn, "SELECT id, v FROM t09_id ORDER BY id") == [(1, "a"), (3, "b")]                        # 시퀀스는 트랜잭션 밖(롤백 불가) → 구멍
    with pytest.raises(psycopg.errors.GeneratedAlways) as e:
        run(conn, "INSERT INTO t09_id (id, v) VALUES (100, 'x')")
    assert e.value.sqlstate == "428C9"
    run(conn, "INSERT INTO t09_id (id, v) OVERRIDING SYSTEM VALUE VALUES (100, 'x')")                     # 명시적으로만
    run(conn, "INSERT INTO t09_id (v) VALUES ('c')")
    assert q1(conn, "SELECT id FROM t09_id WHERE v = 'c'") == 4                                           # 시퀀스는 100 을 모른다 → 나중에 충돌 (setval 로 맞춘다)
    seq = q1(conn, "SELECT pg_get_serial_sequence('t09_id', 'id')")
    assert seq == "public.t09_id_id_seq" and q1(conn, f"SELECT last_value FROM {seq}") == 4
    run(conn, f"SELECT setval('{seq}', (SELECT max(id) FROM t09_id))")
    assert q1(conn, f"SELECT nextval('{seq}')") == 101
    assert q(conn, "SELECT attidentity, attgenerated FROM pg_attribute WHERE attrelid = 't09_id'::regclass AND attname = 'id'") == [("a", "")]
    assert [r[0] for r in q(conn, "SELECT nextval('t09_id_id_seq') FROM generate_series(1, 3)")] == [102, 103, 104]   # 한 문장 안에서도 매 행 증가
    assert q1(conn, "SELECT currval('t09_id_id_seq')") == 104


def test_uuidv7_and_uuidv4(conn):
    ids = [r[0] for r in q(conn, "SELECT uuidv7() FROM generate_series(1, 50)")]
    assert all(isinstance(u, uuid.UUID) and u.version == 7 for u in ids) and ids == sorted(ids)           # 시간순 단조 (B-tree 친화)
    ts = q1(conn, "SELECT uuid_extract_timestamp(uuidv7())")
    assert abs((ts - q1(conn, "SELECT now()")).total_seconds()) < 1
    v4 = [r[0] for r in q(conn, "SELECT uuidv4() FROM generate_series(1, 50)")]
    assert all(u.version == 4 for u in v4) and v4 != sorted(v4)
    assert q1(conn, "SELECT uuid_extract_version(gen_random_uuid())") == 4                                # gen_random_uuid = uuidv4
    assert q1(conn, "SELECT pg_column_size(uuidv7())") == 16


def test_generated_columns_virtual_default_and_stored(conn):
    run(conn, "CREATE TABLE t09_gen (a int, b int, s int GENERATED ALWAYS AS (a + b) STORED, v int GENERATED ALWAYS AS (a * b))")
    run(conn, "INSERT INTO t09_gen (a, b) VALUES (2, 3)")
    assert q(conn, "SELECT s, v FROM t09_gen") == [(5, 6)]
    assert q(conn, "SELECT attname, attgenerated FROM pg_attribute WHERE attrelid = 't09_gen'::regclass AND attgenerated <> '' ORDER BY attnum") == [("s", "s"), ("v", "v")]   # 18+: 기본이 VIRTUAL
    run(conn, "CREATE EXTENSION pageinspect")
    run(conn, "CREATE TABLE t09_gen_s (a int, b int, s int GENERATED ALWAYS AS (a + b) STORED)")
    run(conn, "INSERT INTO t09_gen_s (a, b) VALUES (2, 3)")
    assert q1(conn, "SELECT lp_len FROM heap_page_items(get_raw_page('t09_gen', 0))") == q1(conn, "SELECT lp_len FROM heap_page_items(get_raw_page('t09_gen_s', 0))") == 36   # 디스크의 튜플엔 a, b, s 만 (virtual 은 읽을 때 계산)
    assert q1(conn, "SELECT pg_column_size(t.*) FROM t09_gen t") == 40                                   # 행 값으로 꺼내면 그때 계산돼 들어간다
    run(conn, "CREATE INDEX ON t09_gen (s)")
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="virtual generated column"):
        run(conn, "CREATE INDEX ON t09_gen (v)")                                                          # 19.0: virtual 열엔 인덱스 불가
    with pytest.raises(psycopg.errors.GeneratedAlways):
        run(conn, "UPDATE t09_gen SET s = 1")
    run(conn, "UPDATE t09_gen SET a = 10")
    assert q(conn, "SELECT s, v FROM t09_gen") == [(13, 30)]


# ---- NULL, 콜레이션 ----

def test_null_semantics(conn):
    assert q(conn, "SELECT NULL = NULL, NULL IS NULL, NULL IS DISTINCT FROM NULL, 1 IS DISTINCT FROM NULL, NULL::int + 1") == [(None, True, False, True, None)]
    assert q(conn, "SELECT count(*), count(x), sum(x), avg(x), coalesce(max(x), -1) FROM (VALUES (1), (NULL), (3)) v(x)") == [(3, 2, 4, decimal.Decimal(2), 3)]   # 집계는 NULL 을 건너뛴다
    assert q1(conn, "SELECT 1 IN (1, NULL)") is True and q1(conn, "SELECT 2 IN (1, NULL)") is None and q1(conn, "SELECT 2 NOT IN (1, NULL)") is None   # NOT IN + NULL 함정
    assert q(conn, "SELECT x FROM (VALUES (2), (NULL), (1)) v(x) ORDER BY x") == [(1,), (2,), (None,)] and q(conn, "SELECT x FROM (VALUES (2), (NULL), (1)) v(x) ORDER BY x NULLS FIRST") == [(None,), (1,), (2,)]   # 기본: ASC 는 NULL 마지막
    run(conn, "CREATE TABLE t09_u (k int UNIQUE)")
    run(conn, "INSERT INTO t09_u VALUES (NULL), (NULL)")                                                   # UNIQUE 는 NULL 끼리 구분 (중복 허용)
    assert q1(conn, "SELECT count(*) FROM t09_u") == 2
    run(conn, "CREATE TABLE t09_und (k int UNIQUE NULLS NOT DISTINCT)")
    run(conn, "INSERT INTO t09_und VALUES (NULL)")
    with pytest.raises(psycopg.errors.UniqueViolation):
        run(conn, "INSERT INTO t09_und VALUES (NULL)")                                                     # 15+: NULL 도 하나만
    assert q1(conn, "SELECT %s::text IS NULL", (None,)) is True and q1(conn, "SELECT concat('a', NULL, 'b')") == "ab" and q1(conn, "SELECT 'a' || NULL") is None


def test_collation_affects_order_and_like_index(conn):
    assert q(conn, "SELECT datcollate, datlocprovider FROM pg_database WHERE datname = current_database()") == [("en_US.utf8", "c")]   # 공식 이미지 기본: libc en_US.utf8
    words = "('b'), ('B'), ('a'), ('A'), ('가'), ('_x'), ('1')"
    def order(collate=""):
        return [r[0] for r in q(conn, f"SELECT w FROM (VALUES {words}) v(w) ORDER BY w{collate}")]
    assert order() == ["가", "1", "a", "A", "b", "B", "_x"]                                                # glibc en_US: 대소문자 섞어 사전순, 기호(_) 는 1차 비교에서 무시돼 'x' 로 정렬, 한글이 앞
    assert order(' COLLATE "C"') == ["1", "A", "B", "_x", "a", "b", "가"]                                    # C: 바이트 순 (숫자 < 대문자 < _ < 소문자 < 한글)
    assert order(' COLLATE "en-x-icu"') == ["_x", "1", "a", "A", "b", "B", "가"]                             # ICU: 기호 < 숫자 < 라틴 < 한글
    assert order(' COLLATE "ko-x-icu"') == ["_x", "1", "가", "a", "A", "b", "B"]                             # ICU 한국어: 한글이 라틴보다 앞
    run(conn, "CREATE TABLE t09_col (s text)")
    run(conn, "INSERT INTO t09_col SELECT 'name' || i FROM generate_series(1, 20000) i")
    run(conn, "CREATE INDEX t09_col_s ON t09_col (s)")
    run(conn, "ANALYZE t09_col")
    run(conn, "SET enable_seqscan = off")
    p = plan(conn, "SELECT * FROM t09_col WHERE s LIKE 'name1%'")
    assert "Index Cond" not in p and "rows=20000" in p                                                     # en_US 콜레이션 인덱스로는 LIKE 접두사를 Index Cond 로 못 쓴다 (인덱스 전체 + Filter)
    run(conn, "CREATE INDEX t09_col_s_pat ON t09_col (s text_pattern_ops)")
    p = plan(conn, "SELECT * FROM t09_col WHERE s LIKE 'name1%'")
    assert "t09_col_s_pat" in p and "Index Cond: ((s ~>=~ 'name1'::text) AND (s ~<~ 'name2'::text))" in p   # text_pattern_ops(= C 순서) 면 범위 조건으로
    run(conn, "RESET enable_seqscan")
