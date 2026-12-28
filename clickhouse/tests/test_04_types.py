"""notes/04-types.md 의 증거. 숫자 오버플로/변환, 날짜·타임존, Enum, Nullable 의 비용과 의미, LowCardinality, 열 기본값 종류를 확인한다."""
import datetime as dt
from decimal import Decimal
import zoneinfo

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, parts, q, q1, rows


def test_integer_promotion_and_wraparound(ch):
    assert q(ch, "SELECT toUInt8(255) + toUInt8(1) AS s, toTypeName(s), toInt8(127) + 1 AS t, toTypeName(t)") == [(256, "UInt16", 128, "Int16")]   # 연산 결과는 넓은 타입
    assert q(ch, "SELECT toUInt8(300), CAST(300, 'UInt8'), 300::UInt8") == [(44, 44, 44)]                                                   # 변환은 모듈로(wrap)
    with pytest.raises(DatabaseError) as e:
        q(ch, "SELECT accurateCast(300, 'UInt8')")
    assert "Code: 70" in str(e.value)                                                                                                          # 정확한 변환을 원하면 accurateCast
    assert q(ch, "SELECT toUInt8OrNull('300'), toUInt8OrZero('abc'), toUInt8OrDefault('x', 7)") == [(None, 0, 7)]
    cmd(ch, "CREATE TABLE u8 (x UInt8) ORDER BY tuple()")
    cmd(ch, "INSERT INTO u8 VALUES (300), (-1)")
    cmd(ch, "INSERT INTO u8 SELECT 300")
    assert sorted(r[0] for r in q(ch, "SELECT x FROM u8")) == [44, 44, 255]                                                                   # INSERT 도 오류 없이 wrap 한다


def test_division_and_floats(ch):
    assert q(ch, "SELECT 1 / 2, toTypeName(1 / 2), intDiv(7, 2), 7 % 3, 1 / 0, -1 / 0") == [(0.5, "Float64", 3, 1, float("inf"), float("-inf"))]   # `/` 는 항상 Float64, 0 나누기는 inf
    for sql in ["SELECT intDiv(1, 0)", "SELECT 7 % 0"]:
        with pytest.raises(DatabaseError) as e:
            q(ch, sql)
        assert "Code: 153" in str(e.value)                                                                                                    # 정수 나눗셈만 오류
    assert q(ch, "SELECT 0.1 + 0.2, toTypeName(1.0), round(2.5), round(3.5)") == [(0.30000000000000004, "Float64", 2.0, 4.0)]                # 은행가 반올림


def test_decimal_arithmetic_keeps_scale(ch):
    assert q(ch, "SELECT toDecimal64(1.1, 2) * 3 AS d, toTypeName(d), toDecimal32(1.1, 2) + toDecimal32(2.22, 3) AS e, toTypeName(e), toDecimal64(10, 2) / toDecimal64(3, 2) AS f") == \
        [(Decimal("3.30"), "Decimal(18, 2)", Decimal("3.320"), "Decimal(9, 3)", Decimal("3.33"))]                                           # 결과 scale 은 큰 쪽, 나눗셈은 잘림


def test_strings_are_bytes(ch):
    assert q(ch, "SELECT length('한글'), lengthUTF8('한글'), toFixedString('ab', 3) AS f, length(f), hex(f)") == [(6, 2, b"ab\x00", 3, "616200")]   # String 은 바이트열, FixedString 은 \0 패딩
    with pytest.raises(DatabaseError) as e:
        q(ch, "SELECT toFixedString('abcd', 3)")
    assert "Code: 131" in str(e.value)


def test_datetime_is_utc_seconds_with_display_timezone(ch):
    cmd(ch, "CREATE TABLE d (u DateTime, s DateTime('Asia/Seoul'), d Date, d32 Date32, m DateTime64(3, 'UTC')) ORDER BY tuple()")
    cmd(ch, "INSERT INTO d VALUES ('2024-01-01 00:00:00', '2024-01-01 00:00:00', '2200-01-01', '2200-01-01', '2024-01-01 00:00:00.1234')")
    r = rows(ch, "SELECT u, s, toUnixTimestamp(u) AS tu, toUnixTimestamp(s) AS ts, d, d32, m, toTimeZone(u, 'Asia/Seoul') AS seoul FROM d")[0]
    assert r["tu"] == 1704067200 and r["ts"] == 1704034800                       # 같은 문자열이라도 열 타임존으로 해석돼 9시간 차이의 epoch 가 저장된다
    assert r["u"] == dt.datetime(2024, 1, 1, 0, 0) and r["s"].tzinfo == zoneinfo.ZoneInfo("Asia/Seoul")   # 타임존 있는 열만 tz-aware 로 온다
    assert r["seoul"] == dt.datetime(2024, 1, 1, 9, 0, tzinfo=zoneinfo.ZoneInfo("Asia/Seoul"))
    assert r["d"] == dt.date(2149, 6, 6) and r["d32"] == dt.date(2200, 1, 1)      # Date 는 1970~2149 로 포화(오류 없음), Date32 는 넓다
    assert r["m"] == dt.datetime(2024, 1, 1, 0, 0, 0, 123000)                      # DateTime64(3) 은 ms 까지만
    assert q1(ch, "SELECT toDateTime('2200-01-01 00:00:00')") == dt.datetime(2106, 2, 7, 6, 28, 15)   # DateTime 은 UInt32 초: 2106 에서 포화
    assert q1(ch, "SELECT toDate('1950-01-01')") == dt.date(1970, 1, 1)
    assert q1(ch, "SELECT u FROM d", session_timezone="Asia/Seoul") == dt.datetime(2024, 1, 1, 9, 0, tzinfo=zoneinfo.ZoneInfo("Asia/Seoul"))   # 세션 타임존은 표시만 바꾼다


def test_enum_is_int8_with_names(ch):
    cmd(ch, "CREATE TABLE en (e Enum8('a' = 1, 'b' = 2)) ORDER BY tuple()")
    cmd(ch, "INSERT INTO en VALUES ('b'), (1)")                                     # 이름으로도 숫자로도 넣는다
    assert q(ch, "SELECT e, CAST(e, 'Int8'), e = 'b' FROM en ORDER BY e") == [("a", 1, 0), ("b", 2, 1)]
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO en VALUES ('c')")
    assert "Code: 691" in str(e.value) and "Unknown element 'c'" in str(e.value)


def test_literal_and_container_types(ch):
    assert q(ch, "SELECT toTypeName(true), toTypeName(1 = 1), toTypeName([]), toTypeName(NULL), toTypeName(generateUUIDv4())") == [("Bool", "UInt8", "Array(Nothing)", "Nullable(Nothing)", "UUID")]
    assert q(ch, "SELECT toTypeName([1, 2]), toTypeName([1, -1]), toTypeName([1, NULL]), toTypeName((1, 'a')), toTypeName(map('k', 1)), toTypeName([1, 'a'])") == \
        [("Array(UInt8)", "Array(Int16)", "Array(Nullable(UInt8))", "Tuple(UInt8, String)", "Map(String, UInt8)", "Array(Variant(String, UInt8))")]   # 섞인 배열은 Variant 가 된다


def test_nullable_semantics_and_cost(ch, db):
    cmd(ch, "CREATE TABLE n (id UInt32, a UInt32, b Nullable(UInt32), s String, ns Nullable(String)) ORDER BY id SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, "INSERT INTO n (id) VALUES (1)")
    cmd(ch, "INSERT INTO n VALUES (2, 5, 5, 'x', 'x'), (3, 0, NULL, '', NULL)")
    assert q(ch, "SELECT * FROM n ORDER BY id") == [(1, 0, None, "", None), (2, 5, 5, "x", "x"), (3, 0, None, "", None)]   # 빠진 열은 NULL 이 아니라 타입 기본값(0, '')
    assert q(ch, "SELECT count(), count(a), count(b), sum(b), avg(b), uniq(b) FROM n") == [(3, 3, 1, 5, 5.0, 1)]             # 집계는 NULL 을 건너뛴다
    assert q(ch, "SELECT NULL = NULL, NULL IS NULL, toTypeName(1 = NULL), 1 + NULL") == [(None, 1, "Nullable(Nothing)", None)]   # 3치 논리
    assert q(ch, "SELECT b FROM n ORDER BY b") == [(5,), (None,), (None,)]                                                   # NULL 은 기본 마지막
    assert q(ch, "SELECT id FROM n WHERE b") == [(2,)]                                                                      # WHERE 의 NULL 은 거짓
    files = docker_exec("ls", parts(ch, db, "n")[0]["path"]).stdout.split()
    assert {"b.null.bin", "ns.null.bin"} <= set(files) and "a.null.bin" not in files                                        # Nullable 열마다 NULL 마스크 파일이 하나 더
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "CREATE TABLE nk (k Nullable(UInt32)) ORDER BY k")
    assert "Code: 44" in str(e.value) and "allow_nullable_key" in str(e.value)                            # 정렬 키엔 못 쓴다 (allow_nullable_key)


def test_lowcardinality_dictionary_encoding(ch, db):
    cmd(ch, "CREATE TABLE lc (id UInt32, s String, l LowCardinality(String)) ORDER BY id SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, "INSERT INTO lc SELECT number, ['seoul', 'busan', 'daegu', 'incheon'][number % 4 + 1], ['seoul', 'busan', 'daegu', 'incheon'][number % 4 + 1] FROM numbers(1000000)", max_insert_threads=1)
    cmd(ch, "OPTIMIZE TABLE lc FINAL")
    size = {r["name"]: r for r in rows(ch, "SELECT name, data_compressed_bytes, data_uncompressed_bytes FROM system.columns WHERE database = {db:String} AND table = 'lc'", {"db": db})}
    assert size["s"]["data_uncompressed_bytes"] == 13500000 and size["l"]["data_uncompressed_bytes"] < 1100000    # 값 대신 사전 인덱스(1바이트) 를 저장
    assert size["l"]["data_compressed_bytes"] * 5 < size["s"]["data_compressed_bytes"]                              # 압축 뒤에도 수 배 작다
    files = docker_exec("ls", parts(ch, db, "lc")[0]["path"]).stdout.split()
    assert "l.dict.bin" in files and "s.dict.bin" not in files                                                      # 사전은 별도 스트림
    assert q(ch, "SELECT toTypeName(upper(l)), toTypeName(length(l)) FROM lc LIMIT 1") == [("LowCardinality(String)", "LowCardinality(UInt64)")]   # 함수도 사전 위에서 계산
    assert q(ch, "SELECT uniq(l), uniqExact(s) FROM lc") == [(4, 4)]


def test_column_default_kinds(ch, db):
    cmd(ch, """CREATE TABLE cols (id UInt32, created DateTime DEFAULT now(), day Date MATERIALIZED toDate(created), twice UInt64 ALIAS id * 2,
                                  raw String EPHEMERAL, parsed UInt32 DEFAULT toUInt32OrZero(raw)) ORDER BY id SETTINGS min_bytes_for_wide_part = 0""")
    cmd(ch, "INSERT INTO cols (id, raw) VALUES (1, '42')")
    cmd(ch, "INSERT INTO cols (id) VALUES (2)")
    assert [r[0] for r in q(ch, "DESCRIBE cols")] == ["id", "created", "day", "twice", "raw", "parsed"]
    assert q(ch, "SELECT id, parsed FROM cols ORDER BY id") == [(1, 42), (2, 0)]
    star = rows(ch, "SELECT * FROM cols ORDER BY id")[0]
    assert set(star) == {"id", "created", "parsed"}                                   # SELECT * 에는 DEFAULT 열만. MATERIALIZED/ALIAS/EPHEMERAL 은 이름을 불러야 나온다
    assert q(ch, "SELECT day = toDate(created), twice FROM cols ORDER BY id") == [(1, 2), (1, 4)]
    stored = sorted({f.split(".")[0] for f in docker_exec("ls", parts(ch, db, "cols")[0]["path"]).stdout.split() if f.endswith(".bin")})
    assert stored == ["created", "day", "id", "parsed"]                                # ALIAS(계산) 와 EPHEMERAL(입력 전용) 은 디스크에 없다
    kinds = dict(q(ch, "SELECT name, default_kind FROM system.columns WHERE database = {db:String} AND table = 'cols'", {"db": db}))
    assert kinds == {"id": "", "created": "DEFAULT", "day": "MATERIALIZED", "twice": "ALIAS", "raw": "EPHEMERAL", "parsed": "DEFAULT"}
