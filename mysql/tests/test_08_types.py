"""notes/08-types.md 의 증거. 정수/UNSIGNED/표시 폭, DECIMAL vs FLOAT, utf8mb4 와 콜레이션(ai_ci/bin/as_cs, NO PAD), VARCHAR 길이와 행 크기,
strict sql_mode 의 오류 vs 경고, 암시적 형 변환, DATETIME vs TIMESTAMP 와 time_zone, 소수초 반올림, JSON, 생성 열, CHECK, ENUM/SET,
UUID_TO_BIN swap, VECTOR, AUTO_INCREMENT(롤백 소비, 영속화)."""
import subprocess
from array import array
from decimal import Decimal

import pytest
from mysql.connector import errors

from conftest import CONTAINER, connect, q, q1, rows, run, var, wait_server


def warnings_of(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    if cur.description:
        cur.fetchall()
    w = q(conn, "SHOW WARNINGS")
    cur.close()
    return w


def test_server_defaults(conn):
    assert (var(conn, "character_set_server"), var(conn, "collation_server")) == ("utf8mb4", "utf8mb4_0900_ai_ci")
    assert var(conn, "time_zone") == "SYSTEM" and var(conn, "system_time_zone", "GLOBAL") == "KST"                                 # 컨테이너 TZ=Asia/Seoul
    assert "STRICT_TRANS_TABLES" in var(conn, "sql_mode") and "NO_ZERO_DATE" in var(conn, "sql_mode")


def test_integers_unsigned_and_display_width(conn):
    w = warnings_of(conn, "CREATE TABLE ints (a INT, b INT(5), c INT UNSIGNED, d TINYINT(1), e INT ZEROFILL, f BIGINT UNSIGNED)")
    assert [x[1] for x in w] == [1681, 1681, 1681]                                                                        # 표시 폭/ZEROFILL deprecated
    ddl = q(conn, "SHOW CREATE TABLE ints")[0][1]
    assert "`b` int DEFAULT NULL" in ddl and "`d` tinyint(1) DEFAULT NULL" in ddl                                         # (5) 는 버려지고 tinyint(1)(BOOLEAN) 만 남는다
    with pytest.raises(errors.DataError, match="1264.*Out of range value for column 'a'"):
        run(conn, "INSERT INTO ints (a) VALUES (2147483648)")
    with pytest.raises(errors.DataError, match="1264"):
        run(conn, "INSERT INTO ints (c) VALUES (-1)")
    with pytest.raises(errors.DataError, match="1690.*BIGINT UNSIGNED value is out of range"):
        q(conn, "SELECT CAST(1 AS UNSIGNED) - 2")                                                                        # UNSIGNED 뺄셈은 음수가 못 된다
    assert q(conn, "SELECT CAST(1 AS SIGNED) - 2, TRUE + TRUE, 18446744073709551615") == [(-1, 2, 18446744073709551615)]
    assert q1(conn, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ints' AND COLUMN_NAME = 'd'") == "tinyint(1)"


def test_decimal_is_exact_float_is_not(conn):
    run(conn, "CREATE TABLE nums (d DECIMAL(10, 2), f FLOAT, dd DOUBLE)")
    run(conn, "INSERT INTO nums VALUES (0.1, 0.1, 0.1), (0.2, 0.2, 0.2)")
    assert q(conn, "SELECT sum(d) = 0.3, sum(f) = 0.3, sum(dd) = 0.3, sum(dd) FROM nums") == [(1, 0, 0, 0.30000000000000004)]
    assert q(conn, "SELECT 0.1 + 0.2 = 0.3, 0.1e0 + 0.2e0 = 0.3e0, 1/3, 1.0/3") == [(1, 0, Decimal("0.3333"), Decimal("0.33333"))]   # 리터럴 0.1 은 DECIMAL, 나눗셈은 소수 4자리 추가
    assert warnings_of(conn, "INSERT INTO nums (d) VALUES (1.005)")[0][1] == 1265                                       # 반올림은 Note 로 통과
    assert q1(conn, "SELECT d FROM nums WHERE d > 1") == Decimal("1.01")
    with pytest.raises(errors.DataError, match="1264"):
        run(conn, "INSERT INTO nums (d) VALUES (123456789.00)")                                                           # 정수부 8 자리 초과는 오류


def test_collation_decides_equality_grouping_and_sorting(conn):
    run(conn, "CREATE TABLE s (v VARCHAR(10), b VARCHAR(10) COLLATE utf8mb4_bin, cs VARCHAR(10) COLLATE utf8mb4_0900_as_cs, c CHAR(3))")
    run(conn, "INSERT INTO s VALUES ('a', 'a', 'a', 'ab'), ('A', 'A', 'A', 'ab '), ('á', 'á', 'á', 'a'), ('한', '한', '한', '한글')")
    assert [q1(conn, f"SELECT count(*) FROM s WHERE {col} = 'a'") for col in ("v", "b", "cs")] == [3, 1, 1]              # ai_ci: a = A = á
    g = q(conn, "SELECT v, count(*) FROM s GROUP BY v ORDER BY v")
    assert [(r[0] in ("a", "A", "á"), r[1]) for r in g] == [(True, 3), (False, 1)]                                        # GROUP BY 도 같은 값으로 묶는다 (대표값은 첫 행)
    assert q1(conn, "SELECT group_concat(b ORDER BY b) FROM s") == "A,a,á,한"                                             # bin 은 코드포인트 순
    assert q1(conn, "SELECT group_concat(cs ORDER BY cs) FROM s") == "a,A,á,한"                                            # as_cs 는 소문자 먼저
    run(conn, "CREATE TABLE uq (v VARCHAR(10) UNIQUE)")
    with pytest.raises(errors.IntegrityError, match="1062.*Duplicate entry 'ABC'"):
        run(conn, "INSERT INTO uq VALUES ('abc'), ('ABC')")                                                               # 유니크도 콜레이션 기준
    assert q(conn, "SELECT c, length(c), char_length(c) FROM s WHERE c LIKE 'ab%'") == [("ab", 2, 2), ("ab", 2, 2)]        # CHAR 는 뒤 공백을 버린다
    assert q(conn, "SELECT 'ab' = 'ab   ', 'ab' LIKE 'ab   '") == [(0, 0)]                                                # 0900 콜레이션은 NO PAD
    pad = dict(q(conn, "SELECT COLLATION_NAME, PAD_ATTRIBUTE FROM information_schema.COLLATIONS WHERE COLLATION_NAME IN ('utf8mb4_0900_ai_ci', 'utf8mb4_general_ci', 'utf8mb4_bin')"))
    assert pad == {"utf8mb4_0900_ai_ci": "NO PAD", "utf8mb4_general_ci": "PAD SPACE", "utf8mb4_bin": "PAD SPACE"}
    assert q(conn, "SELECT 'ab' = _utf8mb4'ab ' COLLATE utf8mb4_general_ci") == [(1,)]
    assert q(conn, "SELECT length('한글'), char_length('한글'), length('😀'), char_length('😀')") == [(6, 2, 4, 1)]         # utf8mb4: 한글 3 바이트, 이모지 4 바이트


def test_varchar_limits_and_strict_mode(conn):
    with pytest.raises(errors.ProgrammingError, match="1074.*max = 16383"):
        run(conn, "CREATE TABLE vlim (a VARCHAR(16384))")                                                                 # VARCHAR(n) 의 n 은 문자 수, utf8mb4 는 16383 까지
    run(conn, "CREATE TABLE vlim (a VARCHAR(16383))")
    with pytest.raises(errors.ProgrammingError, match="1118.*Row size too large.*65535"):
        run(conn, "CREATE TABLE vlim2 (a VARCHAR(16383), b VARCHAR(10))")                                                 # 행 전체 65535 바이트 (TEXT/BLOB 은 별도)
    run(conn, "CREATE TABLE vlim3 (a VARCHAR(16000), b TEXT, c MEDIUMTEXT, d LONGTEXT)")
    run(conn, "CREATE TABLE tr (v VARCHAR(10), n INT, d DECIMAL(5, 2))")
    with pytest.raises(errors.DataError, match="1406.*Data too long for column 'v'"):
        run(conn, "INSERT INTO tr (v) VALUES ('12345678901')")
    with pytest.raises(errors.DatabaseError, match="1366.*Incorrect integer value: 'abc'"):
        run(conn, "INSERT INTO tr (n) VALUES ('abc')")
    run(conn, "SET SESSION sql_mode = ''")                                                                                # 비 strict: 잘라 넣고 경고만
    try:
        assert warnings_of(conn, "INSERT INTO tr (v) VALUES ('12345678901')") == [("Warning", 1265, "Data truncated for column 'v' at row 1")]
        assert warnings_of(conn, "INSERT INTO tr (n) VALUES (99999999999)") == [("Warning", 1264, "Out of range value for column 'n' at row 1")]
        assert warnings_of(conn, "INSERT INTO tr (n) VALUES ('abc')") == [("Warning", 1366, "Incorrect integer value: 'abc' for column 'n' at row 1")]
        assert q(conn, "SELECT v, n FROM tr ORDER BY v, n") == [(None, 0), (None, 2147483647), ("1234567890", None)]
    finally:
        run(conn, "SET SESSION sql_mode = DEFAULT")


def test_implicit_conversion_compares_as_double_and_disables_index(conn):
    run(conn, "CREATE TABLE conv (s VARCHAR(20), n INT, INDEX (s), INDEX (n))")
    run(conn, "INSERT INTO conv VALUES ('1', 1), ('1abc', 2), ('01', 3), ('1.0', 4), ('abc', 5), ('2', 6)")
    assert sorted(r[0] for r in q(conn, "SELECT s FROM conv WHERE s = 1")) == ["01", "1", "1.0", "1abc"]                   # 문자열을 숫자로 바꿔 비교
    assert rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM conv WHERE s = 1")[0]["type"] == "ALL"                   # 인덱스를 못 쓴다
    assert rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM conv WHERE s = '1'")[0]["type"] == "ref"
    assert rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM conv WHERE n = '1'")[0]["type"] == "ref"                 # 숫자 열 = 문자열 상수는 상수를 바꾼다 → 인덱스 OK
    assert [w[1] for w in warnings_of(conn, "SELECT s FROM conv WHERE s = 1")] == [1292, 1292]                           # 'abc', '1abc' 변환 경고
    assert q(conn, "SELECT 'abc' = 0, '1abc' = 1, '1abc' + 1, ' 1' = 1, 'a' > 1, NULL = NULL, NULL <=> NULL") == [(1, 1, 2.0, 1, 0, None, 1)]


def test_datetime_is_naive_timestamp_converts_with_session_time_zone(conn):
    run(conn, "CREATE TABLE tm (dt DATETIME(3), ts TIMESTAMP(3), d DATE, updated DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP)")
    run(conn, "SET time_zone = '+09:00'")
    run(conn, "INSERT INTO tm (dt, ts, d) VALUES ('2026-06-15 12:00:00.123', '2026-06-15 12:00:00.123', '2026-06-15')")
    assert q(conn, "SELECT dt, ts FROM tm")[0][0] == q(conn, "SELECT dt, ts FROM tm")[0][1]
    run(conn, "SET time_zone = '+00:00'")
    dt, ts = q(conn, "SELECT dt, ts FROM tm")[0]
    assert (dt.hour, ts.hour) == (12, 3)                                                                                   # DATETIME 은 그대로, TIMESTAMP 는 UTC 저장 → 세션 TZ 로 변환
    run(conn, "SET time_zone = 'Asia/Seoul'")                                                                            # 이름 있는 TZ (mysql.time_zone_name 적재됨)
    assert q1(conn, "SELECT count(*) FROM mysql.time_zone_name") > 1000
    assert q1(conn, "SELECT CONVERT_TZ('2026-06-15 12:00:00', 'Asia/Seoul', 'UTC')").hour == 3
    run(conn, "INSERT INTO tm (ts) VALUES ('2038-01-19 03:14:08')")                                                       # KST 로는 범위 안 (UTC 18:14)
    run(conn, "SET time_zone = '+00:00'")
    with pytest.raises(errors.DataError, match="1292.*Incorrect datetime value: '2038-01-19 03:14:08'"):
        run(conn, "INSERT INTO tm (ts) VALUES ('2038-01-19 03:14:08')")                                                   # TIMESTAMP 는 32비트 범위 (2038 문제)
    run(conn, "INSERT INTO tm (ts) VALUES ('2038-01-19 03:14:07')")
    with pytest.raises(errors.DataError, match="1292"):
        run(conn, "INSERT INTO tm (ts) VALUES ('1969-12-31 23:59:59')")
    run(conn, "INSERT INTO tm (dt) VALUES ('9999-12-31 23:59:59')")                                                      # DATETIME 은 9999 년까지
    for bad in ("0000-00-00", "2026-02-30", "2026-02-00"):
        with pytest.raises(errors.DataError, match="1292.*Incorrect date value"):
            run(conn, f"INSERT INTO tm (d) VALUES ('{bad}')")                                                             # NO_ZERO_DATE/NO_ZERO_IN_DATE
    assert warnings_of(conn, "INSERT INTO tm (dt) VALUES ('2026-01-01 00:00:00.9999')") == []
    assert q1(conn, "SELECT dt FROM tm WHERE dt BETWEEN '2026-01-01' AND '2026-01-02'").second == 1                       # 소수초는 경고 없이 반올림 → 1초로
    assert q(conn, "SELECT EXTRA FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tm' AND COLUMN_NAME = 'updated'") == [("DEFAULT_GENERATED on update CURRENT_TIMESTAMP",)]
    assert q(conn, "SELECT '2026-01-31' + INTERVAL 1 MONTH, DATEDIFF('2026-03-01', '2026-02-01'), TIMESTAMPDIFF(MONTH, '2026-01-31', '2026-02-28'), DAYOFWEEK('2026-06-15')") == [("2026-02-28", 28, 0, 2)]
    assert str(q1(conn, "SELECT CAST('25:00:00' AS TIME)")) == "1 day, 1:00:00"                                            # TIME 은 시각이 아니라 경과 시간 (-838~838 시간)
    run(conn, "SET time_zone = SYSTEM")


def test_json_operators_normalization_and_generated_column_index(conn):
    run(conn, "CREATE TABLE js (id INT PRIMARY KEY AUTO_INCREMENT, doc JSON)")
    run(conn, 'INSERT INTO js (doc) VALUES (\'{"z": 1, "a": {"c": [10, 20, 30]}, "s": "hi", "n": null, "a2": 2, "a2": 3}\')')
    assert q1(conn, "SELECT doc FROM js") == '{"a": {"c": [10, 20, 30]}, "n": null, "s": "hi", "z": 1, "a2": 3}'            # 정규화: 키 정렬(길이, 사전순), 중복 키는 마지막 값
    assert q(conn, "SELECT doc->'$.s', doc->>'$.s', doc->'$.a.c[1]', doc->'$.missing', JSON_TYPE(doc->'$.n'), doc->'$.n' IS NULL FROM js") == [('"hi"', "hi", "20", None, "NULL", 0)]   # -> 는 JSON, ->> 는 문자열; JSON null ≠ SQL NULL
    assert q(conn, "SELECT jt.* FROM js, JSON_TABLE(doc, '$.a.c[*]' COLUMNS (i FOR ORDINALITY, v INT PATH '$')) jt") == [(1, 10), (2, 20), (3, 30)]
    with pytest.raises(errors.DataError, match="3140.*Invalid JSON text"):
        run(conn, "INSERT INTO js (doc) VALUES ('{bad')")
    run(conn, "UPDATE js SET doc = JSON_SET(doc, '$.z', 2, '$.new', 'x')")
    assert q(conn, "SELECT doc->'$.z', doc->>'$.new', JSON_STORAGE_SIZE(doc) > length(CAST(doc AS CHAR)) FROM js") == [("2", "x", 1)]   # 바이너리 포맷은 텍스트보다 크다
    run(conn, "ALTER TABLE js ADD COLUMN z INT AS (doc->'$.z') STORED, ADD INDEX (z)")
    assert rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM js WHERE z = 2")[0]["key"] == "z"                        # JSON 값 인덱스는 생성 열로
    assert q(conn, "SELECT id FROM js WHERE z = 2") == [(1,)]


def test_generated_columns_and_check_constraints(conn, db):
    run(conn, "CREATE TABLE gen (price DECIMAL(10, 2), qty INT, total DECIMAL(12, 2) AS (price * qty) STORED, total_v DECIMAL(12, 2) AS (price * qty) VIRTUAL, INDEX (total_v))")
    run(conn, "INSERT INTO gen (price, qty) VALUES (1.5, 4)")
    with pytest.raises(errors.DatabaseError, match="3105.*value specified for generated column 'total'.*is not allowed"):
        run(conn, "INSERT INTO gen (price, qty, total) VALUES (1, 1, 99)")
    assert q(conn, "SELECT total, total_v FROM gen") == [(Decimal("6.00"), Decimal("6.00"))]
    cols = {r[0]: r[1] for r in q(conn, "SELECT c.NAME, c.POS FROM information_schema.INNODB_COLUMNS c JOIN information_schema.INNODB_TABLES t ON t.TABLE_ID = c.TABLE_ID WHERE t.NAME = %s", (f"{db}/gen",))}
    assert cols["total"] == 2 and cols["total_v"] > 65535                                                                # STORED 는 진짜 열, VIRTUAL 은 저장 안 함 (POS 가 특수)
    assert rows(conn, "EXPLAIN FORMAT=TRADITIONAL SELECT * FROM gen WHERE total_v = 6")[0]["key"] == "total_v"           # VIRTUAL 열에도 보조 인덱스는 실제로 저장된다
    run(conn, "ALTER TABLE gen ADD COLUMN d INT AS (qty * 2) VIRTUAL, ALGORITHM=INSTANT")                                 # VIRTUAL 추가는 메타데이터만
    with pytest.raises(errors.NotSupportedError, match="1845.*ALGORITHM=INPLACE is not supported.*Try ALGORITHM=COPY"):
        run(conn, "ALTER TABLE gen ADD COLUMN e INT AS (qty * 2) STORED, ALGORITHM=INPLACE")                               # STORED 추가는 테이블 재작성
    run(conn, "CREATE TABLE ck (a INT, b INT, CONSTRAINT a_pos CHECK (a > 0), CHECK (b < 100) NOT ENFORCED)")
    with pytest.raises(errors.DatabaseError, match="3819.*Check constraint 'a_pos' is violated"):
        run(conn, "INSERT INTO ck VALUES (-1, 1)")
    run(conn, "INSERT INTO ck VALUES (1, 500)")                                                                           # NOT ENFORCED 는 문서용
    assert q(conn, "SELECT CONSTRAINT_NAME, ENFORCED FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'ck' ORDER BY 1", (db,)) == [("a_pos", "YES"), ("ck_chk_1", "NO")]
    with pytest.raises(errors.DatabaseError, match="3819.*ck_chk_1"):
        run(conn, "ALTER TABLE ck ALTER CHECK ck_chk_1 ENFORCED")                                                         # 켜는 순간 기존 행을 검사한다


def test_enum_set_uuid_and_vector(conn):
    run(conn, "CREATE TABLE es (e ENUM('small', 'medium', 'large'), s SET('a', 'b', 'c'))")
    run(conn, "INSERT INTO es VALUES ('medium', 'a,c'), ('small', 'c,a'), (2, 3)")                                        # 숫자는 내부 인덱스/비트마스크
    assert q(conn, "SELECT e, e + 0, s, s + 0 FROM es ORDER BY e, s") == [("small", 1, {"a", "c"}, 5), ("medium", 2, {"a", "b"}, 3), ("medium", 2, {"a", "c"}, 5)]   # ORDER BY e 는 선언 순서
    with pytest.raises(errors.DatabaseError, match="1265.*Data truncated for column 'e'"):
        run(conn, "INSERT INTO es (e) VALUES ('huge')")
    run(conn, "ALTER TABLE es MODIFY e ENUM('small', 'medium', 'large', 'xl'), ALGORITHM=INSTANT")                       # 끝에 추가는 INSTANT
    with pytest.raises(errors.NotSupportedError, match="1846.*Need to rebuild the table"):
        run(conn, "ALTER TABLE es MODIFY e ENUM('xl', 'small', 'medium', 'large'), ALGORITHM=INSTANT")                   # 순서를 바꾸면 재작성
    u = "6ccd780c-baba-1026-9564-5b8c656024db"
    assert q(conn, "SELECT hex(UUID_TO_BIN(%s)), hex(UUID_TO_BIN(%s, 1)), BIN_TO_UUID(UUID_TO_BIN(%s, 1), 1) = %s", (u, u, u, u)) == [
        ("6CCD780CBABA102695645B8C656024DB", "1026BABA6CCD780C95645B8C656024DB", 1)]                                        # swap: time-high 를 앞으로 → 시간순 정렬
    us = [q1(conn, "SELECT UUID()") for _ in range(3)]
    assert us[0][14] == "1"                                                                                               # UUID() 는 v1 (시간 기반)
    assert q1(conn, "SELECT hex(UUID_TO_BIN(%s, 1)) < hex(UUID_TO_BIN(%s, 1))", (us[0], us[2])) == 1
    with pytest.raises(errors.ProgrammingError, match="1305.*UUID_V7 does not exist"):
        q(conn, "SELECT UUID_V7()")                                                                                       # 26.10 community 엔 v4/v7 함수가 없다
    run(conn, "CREATE TABLE vec (id INT PRIMARY KEY, v VECTOR(3))")
    run(conn, "INSERT INTO vec VALUES (1, STRING_TO_VECTOR('[1, 2, 3]')), (2, TO_VECTOR('[0.5, 0.5, 0]'))")
    assert q(conn, "SELECT VECTOR_TO_STRING(v), VECTOR_DIM(v), length(v), hex(v) FROM vec WHERE id = 1") == [("[1.00000e+00,2.00000e+00,3.00000e+00]", 3, 12, "0000803F0000004000004040")]   # float32 LE × 3
    assert q1(conn, "SELECT v FROM vec WHERE id = 2") == array("f", [0.5, 0.5, 0.0])                                      # 커넥터는 array('f')
    run(conn, "INSERT INTO vec VALUES (3, STRING_TO_VECTOR('[1, 2]'))")                                                   # VECTOR(3) 인데 2 차원도 들어간다 (최대 길이일 뿐)
    with pytest.raises(errors.DatabaseError, match="6134.*cannot be used as key"):
        run(conn, "CREATE INDEX vi ON vec (v)")
    with pytest.raises(errors.ProgrammingError, match="1305.*DISTANCE does not exist"):
        q(conn, "SELECT DISTANCE(v, v, 'COSINE') FROM vec")                                                               # 거리 함수는 HeatWave 전용


def test_auto_increment_consumes_on_rollback_and_persists_across_restart(conn, db):
    run(conn, "CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")
    run(conn, "INSERT INTO ai (v) VALUES (1), (2), (3)")
    tx = connect(db, autocommit=False)
    run(tx, "INSERT INTO ai (v) VALUES (4)")
    tx.rollback()
    tx.close()
    run(conn, "INSERT INTO ai (v) VALUES (5)")
    assert q(conn, "SELECT id, v FROM ai ORDER BY id") == [(1, 1), (2, 2), (3, 3), (5, 5)]                                  # 롤백한 4 는 소비됐다
    run(conn, "ALTER TABLE ai AUTO_INCREMENT = 2")                                                                        # max 보다 작은 값은 무시
    run(conn, "INSERT INTO ai (v) VALUES (6)")
    assert q1(conn, "SELECT max(id) FROM ai") == 6
    run(conn, "INSERT INTO ai (id, v) VALUES (100, 7)")                                                                  # 명시한 큰 값 뒤로 카운터가 따라간다
    run(conn, "INSERT INTO ai (v) VALUES (8), (9)")
    assert q1(conn, "SELECT LAST_INSERT_ID()") == 101 and q1(conn, "SELECT max(id) FROM ai") == 102                      # 다중 행 INSERT 의 LAST_INSERT_ID 는 첫 id
    run(conn, "DELETE FROM ai WHERE id >= 100")
    subprocess.run(["docker", "stop", "-t", "120", CONTAINER], check=True, capture_output=True)                           # 정상 종료 → 재기동
    subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    wait_server()
    c = connect(db)
    run(c, "INSERT INTO ai (v) VALUES (10)")
    assert q1(c, "SELECT max(id) FROM ai") == 103                                                                         # 8.0+: 카운터가 redo 로 영속돼 max(id)+1 로 되돌아가지 않는다
    c.close()
