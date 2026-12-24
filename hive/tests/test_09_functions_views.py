"""notes/09-functions-views.md 의 증거. 내장 함수, 매크로/영구 함수, TRANSFORM, 뷰와 materialized view."""
import datetime as dt

import pytest
from impala.error import Error as ImpalaError

from conftest import connect, describe_formatted, host_path, run


def explain(conn, sql):
    return "\n".join(r[0] for r in run(conn, "EXPLAIN " + sql))


def test_show_and_describe_function(conn):
    names = {r[0] for r in run(conn, "SHOW FUNCTIONS LIKE 'date%'")}                              # SQL LIKE 와일드카드 (% 만, _ 는 리터럴)
    assert {"date_add", "date_format", "datediff"} <= names
    assert run(conn, "SHOW FUNCTIONS LIKE 'date.*'") == [] and run(conn, "SHOW FUNCTIONS LIKE 'date_'") == []   # 정규식이 아니다
    assert run(conn, "SHOW FUNCTIONS LIKE 'date_add|datediff'") == [("date_add",), ("datediff",)]            # | 로 여러 패턴
    assert run(conn, "SHOW FUNCTIONS LIKE 'DATE_ADD'") == [("date_add",)]                                     # 대소문자 무시
    assert len(run(conn, "SHOW FUNCTIONS")) > 300
    text = "\n".join(r[0] for r in run(conn, "DESCRIBE FUNCTION EXTENDED concat_ws"))
    assert "concat_ws(separator, [string | array(string)]+)" in text
    assert "Example:" in text and "Function class:org.apache.hadoop.hive.ql.udf.generic.GenericUDFConcatWS" in text and "Function type:BUILTIN" in text


def test_string_json_regex_date_functions(conn, cur):
    cur.execute("""SELECT get_json_object('{"a": {"b": 1, "c": [10, 20]}}', '$.a.b'),
                          get_json_object('{"a": {"b": 1, "c": [10, 20]}}', '$.a.c[1]'),
                          get_json_object('{"a": 1}', '$.missing'),
                          regexp_extract('order-2024-17', '(\\\\d{4})-(\\\\d+)', 2),
                          regexp_replace('a1b22c', '[0-9]+', '#'),
                          split('a,b,,c', ','),
                          concat_ws('|', 'x', NULL, 'y'),
                          from_unixtime(0),
                          date_format('2024-03-01 13:05:00', 'yyyy/MM/dd HH'),
                          to_date('2024-03-01 13:05:00'),
                          months_between('2024-03-01', '2024-01-01'),
                          translate('hello', 'el', 'ip'),
                          initcap('hello world'),
                          instr('hello', 'l')""")
    row = cur.fetchone()
    assert row[:5] == ("1", "20", None, "17", "a#b#c")                 # get_json_object 는 항상 STRING (없으면 NULL)
    assert row[5] == b'["a","b","","c"]' and row[6] == "x|y"           # NULL 은 concat_ws 에서 건너뛴다
    assert row[7] == "1970-01-01 00:00:00" and row[8] == "2024/03/01 13" and row[9] == dt.date(2024, 3, 1)
    assert row[10] == 2.0 and row[11:] == ("hippo", "Hello World", 3)
    assert run(conn, "SELECT b.x, b.y FROM (SELECT 1) t LATERAL VIEW json_tuple('{\"x\": 1, \"y\": \"s\"}', 'x', 'y') b AS x, y") == [("1", "s")]


def test_temporary_macro_is_session_scoped(conn, hive):
    run(conn, "CREATE TEMPORARY MACRO tax(amount DOUBLE, rate DOUBLE) amount * rate")
    assert run(conn, "SELECT tax(100.0, 0.1)") == [(10.0,)]
    with pytest.raises(ImpalaError, match="Invalid function tax"):
        run(hive, "SELECT tax(100.0, 0.1)")                             # 다른 세션에는 없다
    run(conn, "DROP TEMPORARY MACRO tax")


def test_permanent_function_from_builtin_class_is_registered_in_metastore(conn, db, hive):
    """jar 없이도 classpath 의 클래스를 영구 함수로 등록할 수 있다. 이름은 db.함수 로 메타스토어에 저장돼 다른 세션에서도 보인다."""
    run(conn, "CREATE FUNCTION shout AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFUpper'")
    assert run(conn, f"SHOW FUNCTIONS LIKE '{db}.%'") == [(f"{db}.shout",)]
    assert run(conn, "SELECT shout('hi')") == [("HI",)]
    assert run(hive, f"SELECT {db}.shout('hi')") == [("HI",)]         # 다른 세션, 다른 DB 에서는 db 접두어
    text = "\n".join(r[0] for r in run(conn, "DESCRIBE FUNCTION EXTENDED shout"))
    assert "Function type:PERSISTENT" in text and "Resource:" not in text
    with pytest.raises(ImpalaError):
        run(conn, "CREATE FUNCTION bad AS 'com.example.NoSuchClass'")   # 클래스를 못 찾으면 등록 자체가 거부된다
    run(conn, "DROP FUNCTION shout")


def test_transform_pipes_rows_through_an_external_command(conn):
    run(conn, "CREATE TABLE words (id INT, w STRING)")
    run(conn, "INSERT INTO words VALUES (1, 'apple'), (2, 'kiwi')")
    rows = run(conn, "SELECT TRANSFORM (id, w) USING 'tr a-z A-Z' AS (id STRING, w STRING) FROM words")
    assert sorted(rows) == [("1", "APPLE"), ("2", "KIWI")]             # 탭 구분 텍스트로 나갔다가 돌아온다
    cur = conn._learn_cursor
    cur.execute("SELECT TRANSFORM (id, w) USING 'cat' AS (id, w) FROM words")
    assert [d[1] for d in cur.description] == ["STRING", "STRING"]      # 타입을 안 주면 전부 STRING
    rows = run(conn, "SELECT TRANSFORM (id, w) USING 'cat' AS (id INT, w STRING) FROM words")
    assert sorted(rows) == [(1, "apple"), (2, "kiwi")]
    rows = run(conn, "SELECT TRANSFORM (id, w) USING 'cut -f2' AS (w) FROM words")          # 열 수가 달라도 된다
    assert sorted(rows) == [("apple",), ("kiwi",)]


def test_view_is_stored_sql_without_a_directory(conn, db):
    run(conn, "CREATE VIEW long_words AS SELECT id, w, length(w) AS n FROM words WHERE length(w) > 4")
    info = describe_formatted(conn, "long_words")
    assert info["Table Type:"] == "VIRTUAL_VIEW"
    assert info["Original Query:"] == "SELECT id, w, length(w) AS n FROM words WHERE length(w) > 4"
    assert info["Expanded Query:"].startswith("SELECT `words`.`id`, `words`.`w`, length(`words`.`w`) AS `n` FROM `" + db)   # 이름이 전부 한정된다
    assert "Location:" not in info or not host_path(info["Location:"]).exists()     # 디렉터리 없음
    assert run(conn, "SELECT * FROM long_words") == [(1, "apple", 5)]
    assert ("long_words",) in run(conn, "SHOW VIEWS") and ("long_words",) in run(conn, "SHOW TABLES")
    run(conn, "SET hive.explain.user=false")
    plan = explain(conn, "SELECT * FROM long_words")
    assert "alias: words" in plan and "insideView TRUE" in plan          # 쿼리마다 원본 테이블을 읽는다
    with pytest.raises(ImpalaError):
        run(conn, "INSERT INTO long_words VALUES (3, 'x', 1)")


def test_select_star_view_freezes_columns(conn):
    run(conn, "CREATE VIEW all_words AS SELECT * FROM words")
    run(conn, "ALTER TABLE words ADD COLUMNS (lang STRING)")
    assert describe_formatted(conn, "all_words")["columns"] == [("id", "int"), ("w", "string")]    # 생성 시점의 열 목록
    assert run(conn, "SELECT * FROM all_words WHERE id = 1") == [(1, "apple")]
    run(conn, "ALTER VIEW all_words AS SELECT * FROM words")
    assert describe_formatted(conn, "all_words")["columns"] == [("id", "int"), ("w", "string"), ("lang", "string")]


def test_materialized_view_rewrites_queries_until_source_changes(conn, db):
    run(conn, "CREATE TABLE sales (region STRING, amt INT) STORED AS ORC TBLPROPERTIES ('transactional' = 'true')")
    run(conn, "INSERT INTO sales VALUES ('kr', 1), ('kr', 2), ('jp', 3)")
    run(conn, "CREATE MATERIALIZED VIEW sales_by_region STORED AS ORC AS SELECT region, sum(amt) AS total FROM sales GROUP BY region")
    info = describe_formatted(conn, "sales_by_region")
    assert info["Table Type:"] == "MATERIALIZED_VIEW" and host_path(info["Location:"]).is_dir()   # 결과가 테이블처럼 저장된다
    run(conn, "SET hive.explain.user=false")
    q = "SELECT region, sum(amt) FROM sales GROUP BY region"
    assert f"alias: {db}.sales_by_region" in explain(conn, q) and "Group By Operator" not in explain(conn, q)   # 원본 대신 MV 를 읽도록 재작성, 집계 없음
    assert sorted(run(conn, q)) == [("jp", 3), ("kr", 3)]
    run(conn, "INSERT INTO sales VALUES ('us', 9)")
    assert "alias: sales" in explain(conn, q) and "Group By Operator" in explain(conn, q)      # 원본이 바뀌면 낡은 MV 는 안 쓴다
    assert sorted(run(conn, q)) == [("jp", 3), ("kr", 3), ("us", 9)]
    assert sorted(run(conn, "SELECT * FROM sales_by_region")) == [("jp", 3), ("kr", 3)]           # 직접 읽으면 낡은 값
    run(conn, "ALTER MATERIALIZED VIEW sales_by_region REBUILD")
    assert "Cached Query Result" in explain(conn, q)                                              # 같은 쿼리를 이미 돌렸고 원본이 안 바뀌었으니 결과 캐시
    run(conn, "SET hive.query.results.cache.enabled=false")
    assert f"alias: {db}.sales_by_region" in explain(conn, q)
    assert sorted(run(conn, "SELECT * FROM sales_by_region")) == [("jp", 3), ("kr", 3), ("us", 9)]
    assert run(conn, "SHOW MATERIALIZED VIEWS")[0][0] == "sales_by_region"


def test_materialized_view_on_non_acid_source_cannot_rewrite(conn):
    run(conn, "CREATE TABLE plain_sales STORED AS ORC AS SELECT * FROM sales")
    with pytest.raises(ImpalaError, match="(?i)transactional"):
        run(conn, "CREATE MATERIALIZED VIEW plain_mv STORED AS ORC AS SELECT region, sum(amt) AS total FROM plain_sales GROUP BY region")
