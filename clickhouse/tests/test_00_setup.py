"""notes/00-setup.md 의 증거. 단일 노드 컨테이너에 HTTP(8123) 와 네이티브 TCP(9000) 로 붙어 프로토콜·세션·포맷·설정 구조를 확인한다."""
import datetime as dt
import io

import clickhouse_connect
import clickhouse_driver
import pyarrow as pa
import pytest
import requests

from conftest import (HOST, HTTP_URL, NATIVE_PORT, PASSWORD, USER, cmd, docker_exec, flush_logs, get_client, q, q1, rows, run)

AUTH = (USER, PASSWORD)


def test_version_and_server_info(client):
    assert q1(client, "SELECT version()").startswith("26.12.9")
    (tz, server_tz, db, http_port, up), = q(client, "SELECT timezone(), serverTimezone(), currentDatabase(), getServerPort('http_port'), uptime() > 0")
    assert tz == server_tz == "UTC" and db == "default" and http_port == 8123 and up == 1
    assert q1(client, "SELECT currentUser()") == "default"


# ---- HTTP 인터페이스를 날것으로 ----

def test_http_get_returns_tsv_by_default():
    r = requests.get(HTTP_URL, params={"query": "SELECT 1 AS a, 'x' AS b"}, auth=AUTH, timeout=10)
    assert r.status_code == 200 and r.text == "1\tx\n"                         # 기본 출력 포맷은 TabSeparated (헤더 없음)
    assert r.headers["X-ClickHouse-Format"] == "TabSeparated"
    assert r.headers["X-ClickHouse-Query-Id"]                                  # 서버가 쿼리마다 id 를 붙인다


def test_http_format_json_and_summary_header():
    r = requests.get(HTTP_URL, params={"query": "SELECT number FROM numbers(3) FORMAT JSON"}, auth=AUTH, timeout=10)
    body = r.json()
    assert list(body) == ["meta", "data", "rows", "statistics"]
    assert body["meta"] == [{"name": "number", "type": "UInt64"}]              # 타입이 함께 온다
    assert body["data"] == [{"number": 0}, {"number": 1}, {"number": 2}]        # 64비트 정수도 숫자 그대로 (output_format_json_quote_64bit_integers 기본 0)
    assert body["rows"] == 3
    import json
    summary = json.loads(r.headers["X-ClickHouse-Summary"])
    assert summary["read_rows"] == "3" and summary["result_rows"] == "3"      # 읽은 행/결과 행이 헤더로 온다
    r = requests.get(HTTP_URL, params={"query": "SELECT number FROM numbers(1) FORMAT JSON", "output_format_json_quote_64bit_integers": 1}, auth=AUTH, timeout=10)
    assert r.json()["data"] == [{"number": "0"}]                                 # 설정은 URL 파라미터로도 준다. 켜면 JS 정밀도 때문에 문자열


def test_http_get_is_readonly_post_is_not():
    r = requests.get(HTTP_URL, params={"query": "CREATE TABLE default.t00_get (x Int32) ENGINE = Memory"}, auth=AUTH, timeout=10)
    assert r.status_code == 500 and "Code: 164" in r.text and "method GET implies readonly" in r.text
    r = requests.post(HTTP_URL, data="CREATE TABLE default.t00_post (x Int32) ENGINE = Memory", auth=AUTH, timeout=10)
    assert r.status_code == 200
    requests.post(HTTP_URL, data="DROP TABLE default.t00_post", auth=AUTH, timeout=10)


def test_http_has_no_session_unless_session_id():
    requests.get(HTTP_URL, params={"query": "SET max_threads = 3"}, auth=AUTH, timeout=10)
    r = requests.get(HTTP_URL, params={"query": "SELECT getSetting('max_threads')"}, auth=AUTH, timeout=10)
    assert r.text.strip() != "3"                                               # 요청마다 독립: SET 이 다음 요청에 안 남는다
    sid = "learn-00-session"
    requests.get(HTTP_URL, params={"query": "SET max_threads = 3", "session_id": sid}, auth=AUTH, timeout=10)
    r = requests.get(HTTP_URL, params={"query": "SELECT getSetting('max_threads')", "session_id": sid}, auth=AUTH, timeout=10)
    assert r.text.strip() == "3"                                               # session_id 를 주면 서버가 세션을 기억한다


def test_clickhouse_connect_autogenerates_session(client):
    c = get_client()
    cmd(c, "SET max_threads = 5")
    assert q1(c, "SELECT getSetting('max_threads')") == 5                      # clickhouse-connect 는 session_id 를 자동으로 만들어 붙인다
    assert q1(get_client(), "SELECT getSetting('max_threads')") != 5           # 다른 클라이언트(다른 세션) 에는 안 보인다
    assert rows(c, "SELECT name, value FROM system.settings WHERE name = 'max_threads'")[0]["value"] == "5"
    c.close()


# ---- 네이티브 TCP 프로토콜 ----

@pytest.fixture(scope="module")
def native():
    c = clickhouse_driver.Client(host=HOST, port=NATIVE_PORT, user=USER, password=PASSWORD)
    yield c
    c.disconnect()


def test_native_returns_typed_values_and_keeps_session(native):
    data, types = native.execute("SELECT 1 AS a, 'x' AS b, toDate('2020-01-01') AS d", with_column_types=True)
    assert data == [(1, "x", dt.date(2020, 1, 1))]
    assert types == [("a", "UInt8"), ("b", "String"), ("d", "Date")]
    native.execute("SET max_threads = 7")
    assert native.execute("SELECT getSetting('max_threads')") == [(7,)]       # TCP 연결 자체가 세션이다


def test_query_log_records_interface(client, native):
    r = run(client, "SELECT 42 /* learn-00-iface */")
    native.execute("SELECT 43 /* learn-00-iface */", query_id="learn-00-native-" + r.query_id)
    flush_logs(client)
    got = {row["query_id"]: row for row in rows(client, """SELECT query_id, interface, client_name, http_user_agent FROM system.query_log
                                                           WHERE type = 'QueryFinish' AND query LIKE '%learn-00-iface%' AND query_id LIKE {p:String}""",
                                                  {"p": "%" + r.query_id})}
    http, tcp = got[r.query_id], got["learn-00-native-" + r.query_id]
    assert str(http["interface"]) == "HTTP" and http["http_user_agent"].startswith("clickhouse-connect/1.14.0")
    assert str(tcp["interface"]) == "TCP" and tcp["client_name"] == "ClickHouse python-driver"


# ---- 출력 포맷과 파라미터 ----

def test_output_formats(client):
    assert client.raw_query("SELECT number, 'a' AS s FROM numbers(2)", fmt="JSONEachRow") == b'{"number":0,"s":"a"}\n{"number":1,"s":"a"}\n'
    assert client.raw_query("SELECT number FROM numbers(2)", fmt="CSVWithNames") == b'"number"\n0\n1\n'
    t = pa.ipc.open_stream(client.raw_query("SELECT number FROM numbers(2)", fmt="ArrowStream")).read_all()
    assert t.schema.field("number").type == pa.uint64()                        # 서버가 Arrow 로 직접 내보낸다
    t2 = client.query_arrow("SELECT number, 'a' AS s FROM numbers(2)")
    assert t2.num_rows == 2 and t2.schema.field("s").type == pa.string()
    df = client.query_df("SELECT number, 'a' AS s FROM numbers(2)")
    assert str(df["number"].dtype) == "uint64" and len(df) == 2


def test_query_parameters_server_side_and_client_side(client):
    assert q(client, "SELECT {a:UInt8} + 1, {s:String}, {d:Date}", {"a": 1, "s": "it's", "d": "2024-01-02"}) == [(2, "it's", dt.date(2024, 1, 2))]   # 서버 측 {name:Type}
    assert q(client, "SELECT %(a)s + 1", {"a": 1}) == [(2,)]                                                                                  # 클라이언트 측 치환


# ---- 설정 파일 구조와 system 테이블 ----

def test_config_d_overrides_show_in_server_settings(client):
    s = {r["name"]: r for r in rows(client, "SELECT name, value, changed, default FROM system.server_settings WHERE name IN ('user_files_path', 'path')")}
    assert s["user_files_path"]["value"] == "/learn-data/" and s["user_files_path"]["changed"] == 1     # config.d/learn.xml
    assert s["user_files_path"]["default"] == "/var/lib/clickhouse/user_files/"
    merged = docker_exec("bash", "-c", "ls /etc/clickhouse-server/config.d/").stdout.split()
    assert merged == ["docker_related_config.xml", "learn.xml"]
    # 사용자 기본 설정 (session 레벨) 은 system.settings. 클라이언트가 바꾼 것은 changed = 1
    changed = {r["name"] for r in rows(client, "SELECT name FROM system.settings WHERE changed")}
    assert "send_progress_in_http_headers" in changed and "http_wait_end_of_query" in changed             # clickhouse-connect 가 붙이는 설정


def test_initial_users_and_databases(client):
    assert q(client, "SELECT name, storage FROM system.users") == [("default", "users_xml")]              # docker-init 가 users.d 에 쓴 default 사용자
    dbs = dict(q(client, "SELECT name, engine FROM system.databases"))
    assert dbs["default"] == "Atomic" and dbs["system"] == "Atomic" and dbs["information_schema"] == "Memory"


def test_create_table_defaults(ch, db):
    cmd(ch, "CREATE TABLE t_default (id UInt32, name String)")                  # ENGINE 도 ORDER BY 도 생략
    t = rows(ch, "SELECT engine, engine_full, create_table_query FROM system.tables WHERE database = {db:String} AND name = 't_default'", {"db": db})[0]
    assert t["engine"] == "MergeTree"                                           # default_table_engine = MergeTree
    assert t["engine_full"] == "MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192"   # 정렬 키 없음 = tuple()
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'default_table_engine'") == "MergeTree"
    cols = q(ch, "SELECT name, type, position FROM system.columns WHERE database = {db:String} AND table = 't_default' ORDER BY position", {"db": db})
    assert cols == [("id", "UInt32", 1), ("name", "String", 2)]
    assert cmd(ch, "SHOW CREATE TABLE t_default").startswith(f"CREATE TABLE {db}.t_default")
    assert q(ch, "DESCRIBE t_default")[0][:2] == ("id", "UInt32")


def test_insert_and_select_roundtrip(ch):
    ch.insert("t_default", [(1, "a"), (2, "b")], column_names=["id", "name"])
    assert q(ch, "SELECT id, name FROM t_default ORDER BY id") == [(1, "a"), (2, "b")]
    assert q1(ch, "SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 't_default'") == 2


def test_errors_and_case_sensitivity(ch):
    with pytest.raises(clickhouse_connect.driver.exceptions.DatabaseError) as e:
        q(ch, "SELECT * FROM nope")
    assert "Code: 60" in str(e.value) and "Unknown table expression identifier" in str(e.value)   # 오류는 "Code: N. DB::Exception: ..." 문자열
    assert q(ch, "SELECT COUNT(), Count(), count()") == [(1, 1, 1)]                               # 함수 이름은 대소문자 무관
    with pytest.raises(clickhouse_connect.driver.exceptions.DatabaseError) as e:
        q(ch, "SELECT X FROM (SELECT 1 AS x)")
    assert "Code: 47" in str(e.value)                                                             # 식별자는 대소문자 구분
    assert q(ch, "SELECT toTypeName(1), toTypeName(1.5), toTypeName('a'), toTypeName(now())") == [("UInt8", "Float64", "String", "DateTime")]   # 리터럴은 가장 작은 타입
