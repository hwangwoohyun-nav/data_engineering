"""notes/11-security.md 의 증거. 보안 노드(etc/secure/): 파일 비밀번호 인증(HTTPS 만), 파일 기반 접근 제어(rules.json) 의
카탈로그/테이블/행 필터/열 마스크/쿼리/impersonation/세션 속성 규칙."""
import threading

import pytest
import trino.auth
import trino.dbapi
import requests
import trino.exceptions

from conftest import HOST, SECURE_CERT, SECURE_HTTP_PORT, SECURE_HTTPS_PORT, run, secure_connect, wait_for

HTTP = f"http://{HOST}:{SECURE_HTTP_PORT}"
HTTPS = f"https://{HOST}:{SECURE_HTTPS_PORT}"


@pytest.fixture(scope="module")
def users(secure):
    alice = secure_connect("alice", secure["alice"])
    for name, sql in (("customers", "SELECT custkey, name, nationkey, phone FROM tpch.tiny.customer"),
                      ("secret", "SELECT 1 AS x"), ("other", "SELECT 1 AS x")):
        run(alice, f"CREATE TABLE IF NOT EXISTS memory.default.{name} AS {sql}")
    yield {"alice": alice, "bob": secure_connect("bob", secure["bob"]), "pw": secure}
    for name in ("customers", "secret", "other"):
        run(alice, f"DROP TABLE IF EXISTS memory.default.{name}")


def denied(conn, sql):
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(conn, sql)
    assert e.value.error_name == "PERMISSION_DENIED", e.value
    return e.value.message


def test_password_auth_only_over_https_and_insecure_http_trap(secure):
    # HTTPS: 자격 증명 없으면 401, 틀리면 401 (모르는 사용자도 같은 메시지)
    assert requests.post(f"{HTTPS}/v1/statement", data="SELECT 1", headers={"X-Trino-User": "alice"}, verify=str(SECURE_CERT)).status_code == 401
    for user, pw in (("alice", "wrong"), ("carol", "x")):
        with pytest.raises(trino.exceptions.HttpError, match="401.*Invalid credentials"):
            run(secure_connect(user, pw), "SELECT 1")
    assert run(secure_connect("alice", secure["alice"]), "SELECT current_user") == [["alice"]]
    # HTTP: allow-insecure-over-http=true 는 "비밀번호를 평문으로 받는다" 가 아니라 "비밀번호 없이 헤더의 사용자를 믿는다" 다
    r = requests.post(f"{HTTP}/v1/statement", data="SELECT current_user", headers={"X-Trino-User": "alice"})
    assert r.status_code == 200 and r.json()["id"]                                                  # 누구나 alice 라고 주장할 수 있다
    with pytest.raises(trino.exceptions.TrinoAuthError, match="TLS/SSL is required"):                # 클라이언트가 먼저 막고
        run(trino.dbapi.connect(host=HOST, port=SECURE_HTTP_PORT, user="alice", auth=trino.auth.BasicAuthentication("alice", secure["alice"])), "SELECT 1")
    with pytest.raises(trino.exceptions.HttpError, match="Password not allowed for insecure authentication"):   # 풀어도 서버가 막는다
        run(trino.dbapi.connect(host=HOST, port=SECURE_HTTP_PORT, user="alice", allow_insecure_auth=True,
                                auth=trino.auth.BasicAuthentication("alice", secure["alice"])), "SELECT 1")


def test_catalog_rules_hide_catalogs(users):
    assert [c[0] for c in run(users["alice"], "SHOW CATALOGS")] == ["jmx", "memory", "system", "tpch"]
    assert [c[0] for c in run(users["bob"], "SHOW CATALOGS")] == ["memory", "system", "tpch"]
    assert "Cannot access catalog jmx" in denied(users["bob"], 'SELECT 1 FROM jmx.current."java.lang:type=runtime"')   # 목록엔 없지만 접근은 "거부"
    with pytest.raises(trino.exceptions.TrinoUserError) as e:
        run(users["bob"], "SELECT 1 FROM nope.x.y")
    assert e.value.error_name == "CATALOG_NOT_FOUND"                                                # 진짜 없는 카탈로그와 메시지가 다르다
    assert "Cannot insert into table" in denied(users["bob"], "INSERT INTO memory.default.customers VALUES (1, 'x', 1, '1')")   # read-only 카탈로그
    assert "Cannot create schema" in denied(users["bob"], "CREATE SCHEMA memory.bobs")
    run(users["alice"], "CREATE SCHEMA memory.alices")
    run(users["alice"], "DROP SCHEMA memory.alices")


def test_table_rules_row_filter_column_mask_and_default_deny(users):
    bob, alice = users["bob"], users["alice"]
    assert run(alice, "SELECT count(*) FROM memory.default.customers") == [[1500]]
    assert run(bob, "SELECT count(*), max(nationkey), min(nationkey) FROM memory.default.customers") == [[59, 1, 1]]   # 행 필터
    assert run(bob, "SELECT phone FROM memory.default.customers LIMIT 1") == [["**-***-***-****"]]   # 열 마스크
    assert len(run(alice, "SELECT phone FROM memory.default.customers WHERE phone LIKE '1%' LIMIT 1")[0][0]) == 15
    plan = run(bob, "EXPLAIN SELECT phone FROM memory.default.customers")[0][0]
    assert "filterPredicate = (nationkey = bigint '1')" in plan and "regexp_replace(phone" in plan   # 플랜에 그대로 박힌다
    assert "Cannot select from columns [x]" in denied(bob, "SELECT * FROM memory.default.secret")    # privileges: []
    assert "Cannot select from table memory.default.other" in denied(bob, "SELECT * FROM memory.default.other")   # 규칙 없음 = 거부
    assert run(bob, "SHOW TABLES FROM memory.default") == [["customers"]]                           # 목록에서도 숨는다
    assert "Cannot show columns" in denied(bob, "DESCRIBE memory.default.secret")
    assert "Cannot drop table" in denied(bob, "DROP TABLE memory.default.customers")


def test_query_rules_limit_visibility_and_kill(users):
    bob, alice = users["bob"], users["alice"]
    assert run(bob, "SELECT DISTINCT user FROM system.runtime.queries") == [["bob"]]                 # view 권한 없음: 자기 것만
    assert {r[0] for r in run(alice, "SELECT DISTINCT user FROM system.runtime.queries")} == {"alice", "bob"}
    alice_qid = run(alice, "SELECT query_id FROM system.runtime.queries WHERE user = 'alice' ORDER BY created DESC LIMIT 1")[0][0]
    assert "Cannot kill query" in denied(bob, f"CALL system.runtime.kill_query(query_id => '{alice_qid}', message => 'x')")
    result = {}

    def slow():
        try:
            run(secure_connect("bob", users["pw"]["bob"]), "SELECT count(*) FROM tpch.sf100.lineitem -- kill me")
        except trino.exceptions.TrinoQueryError as e:
            result["error"] = e.error_name

    t = threading.Thread(target=slow)
    t.start()
    bob_qid = wait_for(lambda: next((r[0] for r in run(alice, "SELECT query_id FROM system.runtime.queries WHERE user = 'bob' AND state = 'RUNNING' AND query LIKE '%kill me%'")), None),
                       timeout=20, what="bob 의 쿼리 실행")
    run(alice, f"CALL system.runtime.kill_query(query_id => '{bob_qid}', message => 'learn')")           # queries 규칙 kill + procedures 규칙 EXECUTE
    t.join(timeout=30)
    assert result == {"error": "ADMINISTRATIVELY_KILLED"}


def test_impersonation_and_session_property_rules(users):
    pw = users["pw"]
    as_bob = secure_connect("bob", pw["alice"], auth_user="alice")                                   # alice 로 인증, bob 으로 실행
    assert run(as_bob, "SELECT current_user") == [["bob"]]
    assert run(as_bob, "SELECT count(*) FROM memory.default.customers") == [[59]]                    # bob 의 행 필터가 적용된다
    assert "User bob cannot impersonate user alice" in denied(secure_connect("alice", pw["bob"], auth_user="bob"), "SELECT 1")
    assert "Cannot set system session property query_max_memory" in denied(
        secure_connect("bob", pw["bob"], session_properties={"query_max_memory": "1GB"}), "SELECT 1")
    assert run(secure_connect("bob", pw["bob"], session_properties={"join_distribution_type": "BROADCAST"}), "SELECT 1") == [[1]]
    run(users["alice"], "SET SESSION query_max_memory = '1GB'")
