"""notes/15-operations.md 의 증거. 사용자/역할/권한(역할은 활성화해야 효력), 리소스 그룹과 분류자, 세션 변수 한도, SHOW PROC/information_schema/sys 로 보는 클러스터 상태."""
import re
import uuid

import pymysql
import pytest

from conftest import HOST, PORT, rows, scalar, sql, wait_for

SUF = uuid.uuid4().hex[:6]
USER_, ROLE, RG = f"alice_{SUF}", f"reader_{SUF}", f"rg_small_{SUF}"


@pytest.fixture(scope="module", autouse=True)
def setup(conn, db):
    sql(conn, "CREATE TABLE t (id INT, v INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, "INSERT INTO t VALUES (1, 1), (2, 2)")
    sql(conn, f"CREATE USER {USER_} IDENTIFIED BY 'pw'")
    sql(conn, f"CREATE ROLE {ROLE}")
    yield
    for s in (f"DROP RESOURCE GROUP IF EXISTS {RG}", f"DROP USER IF EXISTS {USER_}", f"DROP ROLE IF EXISTS {ROLE}"):
        sql(conn, s)


def profile_text(conn, qid):
    """프로필은 비동기로 쌓여서 잠깐 'query not exists' 가 난다."""
    try:
        return "\n".join(r[0] for r in sql(conn, f"ANALYZE PROFILE FROM '{qid}'")) or None
    except pymysql.err.ProgrammingError:
        return None


def as_alice():
    return pymysql.connect(host=HOST, port=PORT, user=USER_, password="pw", autocommit=True)


def denied(conn, stmt):
    with pytest.raises(pymysql.err.OperationalError) as e:
        sql(conn, stmt)
    assert e.value.args[0] == 5203 and "Access denied" in e.value.args[1]
    return e.value.args[1]


def test_new_user_has_nothing_and_a_granted_role_is_inactive_until_activated(conn, db):
    assert rows(conn, f"SHOW GRANTS FOR {USER_}") == []
    a = as_alice()
    assert scalar(a, "SELECT current_role()") == "NONE" and rows(a, "SHOW DATABASES") == [{"Database": "information_schema"}]   # 보이는 DB 도 없다
    msg = denied(a, f"SELECT * FROM {db}.t")
    assert "SELECT privilege(s) on TABLE t" in msg and "Current role(s): NONE" in msg
    sql(conn, f"GRANT SELECT ON ALL TABLES IN DATABASE {db} TO ROLE {ROLE}")
    sql(conn, f"GRANT {ROLE} TO USER {USER_}")
    assert rows(conn, f"SHOW GRANTS FOR {USER_}")[0]["Grants"] == f"GRANT '{ROLE}' TO '{USER_}'@'%'"
    denied(a, f"SELECT * FROM {db}.t")                                                               # 역할을 받았지만 활성화되지 않았다 (기존 세션)
    b = as_alice()
    denied(b, f"SELECT * FROM {db}.t")                                                               # 새 세션도 마찬가지: 기본 역할이 아니다
    assert rows(conn, "SHOW VARIABLES LIKE 'activate_all_roles_on_login'") == [{"Variable_name": "activate_all_roles_on_login", "Value": "false"}]
    sql(b, f"SET ROLE {ROLE}")
    assert sql(b, f"SELECT * FROM {db}.t ORDER BY id") == [(1, 1), (2, 2)] and scalar(b, "SELECT current_role()") == ROLE
    sql(conn, f"SET DEFAULT ROLE {ROLE} TO {USER_}")
    c = as_alice()
    assert scalar(c, "SELECT current_role()") == ROLE and scalar(c, f"SELECT count(*) FROM {db}.t") == 2                 # 기본 역할은 접속 때 자동 활성화
    assert rows(c, "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = %s", (db,)) == [{"TABLE_NAME": "t"}]   # 메타데이터 뷰도 권한대로 걸러진다
    assert "INSERT privilege(s) on TABLE t" in denied(c, f"INSERT INTO {db}.t VALUES (3, 3)")
    assert "GRANT privilege(s) on SYSTEM" in denied(c, f"GRANT SELECT ON {db}.t TO USER {USER_}")    # WITH GRANT OPTION 없이는 남에게 못 준다
    sql(conn, f"REVOKE {ROLE} FROM USER {USER_}")
    denied(c, f"SELECT * FROM {db}.t")                                                               # 회수는 열려 있는 세션에도 바로 적용
    assert rows(conn, "SELECT GRANTEE, OBJECT_TYPE, OBJECT_DATABASE, PRIVILEGE_TYPE, IS_GRANTABLE FROM sys.grants_to_roles WHERE GRANTEE = %s", (ROLE,)) == [
        {"GRANTEE": ROLE, "OBJECT_TYPE": "TABLE", "OBJECT_DATABASE": db, "PRIVILEGE_TYPE": "SELECT", "IS_GRANTABLE": "NO"}]   # 권한을 표로 보는 sys 뷰
    sql(conn, f"GRANT {ROLE} TO USER {USER_}")


def test_resource_group_classifiers_and_big_query_limit(conn, db):
    sql(conn, f"""CREATE RESOURCE GROUP {RG} TO (user='{USER_}'), (db='{db}', query_type IN ('select'))
                  WITH ('cpu_weight' = '2', 'mem_limit' = '20%', 'concurrency_limit' = '1', 'big_query_scan_rows_limit' = '1000000')""")
    g = rows(conn, f"SHOW RESOURCE GROUP {RG}")
    assert [x["classifiers"] for x in g] == [f"(id={g[0]['classifiers'].split('=')[1].split(',')[0]}, weight=1.0, user={USER_})",
                                             f"(id={g[1]['classifiers'].split('=')[1].split(',')[0]}, weight=11.1, query_type in (SELECT), db='{db}')"]   # 조건이 많을수록 가중치가 커서 먼저 맞는다
    assert (g[0]["mem_limit"], g[0]["concurrency_limit"], g[0]["big_query_scan_rows_limit"]) == ("20.0%", "1", "1000000")
    assert {x["name"] for x in rows(conn, "SHOW RESOURCE GROUPS ALL")} >= {"default_wg", "default_mv_wg", RG}              # 기본 그룹 둘
    sql(conn, "CREATE TABLE big (id INT, v INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2")
    sql(conn, "INSERT INTO big SELECT generate_series, generate_series FROM TABLE(generate_series(1, 2000000))")
    sql(conn, f"SET resource_group = '{RG}'")                                                          # 세션 변수로 강제 지정
    try:
        with pytest.raises(pymysql.err.ProgrammingError, match="exceed big query scan_rows limit: current is \\d+ but limit is 1000000"):
            sql(conn, "SELECT sum(v) FROM big")                                                      # 200만 행 스캔은 중단
        assert sql(conn, "SELECT sum(v) FROM big WHERE id < 10") == [(45,)]
        sql(conn, "SET enable_profile = true")
        sql(conn, f"SELECT count(*) FROM {db}.t")
        qid = scalar(conn, "SELECT last_query_id()")
        sql(conn, "SET enable_profile = false")
        txt = wait_for(lambda: profile_text(conn, qid), timeout=30, what="profile")
        assert f"resource_group:  -> {RG}" in re.sub(r"\x1b\[[0-9;]*m", "", txt)                     # 어느 그룹에서 돌았는지는 프로필/audit log 에
    finally:
        sql(conn, "SET resource_group = ''")


def test_session_limits_query_timeout_and_mem_limit(conn, db):
    assert rows(conn, "SHOW VARIABLES LIKE 'query_timeout'") == [{"Variable_name": "query_timeout", "Value": "300"}]
    sql(conn, "SET query_timeout = 1")
    try:
        with pytest.raises(pymysql.err.OperationalError, match="Query reached its timeout of 1 seconds"):
            sql(conn, "SELECT sleep(3)")
    finally:
        sql(conn, "SET query_timeout = 300")
    assert rows(conn, "SHOW GLOBAL VARIABLES LIKE 'query_timeout'")[0]["Value"] == "300"               # SET 은 세션만, 전역은 SET GLOBAL
    sql(conn, "SET query_mem_limit = 1048576")                                                        # 1MB (0 = 무제한)
    try:
        with pytest.raises(pymysql.err.ProgrammingError, match="exceed limit"):
            sql(conn, "SELECT count(DISTINCT concat('x', generate_series)) FROM TABLE(generate_series(1, 3000000))")
    finally:
        sql(conn, "SET query_mem_limit = 0")


def test_cluster_state_views(conn, db):
    assert {r["name"] for r in rows(conn, "SHOW PROC '/'")} >= {"frontends", "backends", "dbs", "transactions", "compactions", "current_queries", "routine_loads", "statistic"}
    fe = rows(conn, "SHOW FRONTENDS")[0]
    assert (fe["Role"], fe["Alive"]) == ("LEADER", "true") and fe["Version"].startswith("4.1.9")
    be = rows(conn, "SHOW BACKENDS")[0]
    assert be["Alive"] == "true" and int(be["TabletNum"]) > 0 and "StarletPort" not in be                   # StarletPort 열은 shared-data 에만 (14장)
    assert rows(conn, "SELECT NAME, VALUE FROM information_schema.be_configs WHERE NAME = 'storage_root_path'") == [{"NAME": "storage_root_path", "VALUE": "/data/deploy/starrocks/be/storage"}]   # BE 설정을 SQL 로
    assert {t["Tables_in_information_schema"] for t in rows(conn, "SHOW TABLES FROM information_schema LIKE 'be_%'")} >= {"be_tablets", "be_compactions", "be_metrics", "be_configs", "be_txns", "be_threads", "be_logs"}
    tab = rows(conn, "SHOW TABLET FROM t")[0]
    assert tab["State"] == "NORMAL" and tab["BackendId"] == be["BackendId"] and tab["CompactionStatus"].startswith("http://127.0.0.1:8040/api/compaction/show?tablet_id=")
    m = rows(conn, "SELECT NAME FROM information_schema.be_metrics WHERE NAME LIKE 'compaction%' LIMIT 1")
    assert m and m[0]["NAME"].startswith("compaction")                                                # BE 메트릭(=Prometheus /metrics) 을 SQL 로
    assert {t["Tables_in_sys"] for t in rows(conn, "SHOW TABLES FROM sys")} >= {"grants_to_roles", "grants_to_users", "role_edges", "fe_locks", "fe_memory_usage"}
    assert rows(conn, "SHOW REPOSITORIES") == []                                                      # 백업은 BACKUP ... TO <repository> (S3/HDFS) 에 스냅샷을 쓰는 방식. 여기선 저장소 없음
