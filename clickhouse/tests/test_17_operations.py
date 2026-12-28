"""notes/17-operations.md 의 증거. 사용자/역할/권한, 행 정책, 설정 프로필 제약, 쿼터, 접근 저장소와 BACKUP/RESTORE, system 메트릭과 Prometheus, SYSTEM 명령, StarRocks 비교(없으면 skip)."""
import socket
import time
import uuid

import pytest
import requests
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import HOST, S3_ACCESS_KEY, S3_ENDPOINT_INTERNAL, S3_SECRET_KEY, cmd, docker_exec, flush_logs, get_client, q, q1, wait_for

S = {"async_insert": 0}
ANALYST_PW = "learn-analyst-pw"                      # 테스트 전용 사용자 비밀번호 (모듈 끝에 사용자 삭제)
PROM_URL = f"http://{HOST}:19363/metrics"
STARROCKS = (HOST, 19030)


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


def analyst(db):
    return get_client(database=db, username="analyst", password=ANALYST_PW)


@pytest.fixture(scope="module")
def sales(ch, db):
    cmd(ch, "CREATE TABLE sales (region LowCardinality(String), amount UInt32, secret String) ORDER BY region")
    cmd(ch, "INSERT INTO sales SELECT ['kr', 'us'][1 + number % 2], number, 'x' FROM numbers(100)", **S)
    cmd(ch, f"CREATE USER analyst IDENTIFIED WITH sha256_password BY '{ANALYST_PW}' DEFAULT DATABASE {db}")
    yield "sales"
    for stmt in ("DROP QUOTA IF EXISTS q_learn", "DROP SETTINGS PROFILE IF EXISTS limited", f"DROP ROW POLICY IF EXISTS kr_only, us_only, small ON {db}.sales",
                 "DROP ROLE IF EXISTS reader", "DROP USER IF EXISTS analyst"):
        cmd(ch, stmt)


def test_users_roles_and_column_grants(ch, db, sales):
    assert q1(ch, "SELECT storage FROM system.users WHERE name = 'analyst'") == "local_directory"               # SQL 로 만든 접근 개체는 로컬 디렉터리에
    an = analyst(db)
    assert err_code(lambda: q(an, "SELECT count() FROM sales")) == 497                                           # ACCESS_DENIED
    cmd(ch, "CREATE ROLE reader")
    cmd(ch, f"GRANT SELECT(region, amount) ON {db}.sales TO reader")
    cmd(ch, "GRANT reader TO analyst")
    assert q(an, "SELECT currentRoles(), defaultRoles()") == [([], ["reader"])]                                 # 세션은 역할이 켜지기 전에 시작됐다
    assert err_code(lambda: q(an, "SELECT count() FROM sales")) == 497
    an = analyst(db)                                                                                            # 새 세션: GRANT 는 기본으로 default role 이 된다
    assert q1(an, "SELECT currentRoles()") == ["reader"]
    assert q1(an, "SELECT sum(amount) FROM sales") == 4950
    assert err_code(lambda: q(an, "SELECT secret FROM sales LIMIT 1")) == 497                                   # 열 단위 권한
    assert err_code(lambda: q(an, "SELECT * FROM sales LIMIT 1")) == 497
    assert err_code(lambda: cmd(an, "INSERT INTO sales VALUES ('kr', 1, 'y')")) == 497
    assert q(ch, "SHOW GRANTS FOR reader") == [(f"GRANT SELECT(amount, region) ON {db}.sales TO reader",)]
    assert sorted(r[0] for r in q(ch, "SELECT column FROM system.grants WHERE role_name = 'reader'")) == ["amount", "region"]
    cmd(ch, f"GRANT SELECT ON {db}.* TO reader")
    cmd(ch, f"REVOKE SELECT(secret) ON {db}.sales FROM reader")                                                 # 부분 REVOKE 는 별도 항목으로 남는다
    assert q(ch, "SHOW GRANTS FOR reader") == [(f"GRANT SELECT ON {db}.* TO reader",), (f"REVOKE SELECT(secret) ON {db}.sales FROM reader",)]
    assert err_code(lambda: q(an, "SELECT secret FROM sales LIMIT 1")) == 497


def test_row_policies_permissive_or_and_restrictive_and(ch, db, sales):
    an = analyst(db)
    cmd(ch, f"CREATE ROW POLICY kr_only ON {db}.sales FOR SELECT USING region = 'kr' TO analyst")
    assert q1(an, "SELECT count() FROM sales") == 50
    assert q1(ch, "SELECT count() FROM sales") == 100                                                            # 정책이 없는 사용자는 전부 본다
    assert q(ch, "SELECT short_name, select_filter, is_restrictive, apply_to_list FROM system.row_policies WHERE database = currentDatabase()") == [("kr_only", "region = 'kr'", 0, ["analyst"])]
    cmd(ch, f"CREATE ROW POLICY us_only ON {db}.sales FOR SELECT USING region = 'us' TO reader")               # 역할에 건 정책도 적용
    assert q(an, "SELECT countIf(region = 'kr'), countIf(region = 'us') FROM sales") == [(50, 50)]             # permissive 끼리는 OR
    cmd(ch, f"CREATE ROW POLICY small ON {db}.sales AS RESTRICTIVE FOR SELECT USING amount < 10 TO analyst")
    assert q1(an, "SELECT count() FROM sales") == 10                                                            # restrictive 는 AND
    cmd(ch, f"DROP ROW POLICY us_only, small ON {db}.sales")


def test_settings_profile_constraints_and_readonly(ch, db, sales):
    cmd(ch, "CREATE SETTINGS PROFILE limited SETTINGS max_memory_usage = 100000000 MIN 50000000 MAX 200000000, max_threads = 2 READONLY TO analyst")
    an = analyst(db)
    assert q(an, "SELECT getSetting('max_memory_usage'), getSetting('max_threads')") == [(100000000, 2)]
    assert q(ch, "SELECT setting_name, min, max, writability FROM system.settings_profile_elements WHERE profile_name = 'limited' ORDER BY index") == [
        ("max_memory_usage", "50000000", "200000000", None), ("max_threads", None, None, "CONST")]
    assert err_code(lambda: cmd(an, "SET max_memory_usage = 500000000")) == 452                                 # SETTING_CONSTRAINT_VIOLATION
    assert err_code(lambda: cmd(an, "SET max_threads = 4")) == 452                                              # READONLY 제약 위반도 452 (164 가 아니다)
    assert q1(an, "SELECT getSetting('max_memory_usage')", max_memory_usage=150000000) == 150000000            # 범위 안은 허용
    cmd(ch, f"GRANT INSERT ON {db}.sales TO analyst")                                                            # 권한 검사(497) 가 readonly 검사보다 먼저다
    cmd(ch, "ALTER SETTINGS PROFILE limited SETTINGS readonly = 1 TO analyst")
    an = analyst(db)
    assert err_code(lambda: cmd(an, "INSERT INTO sales VALUES ('kr', 1, 'y')")) == 164                          # readonly = 1: 쓰기 금지 + 설정 변경 금지
    assert err_code(lambda: cmd(an, "SET max_memory_usage = 150000000")) == 164
    cmd(ch, "ALTER SETTINGS PROFILE limited SETTINGS readonly = 2 TO analyst")
    an = analyst(db)
    assert err_code(lambda: cmd(an, "INSERT INTO sales VALUES ('kr', 1, 'y')")) == 164
    assert q1(an, "SELECT getSetting('max_memory_usage')", max_memory_usage=150000000) == 150000000            # readonly = 2: 설정 변경은 허용
    cmd(ch, "DROP SETTINGS PROFILE limited")
    cmd(ch, f"REVOKE INSERT ON {db}.sales FROM analyst")


def test_quota_counts_queries_per_interval(ch, db, sales):
    cmd(ch, "CREATE QUOTA q_learn KEYED BY user_name FOR INTERVAL 1 HOUR MAX queries = 3 TO analyst")
    assert q(ch, "SELECT keys, durations, apply_to_list FROM system.quotas WHERE name = 'q_learn'") == [(["user_name"], [3600], ["analyst"])]
    codes = []
    for _ in range(6):
        try:
            q(analyst(db), "SELECT 1")                                                                           # 새 세션마다 클라이언트 초기화 쿼리도 센다
            codes.append(0)
        except DatabaseError as e:
            codes.append(int(str(e).split("Code: ")[1].split(".")[0]))
            break
    assert codes[-1] == 201 and codes.count(0) <= 3                                                             # QUOTA_EXCEEDED
    row = q(ch, "SELECT quota_key, queries > max_queries, errors FROM system.quotas_usage WHERE quota_name = 'q_learn'")[0]
    assert row == ("analyst", 1, 1)
    cmd(ch, "DROP QUOTA q_learn")


def test_access_storages_and_backup_restore_of_users(ch, db, sales):
    assert q1(ch, "SELECT storage FROM system.users WHERE name = 'default'") == "users_xml"
    assert err_code(lambda: cmd(ch, "ALTER USER default IDENTIFIED BY 'x'")) == 495                              # users.xml 의 사용자는 SQL 로 못 바꾼다 (ACCESS_STORAGE_READONLY)
    assert any("CREATE USER analyst IDENTIFIED WITH sha256_password" in r[0] for r in q(ch, "SHOW ACCESS"))
    name = f"acc_{uuid.uuid4().hex[:6]}"
    try:
        assert q(ch, f"BACKUP TABLE system.users TO Disk('backups', '{name}')")[0][1] == "BACKUP_CREATED"          # 접근 개체는 system.users/roles/… 를 백업
        cmd(ch, "DROP USER analyst")
        assert q(ch, f"RESTORE TABLE system.users FROM Disk('backups', '{name}')")[0][1] == "RESTORED"
        assert q(ch, "SHOW GRANTS FOR analyst") == [("GRANT reader TO analyst",)]                                # 사용자와 역할 부여까지 돌아온다
    finally:
        docker_exec("rm", "-rf", f"/backups/{name}")


def test_backup_restore_tables_incremental_and_s3(ch, db, sales):
    name = f"bk_{uuid.uuid4().hex[:6]}"
    try:
        assert q(ch, f"BACKUP TABLE {db}.sales TO Disk('backups', '{name}/sales.zip')")[0][1] == "BACKUP_CREATED"
        assert q(ch, f"BACKUP DATABASE {db} TO Disk('backups', '{name}/db')")[0][1] == "BACKUP_CREATED"
        meta = docker_exec("cat", f"/backups/{name}/db/.backup").stdout
        assert "<deduplicate_files>1</deduplicate_files>" in meta and f"data/{db}/sales/all_1_1_0/data.bin" in meta   # 백업 = 파트 파일 복사 + .backup 목록
        assert q(ch, "SELECT status, num_files > 5, error FROM system.backups WHERE name = {n:String}", {"n": f"Disk('backups', '{name}/db')"}) == [("BACKUP_CREATED", 1, "")]
        cmd(ch, "INSERT INTO sales SELECT 'jp', number, 'z' FROM numbers(10)", **S)
        assert q(ch, f"BACKUP DATABASE {db} TO Disk('backups', '{name}/db-inc') SETTINGS base_backup = Disk('backups', '{name}/db')")[0][1] == "BACKUP_CREATED"
        assert docker_exec("ls", f"/backups/{name}/db-inc/data/{db}/sales").stdout.split() == ["all_2_2_0"]        # 증분은 새 파트만
        assert q(ch, f"RESTORE TABLE {db}.sales AS {db}.sales_restored FROM Disk('backups', '{name}/sales.zip')")[0][1] == "RESTORED"
        assert q1(ch, "SELECT count() FROM sales_restored") == 100
        assert err_code(lambda: cmd(ch, f"RESTORE TABLE {db}.sales FROM Disk('backups', '{name}/sales.zip')")) == 608   # 비어 있지 않은 테이블엔 거부
        cmd(ch, f"RESTORE TABLE {db}.sales FROM Disk('backups', '{name}/sales.zip') SETTINGS allow_non_empty_tables = 1")
        assert q1(ch, "SELECT count() FROM sales") == 210                                                        # 덮어쓰기가 아니라 추가
        assert q(ch, f"RESTORE DATABASE {db} AS {db}_r FROM Disk('backups', '{name}/db-inc')")[0][1] == "RESTORED"
        assert q(ch, f"SELECT count(), countIf(region = 'jp') FROM {db}_r.sales") == [(110, 10)]               # 증분 복원은 base 까지 읽는다
        cmd(ch, f"DROP DATABASE {db}_r SYNC")
        bid = q(ch, f"BACKUP TABLE {db}.sales TO Disk('backups', '{name}/async.zip') ASYNC")[0]
        assert bid[1] == "CREATING_BACKUP"
        try:
            q(ch, f"BACKUP TABLE {db}.sales TO Disk('backups', '{name}/other.zip')")
            assert q1(ch, "SELECT status FROM system.backups WHERE id = {i:String}", {"i": bid[0]}) == "BACKUP_CREATED"   # 비동기 백업이 이미 끝난 경우
        except DatabaseError as e:
            assert "Code: 587" in str(e)                                                                         # 동시 백업은 기본 금지 (backups.allow_concurrent_backups)
        wait_for(lambda: q1(ch, "SELECT status FROM system.backups WHERE id = {i:String}", {"i": bid[0]}) == "BACKUP_CREATED")
        s3 = q(ch, f"BACKUP TABLE {db}.sales TO S3('{S3_ENDPOINT_INTERNAL}/learn/backups/{name}/', '{S3_ACCESS_KEY}', '{S3_SECRET_KEY}')")[0]
        assert s3[1] == "BACKUP_CREATED"
        assert "[HIDDEN]" in q1(ch, "SELECT name FROM system.backups WHERE id = {i:String}", {"i": s3[0]})      # 자격 증명은 가려진다
    finally:
        docker_exec("rm", "-rf", f"/backups/{name}")
        cmd(ch, f"DROP DATABASE IF EXISTS {db}_r SYNC")


def test_metrics_events_async_metrics_and_prometheus(ch, db, sales):
    before = q1(ch, "SELECT value FROM system.events WHERE event = 'SelectQuery'")
    q(ch, "SELECT count() FROM sales")
    assert q1(ch, "SELECT value FROM system.events WHERE event = 'SelectQuery'") > before                        # events = 누적 카운터
    assert q1(ch, "SELECT value FROM system.metrics WHERE metric = 'Query'") >= 1                              # metrics = 현재 값 (이 쿼리 자신)
    names = {r[0] for r in q(ch, "SELECT metric FROM system.asynchronous_metrics")}
    assert {"Uptime", "MemoryResident", "TotalPartsOfMergeTreeTables", "MaxPartCountForPartition", "ReplicasMaxQueueSize"} <= names   # 주기 계산 값
    assert q1(ch, "SELECT max(event_time) > now() - 60 FROM system.metric_log") == 1                            # 히스토리는 *_log
    assert q1(ch, "SELECT name FROM system.errors WHERE code = 497") == "ACCESS_DENIED" and q1(ch, "SELECT value FROM system.errors WHERE code = 497") >= 1
    text = requests.get(PROM_URL, timeout=5).text
    assert "ClickHouseProfileEvents_SelectQuery " in text and "ClickHouseMetrics_Query " in text and "ClickHouseAsyncMetrics_Uptime " in text and "ClickHouseErrorMetric_ACCESS_DENIED " in text
    assert q(ch, "SELECT name, changeable_without_restart FROM system.server_settings WHERE name IN ('max_connections', 'max_concurrent_queries', 'background_pool_size') ORDER BY name") == [
        ("background_pool_size", "IncreaseOnly"), ("max_concurrent_queries", "Yes"), ("max_connections", "No")]


def test_system_commands_detach_freeze(ch, db, sales):
    cmd(ch, "SYSTEM STOP MERGES sales")
    for _ in range(5):
        cmd(ch, "INSERT INTO sales VALUES ('kr', 1, 'm')", **S)
    assert q1(ch, "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'sales' AND active") >= 6
    assert err_code(lambda: cmd(ch, "OPTIMIZE TABLE sales FINAL")) == 236                                       # 멈춘 상태의 OPTIMIZE 는 ABORTED
    cmd(ch, "SYSTEM START MERGES sales")
    cmd(ch, "OPTIMIZE TABLE sales FINAL")
    assert q1(ch, "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'sales' AND active") == 1
    total = q1(ch, "SELECT count() FROM sales")
    cmd(ch, "DETACH TABLE sales")
    assert err_code(lambda: q(ch, "SELECT count() FROM sales")) == 60
    cmd(ch, "ATTACH TABLE sales")                                                                                # 메타데이터 파일이 남아 있어 그대로 붙는다
    assert q1(ch, "SELECT count() FROM sales") == total
    cmd(ch, "ALTER TABLE sales DETACH PARTITION tuple()")
    assert q1(ch, "SELECT count() FROM sales") == 0
    assert q1(ch, "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'sales'") == 1
    cmd(ch, "ALTER TABLE sales ATTACH PARTITION tuple()")
    assert q1(ch, "SELECT count() FROM sales") == total
    cmd(ch, f"ALTER TABLE sales FREEZE WITH NAME '{db}'")
    shadow = docker_exec("sh", "-c", f"find /var/lib/clickhouse/shadow/{db} -name data.bin | wc -l; cat /var/lib/clickhouse/shadow/increment.txt").stdout.split()
    assert int(shadow[0]) == 1                                                                                   # shadow/ 에 파트 하드링크 스냅샷
    assert err_code(lambda: cmd(ch, f"SYSTEM UNFREEZE WITH NAME '{db}'")) == 344                                # 기본 비활성 (enable_system_unfreeze)
    docker_exec("rm", "-rf", f"/var/lib/clickhouse/shadow/{db}")
    cmd(ch, "SYSTEM RELOAD CONFIG")
    cmd(ch, "SYSTEM DROP MARK CACHE")


def test_compare_with_starrocks(ch, db):
    try:
        socket.create_connection(STARROCKS, timeout=1).close()
    except OSError:
        pytest.skip("StarRocks 없음 (starrocks/docker-compose.yml)")
    import pymysql
    sr = pymysql.connect(host=STARROCKS[0], port=STARROCKS[1], user="root", password="", autocommit=True)
    sdb = f"learn_ch17_{uuid.uuid4().hex[:6]}"
    cur = sr.cursor()
    cur.execute(f"CREATE DATABASE {sdb}")
    cur.execute(f"USE {sdb}")
    try:
        # 1) 같은 키 두 번: ClickHouse ReplacingMergeTree 는 머지 전까지 둘 다 보이고 FINAL 이 필요, StarRocks PRIMARY KEY 는 바로 하나
        cmd(ch, "CREATE TABLE cmp_r (k UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY k")
        cmd(ch, "SYSTEM STOP MERGES cmp_r")
        cmd(ch, "INSERT INTO cmp_r VALUES (1, 1)", **S)
        cmd(ch, "INSERT INTO cmp_r VALUES (1, 2)", **S)
        assert q(ch, "SELECT count(), max(v) FROM cmp_r") == [(2, 2)]
        assert q(ch, "SELECT count(), max(v) FROM cmp_r FINAL") == [(1, 2)]
        cur.execute("CREATE TABLE cmp_r (k BIGINT, v BIGINT) PRIMARY KEY (k) DISTRIBUTED BY HASH(k)")
        cur.execute("INSERT INTO cmp_r VALUES (1, 1)")
        cur.execute("INSERT INTO cmp_r VALUES (1, 2)")
        cur.execute("SELECT count(*), max(v) FROM cmp_r")
        assert cur.fetchall() == ((1, 2),)
        # 2) NULL 기본값: ClickHouse 열은 기본 NOT NULL 이라 NULL 이 기본값으로 바뀌고, StarRocks 열은 기본 nullable
        cmd(ch, "CREATE TABLE cmp_n (k UInt64, v String) ORDER BY k")
        cmd(ch, "INSERT INTO cmp_n VALUES (1, NULL)", **S)
        assert q(ch, "SELECT v, toTypeName(v) FROM cmp_n") == [("", "String")]
        cur.execute("CREATE TABLE cmp_n (k BIGINT, v VARCHAR(10)) DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)")
        cur.execute("INSERT INTO cmp_n VALUES (1, NULL)")
        cur.execute("SELECT v IS NULL FROM cmp_n")
        assert cur.fetchall() == ((1,),)
        # 3) 고유 개수: ClickHouse 는 uniq(근사)/uniqExact, StarRocks 는 count(distinct)(정확)/approx_count_distinct
        exact, approx = q(ch, "SELECT uniqExact(number), uniq(number) FROM numbers(100000)")[0]
        assert exact == 100000 and abs(approx - 100000) < 5000
        cur.execute("SELECT count(DISTINCT k), approx_count_distinct(k) FROM (SELECT generate_series AS k FROM TABLE(generate_series(1, 100000))) t")
        sexact, sapprox = cur.fetchall()[0]
        assert sexact == 100000 and abs(sapprox - 100000) < 5000
    finally:
        cur.execute(f"DROP DATABASE {sdb} FORCE")
        sr.close()
