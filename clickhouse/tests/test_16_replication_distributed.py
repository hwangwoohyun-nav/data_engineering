"""notes/16-replication-distributed.md 의 증거. Keeper 1 + 노드 2(profile cluster): ReplicatedMergeTree 복제·중복 제거·mutation, ON CLUSTER DDL, Distributed 테이블과 샤딩 키·비동기 큐·GLOBAL JOIN, remote()/cluster(), 노드 하나를 죽였다 살리기, Replicated 데이터베이스. ch1(18124)/ch2(18125) 가 없으면 skip."""
import subprocess
import time
import uuid

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import PASSWORD, USER, cmd, flush_logs, get_client, q, q1, wait_for

CH1, CH2 = 18124, 18125
CH2_CONTAINER = "learn-clickhouse-ch2"
S = {"async_insert": 0}


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


def connect(port, database=None, timeout=90):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return get_client(port=port, database=database) if database else get_client(port=port)
        except Exception:                                    # noqa: BLE001
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


@pytest.fixture(scope="module")
def cluster():
    try:
        c1, c2 = get_client(port=CH1), get_client(port=CH2)
    except Exception as e:                                   # noqa: BLE001
        pytest.skip(f"클러스터 없음 (docker compose --profile cluster up -d --wait): {e}")
    db = f"learn_16_{uuid.uuid4().hex[:8]}"
    cmd(c1, f"CREATE DATABASE {db} ON CLUSTER learn_repl")
    yield {"db": db, "c1": get_client(port=CH1, database=db), "c2": get_client(port=CH2, database=db), "root": c1}
    subprocess.run(["docker", "start", CH2_CONTAINER], capture_output=True)   # 테스트가 죽인 채로 끝났어도 되살린다
    connect(CH2)
    cmd(c1, f"DROP DATABASE IF EXISTS {db} ON CLUSTER learn_repl SYNC")


def test_cluster_layout_macros_and_keeper(cluster):
    c1 = cluster["c1"]
    assert q(c1, "SELECT cluster, shard_num, replica_num, host_name, is_local FROM system.clusters WHERE cluster LIKE 'learn%' ORDER BY cluster, shard_num, replica_num") == [
        ("learn_repl", 1, 1, "ch1", 1), ("learn_repl", 1, 2, "ch2", 0), ("learn_shard", 1, 1, "ch1", 1), ("learn_shard", 2, 1, "ch2", 0)]
    assert dict(q(c1, "SELECT macro, substitution FROM system.macros")) == {"cluster": "learn_repl", "replica": "ch1", "shard": "01"}
    assert dict(q(cluster["c2"], "SELECT macro, substitution FROM system.macros"))["replica"] == "ch2"
    assert "clickhouse" in [r[0] for r in q(c1, "SELECT name FROM system.zookeeper WHERE path = '/'")]       # Keeper 루트
    assert q1(c1, "SELECT host FROM system.zookeeper_connection") == "keeper"


def test_replicated_merge_tree_replicates_inserts_alters_and_mutations(cluster):
    c1, c2, db = cluster["c1"], cluster["c2"], cluster["db"]
    cmd(c1, "CREATE TABLE r ON CLUSTER learn_repl (k UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/r', '{replica}') ORDER BY k")
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/" in q1(c2, "SHOW CREATE TABLE r")                # 매크로는 정의에 남고 경로에서 치환
    assert sorted(r[0] for r in q(c1, f"SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/01/{db}/r/replicas'")) == ["ch1", "ch2"]
    cmd(c1, "INSERT INTO r SELECT number, 'a' FROM numbers(1000)", **S)
    cmd(c2, "SYSTEM SYNC REPLICA r")                                                                            # 비동기 복제를 기다린다
    assert q1(c2, "SELECT count() FROM r") == 1000
    assert q(c1, "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r' AND active") == q(c2, "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r' AND active")   # 같은 파트 이름
    cmd(c2, "INSERT INTO r VALUES (9999, 'from-ch2')", **S)                                                     # 어느 복제본에 써도 된다
    cmd(c1, "SYSTEM SYNC REPLICA r")
    assert q1(c1, "SELECT v FROM r WHERE k = 9999") == "from-ch2"
    cmd(c1, "ALTER TABLE r ADD COLUMN w UInt8 DEFAULT 1")
    assert [r[0] for r in q(c2, "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'r'")] == ["k", "v", "w"]   # 스키마 변경도 복제
    cmd(c1, "ALTER TABLE r UPDATE w = 2 WHERE k = 9999", mutations_sync=2)                                     # 2 = 모든 복제본에서 끝날 때까지
    assert q1(c2, "SELECT w FROM r WHERE k = 9999") == 2
    flush_logs(c2)
    assert q1(c2, "SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = 'r' AND event_type = 'DownloadPart'") >= 1   # 복제본은 파트를 내려받는다
    row = q(c1, "SELECT is_readonly, total_replicas, active_replicas, queue_size FROM system.replicas WHERE database = currentDatabase() AND table = 'r'")[0]
    assert row == (0, 2, 2, 0)


def test_replicated_insert_deduplication(cluster):
    c1, db = cluster["c1"], cluster["db"]
    before = q1(c1, "SELECT count() FROM r")
    for _ in range(2):
        cmd(c1, "INSERT INTO r (k, v) VALUES (1, 'dup'), (2, 'dup')", **S)
    assert q1(c1, "SELECT count() FROM r") == before + 2                                                      # 같은 VALUES 블록은 Keeper 해시로 거른다
    for _ in range(2):
        cmd(c1, "INSERT INTO r (k, v) SELECT number, 'sel' FROM numbers(100)", max_insert_threads=1, **S)
    assert q1(c1, "SELECT count() FROM r") == before + 2 + 200                                                # INSERT SELECT 는 중복 제거되지 않는다
    for _ in range(2):
        cmd(c1, "INSERT INTO r (k, v) VALUES (3, 'tok')", insert_deduplication_token="t-1", **S)
    assert q1(c1, "SELECT count() FROM r WHERE v = 'tok'") == 1
    assert q1(c1, f"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/01/{db}/r/deduplication_hashes'") >= 2   # 26.x: blocks 가 아니라 deduplication_hashes
    flush_logs(c1)
    assert q1(c1, "SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = 'r' AND event_type = 'NewPart' AND error = 389") == 2   # 거른 블록은 part_log 에 389 로 남는다


def test_distributed_table_shards_by_key_and_needs_global_for_subqueries(cluster):
    c1, c2 = cluster["c1"], cluster["c2"]
    cmd(c1, "CREATE TABLE loc ON CLUSTER learn_shard (k UInt64, v String) ENGINE = MergeTree ORDER BY k")
    cmd(c1, "CREATE TABLE dist ON CLUSTER learn_shard (k UInt64, v String) ENGINE = Distributed(learn_shard, currentDatabase(), loc, k % 2)")
    cmd(c1, "INSERT INTO dist SELECT number, 'd' FROM numbers(100)", distributed_foreground_insert=1, **S)
    assert q(c1, "SELECT hostName(), min(k % 2), max(k % 2), count() FROM dist GROUP BY 1 ORDER BY 1") == [("ch1", 0, 0, 50), ("ch2", 1, 1, 50)]   # 샤딩 키로 나뉜다
    assert q1(c2, "SELECT count() FROM loc") == 50
    plan = "\n".join(r[0] for r in q(c1, "EXPLAIN SELECT count() FROM dist WHERE k < 10"))
    assert "MergingAggregated" in plan and "ReadFromRemote" in plan and "ReadFromMergeTree" in plan              # 로컬 샤드는 직접, 나머지는 원격에서 부분 집계
    assert q1(c1, "SELECT value FROM system.settings WHERE name = 'distributed_product_mode'") == "deny"
    assert err_code(lambda: q(c1, "SELECT count() FROM dist d1 JOIN dist d2 ON d1.k = d2.k")) == 288            # 분산 × 분산 서브쿼리는 기본 금지
    assert q1(c1, "SELECT count() FROM dist d1 GLOBAL JOIN dist d2 ON d1.k = d2.k") == 100                      # GLOBAL: 오른쪽을 한 번 모아 각 샤드로 보낸다
    assert q1(c1, "SELECT count() FROM dist WHERE k GLOBAL IN (SELECT k FROM dist WHERE k < 10)") == 10
    assert q1(c1, "SELECT count() FROM dist d1 JOIN loc d2 ON d1.k = d2.k") == 100                              # 로컬 테이블과의 조인은 샤드별로(코로케이션 가정)


def test_distributed_background_insert_queue(cluster):
    c1 = cluster["c1"]
    assert q1(c1, "SELECT value FROM system.settings WHERE name = 'distributed_foreground_insert'") == "0"       # 기본은 비동기
    cmd(c1, "SYSTEM STOP DISTRIBUTED SENDS dist")
    cmd(c1, "INSERT INTO dist SELECT 1000 + number, 'bg' FROM numbers(10)", **S)
    assert q(c1, "SELECT data_files, is_blocked FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dist'") == [(1, 1)]
    assert q1(c1, "SELECT count() FROM dist WHERE v = 'bg'") == 5                                              # 로컬 샤드 몫만 바로 보인다
    cmd(c1, "SYSTEM START DISTRIBUTED SENDS dist")
    cmd(c1, "SYSTEM FLUSH DISTRIBUTED dist")
    assert q1(c1, "SELECT count() FROM dist WHERE v = 'bg'") == 10


def test_remote_and_cluster_functions(cluster):
    c1, db = cluster["c1"], cluster["db"]
    assert err_code(lambda: q(c1, f"SELECT count() FROM remote('ch1,ch2', {db}.loc)")) == 516                   # remote() 는 cluster secret 을 안 쓴다 → 자격 증명 필요
    assert q(c1, f"SELECT hostName(), count() FROM remote('ch{{1,2}}', {db}.loc, '{USER}', '{PASSWORD}') GROUP BY 1 ORDER BY 1") == [("ch1", 55), ("ch2", 55)]
    assert q1(c1, f"SELECT count() FROM cluster('learn_shard', {db}.loc)") == 110                              # 설정된 클러스터는 secret 으로 통과
    assert q(c1, "SELECT hostName() FROM clusterAllReplicas('learn_repl', system.one) ORDER BY 1") == [("ch1",), ("ch2",)]
    assert q1(c1, f"SELECT count() FROM cluster('learn_repl', {db}.r)") == q1(c1, "SELECT count() FROM r")      # 복제 클러스터는 복제본 하나만 읽는다
    assert q(c1, "SELECT host, status FROM system.distributed_ddl_queue WHERE entry = (SELECT max(entry) FROM system.distributed_ddl_queue WHERE query LIKE {p:String}) ORDER BY host", {"p": f"%{db}.loc UUID%"}) == [("ch1", "Finished"), ("ch2", "Finished")]   # ON CLUSTER 는 Keeper 큐를 거친다


def test_replica_down_and_recovery(cluster):
    c1, db = cluster["c1"], cluster["db"]
    subprocess.run(["docker", "kill", CH2_CONTAINER], check=True, capture_output=True)
    try:
        wait_for(lambda: q1(c1, "SELECT active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 'r'") == 1, timeout=90)   # Keeper 세션(30초) 이 끝나야 비활성
        cmd(c1, "INSERT INTO r (k, v) VALUES (7777, 'while-down')", **S)                                        # 남은 복제본엔 쓸 수 있다
        assert err_code(lambda: cmd(c1, "INSERT INTO r (k, v) VALUES (7778, 'quorum')", insert_quorum=2, insert_quorum_timeout=3000, **S)) == 285   # TOO_FEW_LIVE_REPLICAS: 쿼럼 쓰기는 거부
        assert err_code(lambda: q(c1, "SELECT count() FROM dist")) == 279                                        # 샤드가 죽으면 분산 조회 실패
        assert q1(c1, "SELECT count() FROM dist", skip_unavailable_shards=1) == 55                              # 또는 부분 결과
        assert err_code(lambda: cmd(c1, "INSERT INTO dist SELECT 5000 + number, 'fg' FROM numbers(10)", distributed_foreground_insert=1, **S)) == 209
        cmd(c1, "INSERT INTO dist SELECT 6000 + number, 'bg-down' FROM numbers(10)", **S)                       # 비동기 큐엔 쌓인다
        assert q1(c1, "SELECT data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dist'") >= 1
    finally:
        subprocess.run(["docker", "start", CH2_CONTAINER], check=True, capture_output=True)
    c2 = connect(CH2, db)
    wait_for(lambda: q1(c1, "SELECT active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 'r'") == 2, timeout=90)
    cmd(c2, "SYSTEM SYNC REPLICA r")
    assert q(c2, "SELECT v FROM r WHERE k IN (7777, 7778) ORDER BY k") == [("while-down",)]                    # 죽어 있는 동안의 데이터를 따라온다 (쿼럼 실패분은 어디에도 없다)
    cmd(c1, "SYSTEM FLUSH DISTRIBUTED dist")
    assert q1(c1, "SELECT count() FROM dist WHERE v = 'bg-down'") == 10 and q1(c2, "SELECT count() FROM loc WHERE v = 'bg-down'") == 5
    cluster["c2"] = c2


def test_replicated_database_engine_replicates_ddl(cluster):
    c1, c2 = cluster["root"], connect(CH2)
    name = f"rdb_{uuid.uuid4().hex[:6]}"
    cmd(c1, f"CREATE DATABASE {name} ENGINE = Replicated('/clickhouse/databases/{name}', '{{shard}}', '{{replica}}')")
    cmd(c2, f"CREATE DATABASE {name} ENGINE = Replicated('/clickhouse/databases/{name}', '{{shard}}', '{{replica}}')")
    try:
        cmd(c1, f"CREATE TABLE {name}.t (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k")                     # ON CLUSTER 없이
        assert "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')" in q1(c2, f"SHOW CREATE TABLE {name}.t")   # 다른 노드에 같은 테이블, 경로는 uuid
        cmd(c1, f"INSERT INTO {name}.t VALUES (1)", **S)
        cmd(c2, f"SYSTEM SYNC REPLICA {name}.t")
        assert q1(c2, f"SELECT count() FROM {name}.t") == 1
    finally:
        cmd(c1, f"DROP DATABASE {name} SYNC")
        cmd(c2, f"DROP DATABASE IF EXISTS {name} SYNC")
