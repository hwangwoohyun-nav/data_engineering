"""10. 복제: REPLICAOF / 전체·부분 재동기 / WAIT / 읽기 전용 복제본 / FAILOVER.

Sentinel 이 관리하는 HA 스택을 건드리지 않으려고, 단일 노드(learn-redis, 컨테이너 안 6379) 의 복제본을 같은 컨테이너 안에
보조 서버(6380~6382, 호스트 16380~16382) 로 띄워 실험한다. 모듈이 끝나면 단일 노드를 반드시 마스터로 되돌린다.
"""
import time

import pytest
import redis

from conftest import fresh, sh, side_server, side_stop, wait_for

PREFIX = "learn:10:"
MASTER = ("127.0.0.1", 6379)                                                  # 컨테이너 안에서 본 단일 노드


def stats(c):
    s = c.info("stats")
    return {k: s[k] for k in ("sync_full", "sync_partial_ok", "sync_partial_err")}


def repl(c):
    return c.info("replication")


def linked(c):
    return wait_for(lambda: repl(c)["master_link_status"] == "up", timeout=15, what="master_link_status up")


def replica(port, *opts, keep=False):
    side_server(port, "--replicaof", *map(str, MASTER), "--save", "'3600 1'", *opts, keep=keep)   # save 포인트가 있어야 SHUTDOWN 이 RDB 를 남긴다
    c = fresh(port=10000 + port)
    linked(c)
    return c


@pytest.fixture(scope="module", autouse=True)
def replication_sandbox(r):
    r.config_set("repl-diskless-sync-delay", 0)                              # 기본 5초: 복제본이 더 오길 기다리는 시간
    yield
    r.replicaof("NO", "ONE")                                                 # 실패해도 단일 노드는 마스터로
    for port in (6380, 6381, 6382):
        side_stop(port)
    r.config_set("repl-diskless-sync-delay", 5)
    r.config_set("min-replicas-to-write", 0)
    for k in r.scan_iter(PREFIX + "*"):
        r.delete(k)


def test_attach_replica_full_sync_and_info_role(r):
    s0 = stats(r)
    assert repl(r)["role"] == "master" and repl(r)["connected_slaves"] == 0
    rep = replica(6380)
    assert stats(r)["sync_full"] == s0["sync_full"] + 1                     # 처음 붙는 복제본은 전체 동기(RDB 전송)
    log = sh("cat /tmp/side-6380/log")
    assert "Partial resynchronization not possible (no cached master)" in log and "PSYNC is not possible, initialize RDB channel" in log   # 8.x: RDB 는 별도 채널로
    assert "receiving streamed RDB from master with EOF to disk" in log and "MASTER <-> REPLICA sync: Finished with success" in log   # diskless 전송, 복제본은 디스크에 받는다
    m, s = repl(r), repl(rep)
    assert m["master_replid"] == s["master_replid"] and s["master_replid2"] == 0 and s["second_repl_offset"] == -1
    assert m["connected_slaves"] == 1 and m["slave0"]["port"] == 6380 and m["slave0"]["state"] == "online"
    assert s["master_host"] == "127.0.0.1" and s["master_port"] == 6379 and s["master_link_status"] == "up" and s["slave_read_only"] == 1
    assert m["repl_backlog_active"] == 1 and m["repl_backlog_size"] == 1024 * 1024   # 부분 재동기용 링 버퍼 (기본 1mb)
    assert r.role()[0] == "master" and r.role()[2][0][:2] == ["127.0.0.1", "6380"]
    assert rep.role()[:4] == ["slave", "127.0.0.1", 6379, "connected"]


def test_async_replication_and_wait(r):
    rep = fresh(port=16380)
    k = PREFIX + "w"
    assert r.set(k, "v") is True                                             # OK 는 마스터 메모리 기준
    assert r.wait(1, 1000) == 1 and rep.get(k) == "v"                        # WAIT 가 1 을 돌려줘야 복제본 1 개가 받은 것
    assert r.wait(2, 300) == 1                                               # 복제본이 2 개가 안 되면 timeout 뒤 받은 수(1) 를 돌려준다
    with pytest.raises(redis.ResponseError, match="WAITAOF cannot be used when numlocal is set but appendonly is disabled"):
        r.execute_command("WAITAOF", 1, 0, 0)
    assert r.execute_command("WAITAOF", 0, 1, 300) == [0, 0]                 # 복제본도 AOF 가 꺼져 있으면 fsync 확인은 0
    # 복제 스트림은 마스터가 보낸 명령 그대로다 — 복제본의 offset 이 마스터와 같아진다
    assert wait_for(lambda: repl(rep)["slave_repl_offset"] == repl(r)["master_repl_offset"], timeout=5)


def test_replica_is_read_only_and_local_writes_do_not_propagate(r):
    rep = fresh(port=16380)
    with pytest.raises(redis.ReadOnlyError, match="You can't write against a read only replica"):
        rep.set(PREFIX + "ro", 1)
    rep.config_set("replica-read-only", "no")
    try:
        assert rep.set(PREFIX + "local", 1) is True and r.exists(PREFIX + "local") == 0   # 복제본 로컬 쓰기는 마스터로 안 간다 (권장 안 함)
    finally:
        rep.config_set("replica-read-only", "yes")


def test_gentle_restart_partial_resync_but_backlog_overflow_full_sync(r):
    rep = fresh(port=16380)
    s0 = stats(r)
    rep.shutdown()                                                           # save 포인트가 있어 RDB 에 replid/offset 을 남긴다
    r.set(PREFIX + "while-down", 1)
    rep = replica(6380, keep=True)
    assert stats(r)["sync_partial_ok"] == s0["sync_partial_ok"] + 1 and rep.get(PREFIX + "while-down") == "1"
    assert "Successful partial resynchronization with master" in sh("cat /tmp/side-6380/log")

    rep.shutdown()
    p = r.pipeline(transaction=False)
    for _ in range(30):
        p.set(PREFIX + "big", "x" * 100_000)                                 # 3 MB > backlog 1 MB
    p.execute()
    rep = replica(6380, keep=True)
    s1 = stats(r)
    assert s1["sync_partial_err"] == s0["sync_partial_err"] + 1 and s1["sync_full"] == s0["sync_full"] + 1   # 백로그를 넘어선 만큼 끊겼으면 전체 동기
    assert rep.get(PREFIX + "big") == "x" * 100_000
    r.delete(PREFIX + "big")

    sh("kill -9 $(cat /tmp/side-6380/pid)")                                  # 비정상 종료
    r.set(PREFIX + "after-kill", 1)
    rep = replica(6380, keep=True)
    assert stats(r)["sync_partial_ok"] == s1["sync_partial_ok"] + 1          # 전체 동기 때 디스크에 쓴 RDB 에도 replid/offset 이 있어 부분 재동기가 된다
    assert rep.get(PREFIX + "after-kill") == "1"


def test_min_replicas_to_write_noreplicas(r):
    r.config_set("min-replicas-to-write", 2)                                 # 복제본은 1 개
    try:
        with pytest.raises(redis.ResponseError, match="NOREPLICAS Not enough good replicas to write"):
            r.set(PREFIX + "nr", 1)
        assert r.get(PREFIX + "w") == "v"                                    # 읽기는 된다
    finally:
        r.config_set("min-replicas-to-write", 0)
    assert r.set(PREFIX + "nr", 1) is True


def test_replica_serve_stale_data_no(r):
    rep = fresh(port=16380)
    rep.config_set("replica-serve-stale-data", "no")
    try:
        rep.replicaof("127.0.0.1", 6399)                                     # 없는 마스터 → 링크 down
        with pytest.raises(redis.exceptions.MasterDownError, match="Link with MASTER is down and replica-serve-stale-data is set to 'no'"):
            rep.get(PREFIX + "w")
        assert repl(rep)["master_link_status"] == "down"                     # INFO 는 된다
        s0 = stats(r)
        rep.replicaof(*MASTER)
        linked(rep)
        assert stats(r)["sync_partial_ok"] == s0["sync_partial_ok"] + 1      # 다른 마스터로 바꿨다 돌아와도 replid 가 같으면 부분 재동기
        assert rep.get(PREFIX + "w") == "v"
    finally:
        rep.config_set("replica-serve-stale-data", "yes")


def test_chained_replica_and_coordinated_failover(r):
    rep = fresh(port=16380)
    side_server(6381, "--replicaof", "127.0.0.1", "6380")                   # 6381 → 6380 → 6379 (sub-replica)
    rep2 = fresh(port=16381)
    linked(rep2)
    r.set(PREFIX + "chain", 1)
    assert r.wait(2, 500) == 1                                               # WAIT 는 직접 붙은 복제본만 센다
    assert wait_for(lambda: rep2.get(PREFIX + "chain") == "1", timeout=5)   # 그래도 같은 스트림이 흘러간다
    assert repl(rep)["connected_slaves"] == 1 and rep.role()[0] == "slave"

    side_server(6382, "--replicaof", "127.0.0.1", "6379")                   # 옛 마스터의 두 번째 직접 복제본
    rep3 = fresh(port=16382)
    linked(rep3)
    old_replid, old_offset = repl(r)["master_replid"], repl(r)["master_repl_offset"]
    try:
        assert r.execute_command("FAILOVER", "TO", "127.0.0.1", "6380", "TIMEOUT", 5000) == "OK"   # 쓰기 멈춤 → 복제본 따라잡기 → 역할 교대
        wait_for(lambda: rep.role()[0] == "master" and r.role()[0] == "slave", timeout=10, what="failover")
        assert repl(r)["master_failover_state"] == "no-failover" and r.role()[1:4] == ["127.0.0.1", 6380, "connected"]
        n = repl(rep)
        assert n["master_replid"] != old_replid and n["master_replid2"] == old_replid and n["second_repl_offset"] == old_offset + 1   # 새 역사 + 옛 id 기억
        assert repl(rep3)["master_port"] == 6379 and repl(rep2)["master_port"] == 6380   # 다른 복제본은 안 건드린다: 6382 는 옛 마스터(이제 복제본) 밑의 체인이 된다 → 수동 REPLICAOF 필요
        assert rep.set(PREFIX + "new", 1) is True and rep.wait(1, 1000) >= 1 and r.get(PREFIX + "new") == "1"
        with pytest.raises(redis.ReadOnlyError):
            r.set(PREFIX + "old", 1)                                        # 옛 마스터는 읽기 전용 복제본
        assert stats(rep)["sync_partial_ok"] >= 1                           # 옛 마스터는 replid2 덕에 부분 재동기로 붙었다
    finally:
        r.replicaof("NO", "ONE")
        rep.replicaof(*MASTER)
        linked(rep)
    assert r.role()[0] == "master" and rep.role()[0] == "slave" and r.get(PREFIX + "new") == "1"
    side_stop(6381)
    side_stop(6382)
