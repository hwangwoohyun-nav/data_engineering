"""14. ACL, 보안, 메모리 관리: 사용자/키 패턴/명령 카테고리/채널, ACL LOG/DRYRUN, 변경이 기존 연결에 미치는 영향, aclfile vs CONFIG REWRITE,
requirepass/protected-mode/protected configs, MEMORY USAGE/STATS/DOCTOR/PURGE, 단편화와 activedefrag, 출력 버퍼·프로토콜 한도.

단일 노드(16379) 만 쓴다. 단편화 실험은 ~250 MB 를 썼다 지운다. protected-mode 를 켜는 테스트는 컨테이너 안 redis-cli(loopback) 로 되돌린다.
"""
import random
import socket
import time

import pytest
import redis

from conftest import CONTAINER, docker, fresh, redis_cli, sh, wait_for

PREFIX = "learn:14:"
USER = "learn14_u"
DEFAULT_COBL = "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60"


def setuser(r, name, *rules):
    return r.execute_command("ACL", "SETUSER", name, *rules)


def as_user(name, password=None, **kw):
    return fresh(username=name, password=password, **kw)


@pytest.fixture(scope="module", autouse=True)
def acl_sandbox(r):
    for u in r.acl_users():
        if u.startswith("learn14_"):
            r.acl_deluser(u)
    yield
    redis_cli("config", "set", "protected-mode", "no")                         # 켜진 채 실패하면 호스트에서 못 끈다
    r.config_set("requirepass", "")
    r.config_set("client-output-buffer-limit", DEFAULT_COBL)
    r.config_set("proto-max-bulk-len", "512mb")
    for k, v in {"activedefrag": "no", "active-defrag-ignore-bytes": "100mb", "active-defrag-threshold-lower": 10, "active-defrag-cycle-min": 1}.items():
        r.config_set(k, v)
    for u in r.acl_users():
        if u.startswith("learn14_"):
            r.acl_deluser(u)
    pipe = r.pipeline(transaction=False)
    for k in r.scan_iter(PREFIX + "*", count=5000):
        pipe.unlink(k)
    pipe.execute()
    r.memory_purge()


def test_acl_user_keys_commands_channels(r):
    assert setuser(r, USER, "reset", "on", ">pw1", f"~{PREFIX}app:*", "+@read", "+set", "+@connection", "+acl|whoami", f"&{PREFIX}ch*") == "OK"
    u = r.acl_getuser(USER)
    assert u["flags"] == ["on", "sanitize-payload"] and len(u["passwords"][0]) == 64 and u["keys"] == [f"~{PREFIX}app:*"] and u["channels"] == [f"&{PREFIX}ch*"]
    assert u["categories"] == ["-@all", "+@read", "+@connection"] and u["commands"] == ["+set", "+acl|whoami"]   # 비밀번호는 SHA-256 으로만 저장, 명령은 -@all 에서 시작해 더한다
    line = [x for x in r.acl_list() if x.startswith(f"user {USER} ")][0]
    assert line.endswith(f"~{PREFIX}app:* resetchannels &{PREFIX}ch* -@all +@read +set +@connection +acl|whoami") and " on " in line and "#" in line
    c = as_user(USER, "pw1")
    assert c.acl_whoami() == USER and c.set(f"{PREFIX}app:a", 1) is True and c.get(f"{PREFIX}app:a") == "1"
    with pytest.raises(redis.exceptions.NoPermissionError, match="No permissions to access a key"):
        c.set(f"{PREFIX}other", 1)
    with pytest.raises(redis.exceptions.NoPermissionError, match="no permissions to run the 'del' command"):
        c.delete(f"{PREFIX}app:a")
    with pytest.raises(redis.exceptions.NoPermissionError, match="no permissions to run the 'publish' command"):   # @pubsub 은 @read 가 아니다
        c.publish(f"{PREFIX}ch1", 1)
    with pytest.raises(redis.exceptions.AuthenticationError, match="invalid username-password pair or user is disabled"):
        as_user(USER, "wrong").ping()
    # 카테고리: PING 은 @connection, ACL WHOAMI 는 @slow — '+@read' 만 준 사용자는 PING 도 못 한다
    info = r.execute_command("COMMAND", "INFO", "ping", "acl|whoami")
    assert info["ping"]["acl_categories"] == ["@fast", "@connection"] and "@read" not in info["acl|whoami"]["acl_categories"]
    setuser(r, "learn14_ro", "reset", "on", "nopass", "~*", "+@read")
    assert r.acl_dryrun("learn14_ro", "GET", "k") == "OK"
    assert "no permissions to run the 'ping' command" in r.acl_dryrun("learn14_ro", "PING")   # DRYRUN: 연결 없이 권한만 평가
    assert {"keys", "flushall", "debug", "config|set", "acl|setuser"} <= set(r.acl_cat("dangerous")) and len(r.acl_cat()) >= 20
    assert len(r.acl_genpass()) == 64 and len(r.acl_genpass(64)) == 16            # 기본 256 비트 → 16진수 64 자, 인자는 비트 수
    c.close()


def test_acl_log_records_denials(r):
    r.acl_log_reset()
    c = as_user(USER, "pw1")
    for _ in range(2):
        with pytest.raises(redis.exceptions.NoPermissionError):
            c.get(f"{PREFIX}secret")
    with pytest.raises(redis.exceptions.NoPermissionError):
        c.delete(f"{PREFIX}app:a")
    with pytest.raises(redis.exceptions.AuthenticationError):
        as_user(USER, "wrong").ping()
    log = {(e["reason"], e["object"]): e for e in r.acl_log()}
    assert log[("key", f"{PREFIX}secret")]["count"] == 2                        # 같은 (사용자, 이유, 대상, 연결) 은 한 항목에 count 로 쌓인다
    assert log[("command", "del")]["count"] == 1 and log[("command", "del")]["context"] == "toplevel" and log[("command", "del")]["username"] == USER
    auth = [e for (reason, _), e in log.items() if reason == "auth"][0]
    assert auth["object"] == "HELLO" and auth["username"] == USER              # redis-py 는 HELLO 3 AUTH 로 인증한다 (AUTH 명령이 아니다)
    assert isinstance(auth["client-info"], dict) and auth["client-info"]["cmd"] == "hello" and auth["client-info"]["lib-name"] == ""   # 인증 전이라 lib-name 은 아직 없다
    assert {"entry-id", "timestamp-created", "timestamp-last-updated", "age-seconds"} <= set(auth)
    assert r.acl_log_reset() is True and r.acl_log() == []
    c.close()


def test_acl_selectors_and_read_write_key_patterns(r):
    setuser(r, USER, f"(~{PREFIX}log:* +lpush)")                                 # 7.0+ selector: 이 키 패턴에서는 이 명령만 (루트 규칙과 OR)
    assert r.acl_getuser(USER)["selectors"] == [["commands", "-@all +lpush", "keys", f"~{PREFIX}log:*", "channels", ""]]
    c = as_user(USER, "pw1")
    assert c.lpush(f"{PREFIX}log:a", "x") == 1
    with pytest.raises(redis.exceptions.NoPermissionError):
        c.lpush(f"{PREFIX}app:a", "x")                                          # 루트: lpush 없음, selector: 키 불일치
    with pytest.raises(redis.exceptions.NoPermissionError):
        c.get(f"{PREFIX}log:a")                                                 # 루트: 키 불일치, selector: get 없음
    setuser(r, USER, f"%R~{PREFIX}ro:*", f"%W~{PREFIX}wo:*")                   # 7.0+ 읽기 전용/쓰기 전용 키 패턴
    r.set(f"{PREFIX}ro:1", 1)
    assert c.get(f"{PREFIX}ro:1") == "1" and c.set(f"{PREFIX}wo:1", 1) is True
    with pytest.raises(redis.exceptions.NoPermissionError):
        c.set(f"{PREFIX}ro:1", 2)
    with pytest.raises(redis.exceptions.NoPermissionError):
        c.get(f"{PREFIX}wo:1")
    c.close()


def test_acl_changes_vs_existing_connections(r):
    setuser(r, USER, "reset", "on", ">pw1", "~*", "+@all")
    c = as_user(USER, "pw1")
    assert c.ping() is True
    setuser(r, USER, ">pw2", "<pw1")                                            # 비밀번호 교체: 기존 연결은 그대로
    assert c.ping() is True
    with pytest.raises(redis.exceptions.AuthenticationError):
        as_user(USER, "pw1").ping()
    setuser(r, USER, "off")                                                     # off 도 기존 연결은 그대로, 새 인증만 거부
    assert c.ping() is True
    with pytest.raises(redis.exceptions.AuthenticationError, match="user is disabled"):
        as_user(USER, "pw2").ping()
    setuser(r, USER, "on", "resetchannels", f"&{PREFIX}ch*")
    s = as_user(USER, "pw2")
    ps = s.pubsub()
    ps.subscribe(f"{PREFIX}ch1")
    assert ps.get_message(timeout=2)["type"] == "subscribe" and r.pubsub_numsub(f"{PREFIX}ch1")[0][1] == 1
    setuser(r, USER, "resetchannels", f"&{PREFIX}zzz")                          # 채널 권한 축소 → 더는 허용되지 않는 채널을 구독 중인 연결은 끊긴다
    wait_for(lambda: r.pubsub_numsub(f"{PREFIX}ch1")[0][1] == 0, timeout=5, what="subscriber killed")
    assert s.ping() is True                                                     # 같은 사용자의 보통 연결은 산다
    with pytest.raises(redis.exceptions.NoPermissionError, match="No permissions to access a channel"):
        ps.get_message(timeout=1)                                               # redis-py 가 재연결해 다시 SUBSCRIBE 하다가 거부된다
    setuser(r, "learn14_tmp", "reset", "on", "nopass", "~*", "+@all")
    t = as_user("learn14_tmp")
    assert t.ping() is True and r.acl_deluser("learn14_tmp") == 1
    with pytest.raises(redis.exceptions.AuthenticationError):                   # DELUSER 는 그 사용자의 연결을 전부 끊는다 (재연결 시 인증 실패)
        t.ping()
    # redis-py 함정: acl_setuser(enabled=...) 기본값이 False → enabled=True 를 빼먹으면 사용자가 꺼진다
    assert r.acl_setuser(USER, passwords=["+pw3"]) is True
    assert r.acl_getuser(USER)["flags"][0] == "off"
    assert r.acl_setuser(USER, enabled=True) is True and r.acl_getuser(USER)["flags"][0] == "on"
    c.close()
    s.close()


def test_acl_persistence_aclfile_vs_config_rewrite(r):
    assert r.config_get("aclfile")["aclfile"] == ""
    with pytest.raises(redis.ResponseError, match="not configured to use an ACL file"):
        r.execute_command("ACL", "SAVE")                                        # aclfile 없이는 SAVE/LOAD 불가, 대신 CONFIG REWRITE 가 redis.conf 에 user 줄을 쓴다
    with pytest.raises(redis.ResponseError, match="Rewriting config file: Permission denied"):
        r.execute_command("CONFIG", "REWRITE")                                  # compose 가 redis.conf 를 :ro 로 마운트 → 사용자는 재시작하면 사라진다
    port = 6380
    d = f"/tmp/side-{port}"
    sh(f"[ -f {d}/pid ] && kill $(cat {d}/pid) && sleep 0.3; rm -rf {d} && mkdir -p {d} && touch {d}/users.acl && redis-server --port {port} --dir {d} --daemonize yes --protected-mode no --aclfile {d}/users.acl --save '' --logfile {d}/log --pidfile {d}/pid"
       f" && for i in $(seq 1 50); do redis-cli -p {port} ping >/dev/null 2>&1 && break; sleep 0.1; done")
    try:
        s = fresh(port=16380)
        setuser(s, "alice", "on", ">pw", "~a:*", "+@all")
        assert s.execute_command("ACL", "SAVE") == "OK"
        content = sh(f"cat {d}/users.acl")
        assert content.startswith("user alice on sanitize-payload #") and " ~a:* resetchannels +@all\n" in content and "user default on nopass" in content
        setuser(s, "bob", "on", ">pw")
        assert s.acl_users() == ["alice", "bob", "default"]
        assert s.execute_command("ACL", "LOAD") == "OK" and s.acl_users() == ["alice", "default"]   # LOAD 는 파일로 되돌린다 (저장 안 한 bob 은 사라짐)
        with pytest.raises(redis.ResponseError, match="running without a config file"):
            s.execute_command("CONFIG", "REWRITE")
        s.close()
    finally:
        sh(f"kill $(cat {d}/pid); true")                                     # requirepass 를 걸었어도 내려가게 pid 로


def test_requirepass_protected_mode_and_protected_configs(r):
    assert r.config_set("requirepass", "secret14") is True
    assert any(x.startswith("user default on sanitize-payload #") and x.endswith("~* &* +@all") for x in r.acl_list())   # requirepass = default 사용자의 비밀번호
    assert r.ping() is True                                                     # 기존 연결은 그대로
    with pytest.raises(redis.exceptions.AuthenticationError, match="HELLO must be called with the client already authenticated"):
        fresh().ping()
    assert fresh(password="secret14").ping() is True and fresh(username="default", password="secret14").ping() is True   # AUTH <pw> 는 default 사용자
    assert r.config_set("requirepass", "") is True and any(x.startswith("user default on nopass") for x in r.acl_list())
    # protected-mode: 비밀번호 없는 default 사용자 + loopback 이 아닌 '새' 연결을 거부한다 (기존 연결은 그대로)
    assert r.config_set("protected-mode", "yes") is True
    try:
        assert r.ping() is True
        with pytest.raises(redis.ResponseError, match="DENIED Redis is running in protected mode"):
            fresh().ping()                                                      # 호스트 → docker 브리지는 loopback 이 아니다
    finally:
        assert redis_cli("config", "set", "protected-mode", "no") == "OK"      # 컨테이너 안 loopback 은 허용
    assert fresh().ping() is True
    # enable-protected-configs no(기본): dir/dbfilename 같은 설정은 CONFIG SET 불가 (RCE 벡터 차단). 이 서버는 enable-debug-command yes 라 DEBUG 는 된다
    with pytest.raises(redis.ResponseError, match="can't set protected config"):
        r.config_set("dir", "/tmp")
    assert r.config_get("enable-protected-configs")["enable-protected-configs"] == "no" and r.config_get("enable-debug-command")["enable-debug-command"] == "yes"


def test_memory_usage_and_stats(r):
    r.set(f"{PREFIX}s", "hello")
    r.set(f"{PREFIX}s1", "x" * 1000)
    r.set(f"{PREFIX}i", 12345)
    assert 32 <= r.memory_usage(f"{PREFIX}s") <= 56 and 1030 <= r.memory_usage(f"{PREFIX}s1") <= 1100 and r.memory_usage(f"{PREFIX}i") < r.memory_usage(f"{PREFIX}s")   # 키 sds + robj + 값, 정수는 robj 안에 인코딩
    r.hset(f"{PREFIX}h", mapping={f"f{i}": "v" for i in range(100)})
    r.hset(f"{PREFIX}h2", mapping={f"f{i}": "v" for i in range(600)})
    small, big = r.memory_usage(f"{PREFIX}h", samples=0), r.memory_usage(f"{PREFIX}h2", samples=0)   # SAMPLES 0 = 전부 센다 (기본 5 개 표본)
    assert r.object("encoding", f"{PREFIX}h") == "listpack" and r.object("encoding", f"{PREFIX}h2") == "hashtable"
    assert small / 100 < 10 and big / 600 > 30                                 # listpack 은 필드당 ~8 바이트, hashtable 은 ~40 바이트 (hash-max-listpack-entries 512)
    st = r.memory_stats()
    assert {"peak.allocated", "total.allocated", "startup.allocated", "overhead.total", "dataset.bytes", "dataset.percentage", "keys.count", "keys.bytes-per-key",
            "fragmentation", "fragmentation.bytes", "allocator.allocated", "allocator.active", "allocator.resident", "allocator-fragmentation.ratio", "rss-overhead.ratio"} <= set(st)
    assert st["keys.count"] == r.dbsize() and st["dataset.bytes"] + st["overhead.total"] == st["total.allocated"]
    with pytest.raises(NotImplementedError):
        r.memory_doctor()                                                       # 사람용 보고서라 redis-py 가 막아 둠
    assert r.execute_command("MEMORY", "DOCTOR").startswith("Hi Sam")
    assert r.memory_purge() is True                                             # jemalloc 의 dirty page 를 OS 에 돌려준다


def test_fragmentation_and_active_defrag(r):
    m = r.info("memory")
    assert m["mem_allocator"].startswith("jemalloc") and r.config_get("activedefrag")["activedefrag"] == "no"
    random.seed(14)
    pipe = r.pipeline(transaction=False)
    for i in range(300_000):
        pipe.set(f"{PREFIX}frag:{i}", "x" * random.randint(200, 1200))        # 크기가 제각각인 값
        if i % 10_000 == 9_999:
            pipe.execute()
    pipe.execute()
    filled = r.info("memory")
    assert float(filled["allocator_frag_ratio"]) < 1.1
    pipe = r.pipeline(transaction=False)
    for i in range(0, 300_000, 2):                                              # 하나 걸러 지우면 jemalloc 의 페이지에 구멍이 남는다
        pipe.unlink(f"{PREFIX}frag:{i}")
        if i % 20_000 == 19_998:
            pipe.execute()
    pipe.execute()
    wait_for(lambda: r.info("memory")["lazyfree_pending_objects"] == 0)
    holed = r.info("memory")
    assert holed["used_memory"] < filled["used_memory"] * 0.6                   # 논리 사용량은 반으로
    assert float(holed["allocator_frag_ratio"]) > 1.5 and holed["allocator_frag_bytes"] > 50 * 2**20   # 할당기 안 단편화 (active/allocated)
    assert float(holed["mem_fragmentation_ratio"]) > 1.5                        # RSS/used
    r.config_set("active-defrag-ignore-bytes", "1mb")                           # 기본 100mb: 단편화 바이트가 이보다 작으면 안 한다
    r.config_set("active-defrag-threshold-lower", 5)                            # 기본 10 (%)
    r.config_set("active-defrag-cycle-min", 25)                                 # CPU 를 더 쓰게
    r.config_set("activedefrag", "yes")
    wait_for(lambda: float(r.info("memory")["allocator_frag_ratio"]) < 1.1, timeout=60, interval=1, what="defrag")
    after = r.info("memory")
    stats = r.info("stats")
    assert stats["active_defrag_hits"] > 10_000 and stats["active_defrag_key_hits"] > 10_000   # 값을 새 자리로 옮긴(복사한) 횟수
    assert abs(after["used_memory"] - holed["used_memory"]) < holed["used_memory"] * 0.05   # 논리 사용량은 그대로
    assert float(after["mem_fragmentation_ratio"]) > 1.5                        # RSS 는 바로 안 줄어든다: 할당기가 비운 페이지를 OS 에 돌려주는 건 따로(decay/MEMORY PURGE)
    r.config_set("activedefrag", "no")


def test_output_buffer_and_protocol_limits(r):
    with pytest.raises(redis.ResponseError, match="must be between 1048576 and"):
        r.config_set("proto-max-bulk-len", 1000)                                # 최소 1 MB
    r.config_set("proto-max-bulk-len", 1_048_576)
    try:
        s = socket.create_connection(("127.0.0.1", 16379), timeout=3)
        s.sendall(b"*3\r\n$3\r\nSET\r\n$10\r\nlearn:14:b\r\n$2000000\r\n")        # 2 MB 벌크 길이 선언만
        assert s.recv(200) == b"-ERR Protocol error: invalid bulk length\r\n" and s.recv(10) == b""   # 오류 뒤 서버가 끊는다
        s.close()
        c = fresh()
        with pytest.raises(redis.ConnectionError):                              # redis-py 는 쓰는 도중 끊겨 Broken pipe 를 본다 (서버 오류 문장은 못 본다)
            c.set(f"{PREFIX}big", "x" * 2_000_000)
        assert c.ping() is True
        c.close()
    finally:
        r.config_set("proto-max-bulk-len", "512mb")
    assert r.config_get("client-output-buffer-limit")["client-output-buffer-limit"] == DEFAULT_COBL   # normal 무제한, replica 256mb/64mb 60s, pubsub 32mb/8mb 60s
    r.config_set("client-output-buffer-limit", "pubsub 200000 0 0")             # <class> <hard> <soft> <soft seconds>
    try:
        sub = fresh()
        ps = sub.pubsub()
        ps.subscribe(f"{PREFIX}flood")
        assert ps.get_message(timeout=2)["type"] == "subscribe"
        d0 = r.info("stats")["client_output_buffer_limit_disconnections"]
        r.publish(f"{PREFIX}flood", "y" * 30_000)                              # 소켓 버퍼가 받아 주는 동안은 omem 에 안 쌓인다
        time.sleep(0.2)
        assert r.pubsub_numsub(f"{PREFIX}flood")[0][1] == 1
        r.publish(f"{PREFIX}flood", "y" * 500_000)                             # 한 번에 hard limit 초과 → 즉시 끊는다
        wait_for(lambda: r.pubsub_numsub(f"{PREFIX}flood")[0][1] == 0, timeout=5, what="subscriber dropped")
        assert r.info("stats")["client_output_buffer_limit_disconnections"] == d0 + 1
        assert "scheduled to be closed ASAP for overcoming of output buffer limits" in docker("logs", "--since", "30s", CONTAINER)
        seen = [m["type"] for m in (ps.get_message(timeout=1) for _ in range(3)) if m]
        assert seen in (["message", "subscribe"], ["subscribe"])               # 먼저 보낸 30 KB 는 소켓에 있었다면 오고(서버가 끊으며 RST 를 보내면 그것도 사라진다),
        assert r.pubsub_numsub(f"{PREFIX}flood")[0][1] == 1                      # 500 KB 는 없다: 끊긴 걸 알아챈 redis-py 가 조용히 재연결해 다시 SUBSCRIBE 한 응답만 온다. 그 사이 메시지는 유실
        ps.close()
        sub.close()
    finally:
        r.config_set("client-output-buffer-limit", DEFAULT_COBL)
