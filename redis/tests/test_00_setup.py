"""notes/00-setup.md 의 증거: 서버 버전/모드/모듈, RESP2 vs RESP3 와이어, redis-py 8 의 응답 형태, INFO/CONFIG, DB 번호, 단일 스레드."""
import socket
import threading
import time

import pytest
import redis

from conftest import HOST, PORT, fresh, redis_cli, unique


def test_versions_and_builtin_modules(r):
    srv = r.info("server")
    assert srv["redis_version"] == "8.12.2"
    assert srv["redis_mode"] == "standalone"
    assert srv["tcp_port"] == 6379                      # 컨테이너 안 포트. 호스트 매핑(16379) 은 docker 의 일
    assert srv["config_file"] == "/usr/local/etc/redis/redis.conf"
    assert srv["io_threads_active"] == 0                # io-threads 기본 1 = 메인 스레드만
    assert redis.__version__ == "8.2.1"
    # Redis 8 은 "One Redis": 예전 Stack 모듈이 공식 이미지에 내장돼 entrypoint 가 --loadmodule 로 싣는다. vectorset 은 코어 안(path 없음)
    mods = {m["name"]: m["path"] for m in r.module_list()}
    assert set(mods) == {"vectorset", "bf", "timeseries", "search", "ReJSON"}
    assert mods["vectorset"] == "" and mods["ReJSON"].endswith("rejson.so")
    assert r.command_count() > 400


def test_default_config_values(r):
    cfg = r.config_get("*")
    assert cfg["databases"] == "16"
    assert cfg["save"] == "3600 1 300 100 60 10000"     # RDB 스냅샷 규칙 (09장)
    assert cfg["appendonly"] == "no"                     # AOF 는 기본 꺼짐 (09장)
    assert cfg["maxmemory"] == "0" and cfg["maxmemory-policy"] == "noeviction"   # 한도 없음 + 꽉 차면 쓰기 거부 (07장)
    assert cfg["hz"] == "10"                             # 백그라운드 작업(만료, 클라이언트 점검) 주기 10/초
    assert cfg["protected-mode"] == "no" and cfg["bind"] == "0.0.0.0"   # 우리가 넣은 값 (호스트 포트는 127.0.0.1 에만 매핑)
    assert cfg["enable-debug-command"] == "yes"
    assert cfg["notify-keyspace-events"] == ""           # 06장
    # CONFIG SET 은 검증한다
    with pytest.raises(redis.ResponseError):
        r.config_set("maxmemory-policy", "no-such-policy")
    with pytest.raises(redis.ResponseError):
        r.config_set("databases", "32")                  # 기동 시에만 바꿀 수 있는 설정


def _send(sock, payload: bytes, n=4096, wait=0.1) -> bytes:
    sock.sendall(payload)
    time.sleep(wait)
    return sock.recv(n)


def test_resp_wire_format_resp2_then_hello3():
    """RESP 는 텍스트 기반. *<n>\\r\\n 배열 + $<len>\\r\\n 벌크 문자열로 명령을 보내고, 응답은 첫 바이트가 타입이다."""
    s = socket.create_connection((HOST, PORT), timeout=5)
    try:
        assert _send(s, b"*1\r\n$4\r\nPING\r\n") == b"+PONG\r\n"      # 단순 문자열 +
        assert _send(s, b"PING\r\n") == b"+PONG\r\n"                  # inline 명령도 받는다 (redis-cli 가 아닌 telnet 식)
        assert _send(s, b"*2\r\n$3\r\nGET\r\n$10\r\nlearn:nope\r\n") == b"$-1\r\n"   # RESP2 의 null 벌크
        assert _send(s, b"*1\r\n$8\r\nNOTACMD1\r\n").startswith(b"-ERR unknown command")   # 오류 -
        assert _send(s, b"*2\r\n$6\r\nEXISTS\r\n$10\r\nlearn:nope\r\n") == b":0\r\n"       # 정수 :
        # HELLO 3 으로 같은 연결을 RESP3 로 올리면 map(%), null(_), double(,) 같은 타입이 생긴다
        hello = _send(s, b"HELLO 3\r\n", n=65536, wait=0.3)
        assert hello.startswith(b"%7\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$6\r\n8.12.2\r\n$5\r\nproto\r\n:3\r\n")
        assert _send(s, b"*2\r\n$3\r\nGET\r\n$10\r\nlearn:nope\r\n") == b"_\r\n"
        assert _send(s, b"*2\r\n$6\r\nSTRLEN\r\n$10\r\nlearn:nope\r\n") == b":0\r\n"
    finally:
        s.close()


def test_redis_py_8_uses_resp3_on_the_wire_but_legacy_shapes(r, key):
    """redis-py 8 은 HELLO 3 으로 붙지만(서버가 resp=3 으로 봄) 고수준 메서드의 응답 형태는 RESP2 시절 그대로다.
    execute_command 로 직접 보내면 와이어 형태(중첩 배열) 가 그대로 올라온다."""
    assert r.client_info()["resp"] == "3"                # CLIENT INFO 는 문자열 필드
    assert r.client_info()["lib-name"] == "redis-py" and r.client_info()["lib-ver"] == "8.2.1"
    z = key("z")
    r.zadd(z, {"a": 1, "b": 2})
    # 고수준 메서드: protocol 에 상관없이 (member, score) 튜플 목록
    assert r.zrange(z, 0, -1, withscores=True) == [("a", 1.0), ("b", 2.0)]
    p2 = fresh(protocol=2)
    p3 = fresh(protocol=3)
    try:
        assert p2.client_info()["resp"] == "2" and p3.client_info()["resp"] == "3"
        assert p2.zrange(z, 0, -1, withscores=True) == [("a", 1.0), ("b", 2.0)]
        assert p3.zrange(z, 0, -1, withscores=True) == [["a", 1.0], ["b", 2.0]]      # protocol=3 을 명시하면 RESP3 형태
        # execute_command 는 변환 없이 와이어 그대로: RESP2 는 평탄한 문자열 배열, RESP3 은 (member, double) 쌍의 배열
        assert p2.execute_command("ZRANGE", z, 0, -1, "WITHSCORES") == ["a", "1", "b", "2"]
        assert r.execute_command("ZRANGE", z, 0, -1, "WITHSCORES") == [["a", 1.0], ["b", 2.0]]
        h2 = p2.execute_command("HELLO")                  # RESP2 연결에선 map 이 없어 평탄한 배열로 온다
        assert isinstance(h2, list) and dict(zip(h2[::2], h2[1::2]))["proto"] == 2
        assert r.execute_command("HELLO")["proto"] == 3
    finally:
        p2.close()
        p3.close()


def test_redis_cli_in_container_speaks_resp2(r):
    assert redis_cli("ping") == "PONG"
    # redis-cli 는 기본 RESP2 로 붙고, 붙어 있는 동안 CLIENT LIST 에 resp=2 로 보인다
    out = redis_cli("client", "info")
    assert "resp=2" in out and "cmd=client|info" in out


def test_databases_are_separate_keyspaces(r, key):
    k = key("db")
    r.set(k, "in-db0")
    other = fresh(db=1)
    try:
        assert other.client_info()["db"] == 1
        assert other.get(k) is None                      # db1 에서는 안 보인다
        other.set(k, "in-db1")
        assert r.get(k) == "in-db0"
        assert r.info("keyspace")["db1"]["keys"] >= 1     # INFO keyspace 는 키가 있는 DB 만 보여준다
        # SELECT 는 연결(클라이언트) 상태다. 같은 연결에서 바꾸면 그 뒤 명령이 다른 DB 로 간다
        other.execute_command("SELECT", 0)
        assert other.get(k) == "in-db0"
        other.execute_command("SELECT", 1)
        assert other.delete(k) == 1
        with pytest.raises(redis.ResponseError, match="DB index is out of range"):
            other.execute_command("SELECT", 16)
    finally:
        other.close()


def test_single_thread_one_slow_command_blocks_everyone(r):
    """명령 실행은 단일 스레드다. 한 클라이언트의 DEBUG SLEEP 0.5 동안 다른 클라이언트의 PING 도 기다린다."""
    slow = fresh()
    started = threading.Event()

    def sleeper():
        started.set()
        slow.execute_command("DEBUG", "SLEEP", 0.5)

    t = threading.Thread(target=sleeper)
    t.start()
    started.wait()
    time.sleep(0.05)                                       # sleeper 가 서버에 먼저 닿게
    t0 = time.monotonic()
    assert r.ping()
    waited = time.monotonic() - t0
    t.join()
    slow.close()
    assert waited > 0.3, waited                            # 0.5초 가까이 기다렸다 (0.05초 먼저 보냈으므로 ~0.45)
    # 평소 PING 은 1ms 수준
    t0 = time.monotonic()
    r.ping()
    assert time.monotonic() - t0 < 0.05


def test_key_naming_and_binary_safety(r, rb, key):
    k = key("bin")
    rb.set(k, b"\x00\xff\r\n")                             # 키/값은 바이너리 안전: 길이 접두 벌크라 어떤 바이트든 된다
    assert rb.get(k) == b"\x00\xff\r\n"
    # decode_responses=True 클라이언트는 utf-8 로 디코드하므로 바이너리 값엔 쓸 수 없다
    with pytest.raises(UnicodeDecodeError):
        r.get(k)
    r.set(k, "안녕")                                       # 문자열은 utf-8 로 인코드되어 바이트로 저장
    assert rb.get(k) == "안녕".encode() and r.strlen(k) == 6
    assert r.type(k) == "string" and r.type(unique("nope")) == "none"
