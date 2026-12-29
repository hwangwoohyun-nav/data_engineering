"""08. 트랜잭션(MULTI/EXEC/WATCH), Lua 스크립트(EVAL), Functions(FCALL).

- MULTI 는 큐잉, EXEC 가 한 번에 실행. 큐잉 오류는 EXECABORT(전체 취소), 실행 오류는 나머지 실행(롤백 없음).
- WATCH 는 낙관적 락 — 8.4 SET IFEQ/DELEX 가 단일 키 CAS 를 대신한다.
- EVAL 은 원자적이고 서버를 막는다(BUSY/SCRIPT KILL). 캐시는 휘발, 효과만 복제된다. Functions 는 DB 의 일부(RDB/복제).
"""
import socket
import threading
import time

import pytest
import redis

from conftest import CONTAINER, HA_PORTS, HOST, PORT, current_master_port, docker, fresh, wait_for


def raw_client():
    """MULTI 상태는 연결에 붙으므로 단일 연결 + 응답 콜백 없이(QUEUED 를 그대로 보려고) 쓴다."""
    c = fresh(single_connection_client=True)
    c.response_callbacks.clear()
    return c


def test_multi_exec_queues_and_runtime_error_does_not_roll_back(r, key):
    c = raw_client()
    s, n = key("s"), key("n")
    assert c.execute_command("MULTI") == "OK"
    assert c.execute_command("SET", s, "abc") == "QUEUED" and c.execute_command("LPOP", s) == "QUEUED"
    assert c.execute_command("INCR", n) == "QUEUED"
    with pytest.raises(redis.ResponseError, match="WATCH inside MULTI is not allowed"):
        c.execute_command("WATCH", n)
    res = c.execute_command("EXEC")                                          # 실행 오류는 그 자리에 에러 객체, 나머지는 실행
    assert res[0] == "OK" and isinstance(res[1], redis.ResponseError) and "WRONGTYPE" in str(res[1]) and res[2] == 1
    assert r.get(s) == "abc" and r.get(n) == "1"                            # 롤백 없음
    c.execute_command("MULTI"); c.execute_command("INCR", n)
    assert c.execute_command("DISCARD") == "OK" and r.get(n) == "1"
    c.close()

    # redis-py pipeline(transaction=True) = MULTI … EXEC 한 번에 전송. 실행 오류는 execute() 가 첫 오류를 raise(기본) 하거나 목록에 섞는다
    p = r.pipeline()
    p.set(s, "abc"); p.lpop(s); p.incr(n)
    with pytest.raises(redis.ResponseError, match="Command # 2 .*WRONGTYPE"):
        p.execute()
    assert r.get(n) == "2"                                                  # raise 했어도 트랜잭션은 실행됐다
    p = r.pipeline()
    p.set(s, "abc"); p.lpop(s); p.incr(n)
    out = p.execute(raise_on_error=False)
    assert out[0] is True and isinstance(out[1], redis.ResponseError) and out[2] == 3


def test_queue_time_error_aborts_the_whole_transaction(r, key):
    c = raw_client()
    s, n = key("s"), key("n")
    r.set(s, "old")
    c.execute_command("MULTI")
    c.execute_command("SET", s, "new")
    with pytest.raises(redis.ResponseError, match="wrong number of arguments"):
        c.execute_command("INCR", n, "b", "c")                               # 문법 오류는 큐잉 시점에 즉시 에러
    assert c.execute_command("INCR", n) == "QUEUED"                         # 그 뒤 명령은 계속 큐잉되지만
    with pytest.raises(redis.exceptions.ExecAbortError, match="Transaction discarded because of previous errors"):
        c.execute_command("EXEC")                                            # EXEC 는 전체를 버린다
    assert r.get(s) == "old" and not r.exists(n)
    c.close()
    p = r.pipeline()
    p.set(s, "new"); p.execute_command("INCR", n, "b", "c"); p.incr(n)
    with pytest.raises(redis.ResponseError, match="Command # 2 .*wrong number of arguments"):
        p.execute()                                                          # redis-py 는 큐잉 오류를 먼저 보고한다
    assert r.get(s) == "old" and not r.exists(n)


def test_watch_optimistic_lock_and_cas_alternatives(r, key):
    k, other = key("w"), key("o")
    r.set(k, 10)
    p = r.pipeline()                                                         # WATCH 는 전용 연결 — pipeline 이 즉시 모드로 잡는다
    p.watch(k)
    v = int(p.get(k))
    fresh().incr(k)                                                          # 다른 클라이언트가 그 사이에 수정
    p.multi(); p.set(k, v + 1)
    with pytest.raises(redis.WatchError):
        p.execute()                                                          # EXEC 가 nil → WatchError
    assert r.get(k) == "11"                                                  # 내 SET 은 안 들어갔다
    p = r.pipeline(); p.watch(k); v = int(p.get(k)); p.multi(); p.set(k, v + 1)
    assert p.execute() == [True] and r.get(k) == "12"                       # 아무도 안 건드리면 성공

    def incr_by_cas(pipe):                                                   # redis-py transaction(): WatchError 면 재시도
        cur = int(pipe.get(other) or 0)                                      # WATCH 뒤의 pipe 는 즉시 실행 모드
        pipe.multi()                                                         # multi() 를 빼먹으면 SET 도 즉시 실행되고 execute() 가 멈춘다
        pipe.set(other, cur + 1)
    r.delete(other)
    assert r.transaction(incr_by_cas, other) == [True] and r.get(other) == "1"

    r.set(k, 1, px=200)
    p = r.pipeline(); p.watch(k); time.sleep(0.4); p.multi(); p.set(other, 9)
    with pytest.raises(redis.WatchError):
        p.execute()                                                          # 만료(6.0.9+)/eviction 도 "수정" 이다

    # 8.4: 단일 키 CAS 는 WATCH 없이 SET IFEQ / DELEX
    r.set(k, "v1")
    assert r.set(k, "v2", ifeq="v1") is True and r.set(k, "v3", ifeq="v1") is None and r.get(k) == "v2"
    assert r.execute_command("DELEX", k, "IFEQ", "nope") == 0 and r.execute_command("DELEX", k, "IFEQ", "v2") == 1


def test_eval_keys_argv_and_type_conversion(r, key):
    k = key("e")
    assert r.eval("return {KEYS[1], ARGV[1], #KEYS, #ARGV}", 1, k, "a", "b") == [k, "a", 1, 2]
    assert r.eval("return {1, 2, 3.7, somekey='v', 'foo', nil, 'bar'}", 0) == [1, 2, 3, "foo"]   # float 절삭, 연관 키 탈락, nil 에서 끊김
    assert r.eval("return 'x'", 0) == "x" and r.eval("return {ok='FINE'}", 0) == "FINE"
    assert r.eval("return false", 0) is None                                 # false → nil
    with pytest.raises(redis.ResponseError, match="^MYERR nope"):
        r.eval("return {err='MYERR nope'}", 0)
    with pytest.raises(redis.ResponseError, match="Attempt to modify a readonly table"):
        r.eval("x = 1", 0)                                                   # 전역 변수 금지 (8.x 메시지)
    with pytest.raises(redis.ResponseError, match="value is not an integer.*script: [0-9a-f]{40}"):
        r.eval(f"redis.call('SET', KEYS[1], 'abc') return redis.call('INCR', KEYS[1])", 1, k)   # call 오류는 그대로 클라이언트로
    assert r.eval("local x = redis.pcall('INCR', KEYS[1]) return {type(x), x['err']}", 1, k) == ["table", "ERR value is not an integer or out of range"]
    assert r.eval("redis.call('SELECT', 3) return redis.call('DBSIZE') >= 0 and 1 or 0", 0) == 1
    assert r.client_info()["db"] == 0                                        # 스크립트 안 SELECT 는 호출 연결에 안 샌다
    assert r.eval("return redis.call('GET', KEYS[1])", 1, key("none")) is None
    assert r.eval("return cjson.encode({a=1,b={1,2}})", 0) == '{"a":1,"b":[1,2]}'
    assert r.eval("return {struct.unpack('>I', struct.pack('>I', 258))}", 0) == [258, 5]
    assert r.eval("return {redis.REDIS_VERSION, tostring(redis.REDIS_VERSION_NUM)}", 0) == [r.info("server")["redis_version"], str(0x080C02)]

    # RESP3: 스크립트 안 redis.setresp(3) 은 call 응답 형태, 클라이언트 HELLO 3 은 반환 형태를 바꾼다
    assert r.eval("redis.setresp(3) local h = redis.call('HGETALL', KEYS[1]) return type(h['map'])", 1, key("h")) == "table"
    r3 = fresh(protocol=3)
    assert r3.eval("return {map={a=1}}", 0) == {"a": 1} and r3.eval("return {double=1.5}", 0) == 1.5 and r3.eval("return nil", 0) is None
    r2 = fresh(protocol=2)
    assert r2.eval("return {map={a=1}}", 0) == ["a", 1]                      # RESP2 연결엔 평평한 배열로 내려간다
    # 단 Lua true 는 RESP3 연결에서도 Boolean 이 아니라 정수 1 (문서와 다름) — 원시 응답으로 확인
    s = socket.create_connection((HOST, PORT), timeout=5)
    s.sendall(b"HELLO 3\r\n"); time.sleep(0.2); s.recv(65536)
    s.sendall(b"EVAL \"return true\" 0\r\n"); time.sleep(0.2)
    assert s.recv(64) == b":1\r\n"
    s.close()
    assert r3.eval("return true", 0) == 1 and r2.eval("return true", 0) == 1


def test_script_cache_evalsha_and_redis_py_script(r, key):
    n = key("n")
    sha = r.script_load("return redis.call('INCR', KEYS[1])")
    assert r.script_exists(sha) == [True] and r.evalsha(sha, 1, n) == 1
    with pytest.raises(redis.exceptions.NoScriptError):
        r.evalsha("f" * 40, 1, n)
    before = r.info("memory")["number_of_cached_scripts"]
    r.eval("return 'another'", 0)
    assert r.info("memory")["number_of_cached_scripts"] == before + 1      # EVAL 도 캐시에 넣는다 (동적 생성 스크립트는 안티패턴)

    script = r.register_script("return redis.call('INCR', KEYS[1])")       # redis-py Script: NOSCRIPT 면 SCRIPT LOAD 후 재시도
    assert script.sha == sha and script(keys=[n]) == 2
    r.script_flush()
    assert r.script_exists(sha) == [False] and script(keys=[n]) == 3 and r.script_exists(sha) == [True]
    r.script_flush()
    p = r.pipeline()
    script(keys=[n], client=p); p.incr(n)
    assert p.execute() == [4, 5] and r.script_exists(sha) == [True]         # 파이프라인에선 실행 전에 미리 SCRIPT LOAD

    r.script_flush()
    c = raw_client()
    c.execute_command("MULTI")
    assert c.execute_command("EVALSHA", sha, 1, n) == "QUEUED"               # 큐잉 때는 캐시를 안 본다
    res = c.execute_command("EXEC")
    assert isinstance(res[0], redis.exceptions.NoScriptError) and r.get(n) == "5"     # EXEC 안에서 NOSCRIPT — 트랜잭션은 "성공" 했다
    c.close()


def test_busy_script_and_script_kill(r, restore_config):
    restore_config("busy-reply-threshold")
    r.config_set("busy-reply-threshold", 100)                                # = lua-time-limit (alias), 기본 5000ms
    assert r.config_get("lua-time-limit") == {"lua-time-limit": "100"}
    spin = "local s = redis.call('TIME')[1] while redis.call('TIME')[1] - s < 2 do end return 1"
    result = {}

    def run(script):
        try:
            result["value"] = fresh().eval(script, 0)
        except redis.ResponseError as e:
            result["error"] = str(e)

    t = threading.Thread(target=run, args=(spin,)); t.start(); time.sleep(0.4)
    with pytest.raises(redis.ResponseError, match="BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE"):
        r.ping()                                                             # 임계 뒤엔 다른 클라이언트에 BUSY (스크립트는 계속 돈다)
    assert r.script_kill() is True; t.join()
    assert "Script killed by user with SCRIPT KILL" in result["error"]

    result.clear()
    t = threading.Thread(target=run, args=("redis.call('INCR', 'learn:busy') " + spin,)); t.start(); time.sleep(0.4)
    with pytest.raises(redis.ResponseError, match="UNKILLABLE Sorry the script already executed write commands"):
        r.script_kill()                                                      # 쓰기를 한 스크립트는 원자성 때문에 못 죽인다 → 끝나길 기다리거나 SHUTDOWN NOSAVE
    with pytest.raises(redis.ResponseError, match="BUSY"):
        r.get("learn:busy")
    t.join()
    assert result["value"] == 1 and r.delete("learn:busy") == 1


def test_script_flags_no_writes_and_allow_oom(r, key, restore_config):
    k = key("f")
    with pytest.raises(redis.ResponseError, match="Write commands are not allowed from read-only scripts"):
        r.eval_ro("return redis.call('SET', KEYS[1], 1)", 1, k)             # 셔뱅 없는 스크립트: 실제 쓰기 시점에 거부
    with pytest.raises(redis.ResponseError, match=r"Can not execute a script with write flag using \*_ro command"):
        r.eval_ro("#!lua\nreturn redis.call('GET', KEYS[1])", 1, k)        # 셔뱅만 있으면 기본 플래그 = 쓰기 가능 → 실행 전 거부
    assert r.eval_ro("#!lua flags=no-writes\nreturn redis.call('GET', KEYS[1])", 1, k) is None
    for cmd in ("redis.call('SET', KEYS[1], 1)", "redis.call('PUBLISH', 'c', 'm')"):
        with pytest.raises(redis.ResponseError, match="Write commands are not allowed"):
            r.eval("#!lua flags=no-writes\nreturn " + cmd, 1, k)             # PUBLISH 도 스크립트에선 쓰기 취급

    restore_config("maxmemory")
    r.config_set("maxmemory", r.info("memory")["used_memory"] - 100_000)
    try:
        with pytest.raises(redis.OutOfMemoryError, match="script: [0-9a-f]{40}"):
            r.eval("return redis.call('SET', KEYS[1], 1)", 1, k)            # 셔뱅 없음: 첫 쓰기 명령에서 OOM
        with pytest.raises(redis.OutOfMemoryError):
            r.eval("#!lua\nreturn redis.call('GET', KEYS[1])", 1, k)        # 셔뱅 기본 플래그: 읽기만 해도 실행 전에 거부
        assert r.eval("#!lua flags=no-writes\nreturn redis.call('GET', KEYS[1])", 1, k) is None
        assert r.eval("#!lua flags=allow-oom\nreturn redis.call('SET', KEYS[1], 1)", 1, k) == "OK"
        assert r.eval("redis.call('DEL', KEYS[1]) return redis.call('SET', KEYS[2], 1)", 2, k, key("f2")) == "OK"   # 첫 쓰기가 메모리를 안 늘리면(DEL) 끝까지 허용
    finally:
        r.config_set("maxmemory", 0)


def test_effects_replication_and_scripts_on_replica(ha):
    mp = current_master_port()
    m = fresh(port=mp)
    rep = fresh(port=[p for p in HA_PORTS if p != mp][0])
    a, b, c = (f"learn:08:{x}" for x in "abc")
    try:
        assert m.eval("""
            local t = redis.call('TIME')                                     -- 비결정적 명령 뒤 쓰기도 허용 (효과 복제)
            redis.call('SET', KEYS[1], ARGV[1])
            redis.set_repl(redis.REPL_NONE)
            redis.call('SET', KEYS[2], ARGV[2])                              -- 이 효과는 복제본/AOF 로 안 보낸다
            redis.set_repl(redis.REPL_ALL)
            redis.call('SET', KEYS[3], t[1])
            return 1""", 3, a, b, c, 1, 2) == 1
        assert m.wait(1, 2000) >= 1
        assert m.mget(a, b, c)[:2] == ["1", "2"] and rep.mget(a, b, c)[1] is None and rep.get(c) == m.get(c)
        assert m.eval("return tostring(math.random())", 0) != m.eval("return tostring(math.random())", 0)   # PRNG 는 호출마다 새 시드

        sha = m.script_load("return 7")
        assert rep.script_exists(sha) == [False]                             # 스크립트 캐시는 복제되지 않는다
        with pytest.raises(redis.ReadOnlyError):
            rep.eval("return redis.call('SET', KEYS[1], 1)", 1, a)
        with pytest.raises(redis.ReadOnlyError):
            rep.eval("#!lua\nreturn redis.call('GET', KEYS[1])", 1, a)      # 셔뱅 기본 플래그는 복제본에서 실행 전 거부
        assert rep.eval("return redis.call('GET', KEYS[1])", 1, a) == "1"   # 셔뱅 없으면 실제로 쓸 때만 거부
        assert rep.eval_ro("#!lua flags=no-writes\nreturn redis.call('GET', KEYS[1])", 1, a) == "1"
    finally:
        m.delete(a, b, c)


LIB = """#!lua name=learnlib
local function check_keys(keys)
  if #keys ~= 1 then return redis.error_reply('ERR need exactly one key') end
end
local function incr(keys, args)
  local e = check_keys(keys) if e then return e end
  return redis.call('INCRBY', keys[1], args[1] or 1)
end
redis.register_function('learn_incr', incr)
redis.register_function{function_name='learn_get', callback=function(keys) return redis.call('GET', keys[1]) end,
                        flags={'no-writes'}, description='read one key'}
"""


def test_functions_load_fcall_flags_and_lifecycle(r, key):
    k = key("fn")
    r.function_load(LIB, replace=True)
    with pytest.raises(redis.ResponseError, match="Library 'learnlib' already exists"):
        r.function_load(LIB)                                                 # 라이브러리 단위로 교체(REPLACE) 한다
    assert r.fcall("learn_incr", 1, k, 5) == 5 and r.fcall_ro("learn_get", 1, k) == "5" and r.fcall("learn_get", 1, k) == "5"
    with pytest.raises(redis.ResponseError, match="^ERR need exactly one key|^need exactly one key"):
        r.fcall("learn_incr", 2, k, key("x"))                                # 라이브러리 안 공용 헬퍼 + error_reply
    with pytest.raises(redis.ResponseError, match=r"Can not execute a script with write flag using \*_ro command"):
        r.fcall_ro("learn_incr", 1, k)
    lst = r.function_list()[0]
    lib = dict(zip(lst[::2], lst[1::2]))
    fns = {f[1]: dict(zip(f[::2], f[1::2])) for f in lib["functions"]}
    assert lib["library_name"] == "learnlib" and lib["engine"] == "LUA"
    assert fns["learn_get"]["flags"] == ["no-writes"] and fns["learn_get"]["description"] == "read one key" and fns["learn_incr"]["flags"] == []
    stats = r.function_stats()
    assert stats[1] is None and stats[3][1][1:] == [1, "functions_count", 2]
    with pytest.raises(redis.ResponseError, match="No functions registered"):
        r.function_load("#!lua name=empty\nreturn 1")
    with pytest.raises(redis.ResponseError, match="Unknown lua shebang option: name=x"):
        r.eval("#!lua name=x\nreturn 1", 0)                                 # name= 은 FUNCTION LOAD 전용
    r.function_load("#!lua name=badlib\nredis.register_function('bad_keys', function() return KEYS end)")
    with pytest.raises(redis.ResponseError, match="nonexistent global variable 'KEYS'"):
        r.fcall("bad_keys", 0)                                               # 함수는 KEYS/ARGV 전역이 없다 (콜백 인자 keys, args)
    r.function_delete("badlib")

    r.script_flush()
    assert r.fcall_ro("learn_get", 1, k) == "5"                              # SCRIPT FLUSH 는 함수를 건드리지 않는다
    dump = r.function_dump()
    r.function_delete("learnlib")
    with pytest.raises(redis.ResponseError, match="Function not found"):
        r.fcall("learn_incr", 1, k)
    r.function_restore(dump)
    assert r.fcall("learn_incr", 1, k, 1) == 6


def test_restart_loses_script_cache_but_keeps_functions(r, key):
    k = key("persist")
    r.function_load(LIB, replace=True)
    sha = r.script_load("return 'cached'")
    assert r.script_exists(sha) == [True]
    r.set(k, "v")
    run_id = r.info("server")["run_id"]
    docker("restart", CONTAINER)                                             # SIGTERM → save 포인트가 있으니 RDB 저장 → 함수도 RDB 에 들어 있다
    wait_for(lambda: fresh().info("server")["run_id"] != run_id, what="restart")
    assert r.script_exists(sha) == [False]                                  # 스크립트 캐시는 휘발: 앱이 다시 LOAD 해야 한다
    with pytest.raises(redis.exceptions.NoScriptError):
        r.evalsha(sha, 0)
    assert r.fcall_ro("learn_get", 1, k) == "v"                              # 함수는 데이터와 함께 돌아온다
    r.function_delete("learnlib")


def test_functions_replicate_to_replicas(ha):
    mp = current_master_port()
    m = fresh(port=mp)
    rep = fresh(port=[p for p in HA_PORTS if p != mp][0])
    k = "learn:08:fn"
    lib = LIB.replace("name=learnlib", "name=replib").replace("learn_", "rep_")
    try:
        m.function_load(lib, replace=True)
        m.set(k, "1")
        assert m.wait(1, 2000) >= 1
        assert wait_for(lambda: any(l[1] == "replib" for l in rep.function_list()), timeout=5, what="function replicated")
        assert rep.fcall("rep_get", 1, k) == "1" and rep.fcall_ro("rep_get", 1, k) == "1"   # no-writes 함수는 복제본에서 FCALL 도 된다
        with pytest.raises(redis.ReadOnlyError):
            rep.fcall("rep_incr", 1, k)
    finally:
        m.function_delete("replib"); m.delete(k)
