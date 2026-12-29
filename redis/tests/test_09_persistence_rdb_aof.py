"""09. 영속성: RDB 스냅샷과 AOF.

- RDB: fork 한 자식이 시점(point-in-time) 스냅샷을 dump.rdb 로 쓴다(`REDIS0017`). 마지막 저장 이후 쓰기는 비정상 종료 때 잃는다.
- AOF(7.0 multi-part): appendonlydir/ 에 base(rdb 프리앰블) + incr(RESP 로그) + manifest. 재시작 때 둘 다 켜져 있으면 AOF 를 읽는다.
- CONFIG SET 으로 켠 AOF 는 설정 파일에 없으면 재시작 뒤 무시된다(이 compose 는 설정 파일이 읽기 전용이라 CONFIG REWRITE 불가 → 재시작마다 기본값).
- 컨테이너 안에서 보조 redis-server 를 띄워(side_server) RDB/AOF 복사본이 실제로 어떤 데이터를 복원하는지 본다.
"""
import time

import pytest
import redis

from conftest import CONTAINER, docker, fresh, redis_cli, wait_for

PREFIX = "learn:09:"


def sh(script, check=True):
    return docker("exec", CONTAINER, "sh", "-c", script, check=check)


def side_server(port, *opts, copy=()):
    """컨테이너 안 /tmp/side-<port> 에 copy 로 준 경로들을 복사하고 그 디렉터리로 redis-server 를 띄운다. 로그는 그 안의 log."""
    d = f"/tmp/side-{port}"
    cps = "".join(f"cp -r {c} {d}/ && " for c in copy)
    sh(f"rm -rf {d} && mkdir -p {d} && {cps}redis-server --port {port} --dir {d} --daemonize yes --save '' --logfile {d}/log {' '.join(opts)}"
       f" && for i in $(seq 1 50); do redis-cli -p {port} ping >/dev/null 2>&1 && break; sleep 0.1; done; true")
    return d


def side_cli(port, *args):
    return redis_cli(*args, port=port, check=False)


def side_stop(port):
    side_cli(port, "shutdown", "nosave")


@pytest.fixture(scope="module", autouse=True)
def persistence_sandbox(r):
    yield
    r.config_set("appendonly", "no")                                         # 재시작으로 설정이 초기화됐을 수도 있지만 명시적으로 되돌린다
    for n, v in {"appendfsync": "everysec", "rdb-key-save-delay": 0, "auto-aof-rewrite-percentage": 100,
                 "auto-aof-rewrite-min-size": "64mb", "aof-use-rdb-preamble": "yes", "stop-writes-on-bgsave-error": "yes"}.items():
        r.config_set(n, v)
    for k in r.scan_iter(PREFIX + "*", count=5000):
        r.delete(k)
    wait_for(lambda: r.info("persistence")["rdb_bgsave_in_progress"] == 0 and r.info("persistence")["aof_rewrite_in_progress"] == 0, timeout=60)
    r.bgsave()
    sh("rm -rf /tmp/side-*; rm -rf /data/backupdir /data/appendonlydir", check=False)


def persist(r):
    return r.info("persistence")


def fill(r, n=20000):
    p = r.pipeline(transaction=False)
    for i in range(n):
        p.set(f"{PREFIX}{i}", "x" * 50)
    p.execute()


def test_bgsave_forks_a_point_in_time_snapshot(r):
    fill(r)
    assert r.config_get("save")["save"] == "3600 1 300 100 60 10000"          # 기본 save 포인트
    r.config_set("rdb-key-save-delay", 100)                                  # 키당 100µs → 2만 키 = 2초짜리 BGSAVE (관찰용)
    saves0 = persist(r)["rdb_saves"]
    assert r.bgsave() is True and persist(r)["rdb_bgsave_in_progress"] == 1
    with pytest.raises(redis.ResponseError, match="Background save already in progress"):
        r.bgsave()
    with pytest.raises(redis.ResponseError, match="Background save already in progress"):
        r.execute_command("BGSAVE", "SCHEDULE")                              # SCHEDULE 은 AOF rewrite 중일 때만 "예약" 된다
    r.set(PREFIX + "during", "written-while-saving")
    wait_for(lambda: persist(r)["rdb_bgsave_in_progress"] == 0, timeout=60, what="bgsave")
    r.config_set("rdb-key-save-delay", 0)
    pi = persist(r)
    assert pi["rdb_last_bgsave_status"] == "ok" and pi["rdb_saves"] == saves0 + 1 and pi["rdb_last_bgsave_time_sec"] >= 1
    assert pi["rdb_changes_since_last_save"] == 1                           # fork 이후의 SET 하나는 스냅샷 밖
    assert abs(r.lastsave().timestamp() - pi["rdb_last_save_time"]) < 1
    assert sh("head -c 9 /data/dump.rdb") == "REDIS0017"                     # 매직 + RDB 버전 (8.12)
    assert "RDB looks OK" in sh("redis-check-rdb /data/dump.rdb") and "20000 keys read" in sh("redis-check-rdb /data/dump.rdb")
    side_server(6380, copy=["/data/dump.rdb"])
    assert side_cli(6380, "dbsize") == "20000" and side_cli(6380, "exists", PREFIX + "during") == "0"   # 시점 스냅샷: 저장 중 쓴 키는 없다
    side_stop(6380)
    assert r.execute_command("DEBUG", "RELOAD") == "OK" and persist(r)["rdb_last_load_keys_loaded"] == r.dbsize()


def test_bgrewriteaof_is_scheduled_behind_bgsave(r):
    r.config_set("rdb-key-save-delay", 100)
    r.bgsave()
    rewrites0 = persist(r)["aof_rewrites"]
    assert r.bgrewriteaof() is True and persist(r)["aof_rewrite_scheduled"] == 1   # 두 자식이 동시에 디스크를 치지 않게 예약
    wait_for(lambda: persist(r)["rdb_bgsave_in_progress"] == 0, timeout=60)
    r.config_set("rdb-key-save-delay", 0)
    wait_for(lambda: persist(r)["aof_rewrite_in_progress"] == 0 and persist(r)["aof_rewrite_scheduled"] == 0, timeout=60)
    pi = persist(r)
    assert pi["aof_rewrites"] == rewrites0 + 1 and pi["aof_enabled"] == 0
    assert ".base.rdb" in sh("ls /data/appendonlydir")                       # appendonly no 여도 BGREWRITEAOF 는 base 파일을 만든다


def test_enable_aof_creates_multipart_files(r):
    assert r.config_get("appendonly") == {"appendonly": "no"} and persist(r)["aof_enabled"] == 0
    r.config_set("appendonly", "yes")                                        # 켜는 순간 첫 rewrite 로 base 를 만든다
    assert persist(r)["aof_rewrite_in_progress"] == 1 or persist(r)["aof_rewrite_scheduled"] == 1
    wait_for(lambda: persist(r)["aof_rewrite_in_progress"] == 0 and persist(r)["aof_last_bgrewrite_status"] == "ok", timeout=60)
    assert persist(r)["aof_enabled"] == 1
    r.set(PREFIX + "aof", "v")
    time.sleep(1.2)                                                          # everysec
    pi = persist(r)
    assert pi["aof_last_write_status"] == "ok" and pi["aof_current_size"] > pi["aof_base_size"] > 500_000
    files = sh("ls /data/appendonlydir").split()
    manifest = sh("cat /data/appendonlydir/appendonly.aof.manifest").splitlines()
    assert any(f.endswith(".base.rdb") for f in files) and any(f.endswith(".incr.aof") for f in files)
    assert manifest[0].startswith("file appendonly.aof.") and " type b" in manifest[0] and " type i" in manifest[1]
    base = [f for f in files if f.endswith(".base.rdb")][0]
    incr = [f for f in files if f.endswith(".incr.aof")][-1]
    assert sh(f"head -c 5 /data/appendonlydir/{base}") == "REDIS"           # aof-use-rdb-preamble yes: base 는 RDB 포맷
    log = sh(f"cat /data/appendonlydir/{incr}")                              # (subprocess text 모드가 \r\n 을 \n 으로 바꾼다)
    assert "*2\n$6\nSELECT\n$1\n0\n" in log and f"*3\n$3\nSET\n${len(PREFIX) + 3}\n{PREFIX}aof\n$1\nv\n" in log   # incr 는 RESP 그대로
    assert "All AOF files and manifest are valid" in sh("redis-check-aof /data/appendonlydir/appendonly.aof.manifest")

    r.config_set("aof-use-rdb-preamble", "no")
    r.bgrewriteaof()
    wait_for(lambda: persist(r)["aof_rewrite_in_progress"] == 0 and persist(r)["aof_rewrite_scheduled"] == 0, timeout=60)
    base = [f for f in sh("ls /data/appendonlydir").split() if ".base." in f]
    assert base == [b for b in base if b.endswith(".base.aof")] and sh(f"head -c 1 /data/appendonlydir/{base[0]}") == "*"   # 프리앰블 끄면 base 도 명령 로그
    r.config_set("aof-use-rdb-preamble", "yes")


def test_auto_rewrite_when_aof_doubles(r):
    r.config_set("auto-aof-rewrite-min-size", "1mb")
    r.config_set("auto-aof-rewrite-percentage", 100)
    r.bgrewriteaof()
    wait_for(lambda: persist(r)["aof_rewrite_in_progress"] == 0 and persist(r)["aof_rewrite_scheduled"] == 0, timeout=60)
    base = persist(r)["aof_base_size"]
    rewrites0 = persist(r)["aof_rewrites"]
    p = r.pipeline(transaction=False)
    for i in range(3000):
        p.set(PREFIX + "grow", "y" * 500)                                    # 같은 키를 덮어써 AOF 만 키운다
    p.execute()
    wait_for(lambda: persist(r)["aof_rewrites"] > rewrites0, timeout=30, what="auto rewrite")   # base 의 2배(=100%) 를 넘으면 자동 rewrite
    wait_for(lambda: persist(r)["aof_rewrite_in_progress"] == 0, timeout=60)
    assert persist(r)["aof_current_size"] < base + 50_000                    # 3000 번의 SET 이 1 개로 접혔다
    r.config_set("auto-aof-rewrite-min-size", "64mb")


def test_backup_command_family_restores_to_seal_point(r):
    status = lambda: r.execute_command("BACKUP", "STATUS")
    assert status()["state"] == "idle"
    assert r.execute_command("BACKUP", "START") == "OK" and status()["state"] in ("snapshotting", "pending")
    with pytest.raises(redis.ResponseError, match="A backup is already in progress"):
        r.execute_command("BACKUP", "START")
    wait_for(lambda: status()["state"] == "incrementing", timeout=60, what="backup base")
    r.set(PREFIX + "beforeseal", 1)
    assert r.execute_command("BACKUP", "LIST") == ["/data/backupdir/" + f for f in sh("ls /data/backupdir").split() if ".base." in f]
    assert r.execute_command("BACKUP", "SEAL") == "OK"
    r.set(PREFIX + "afterseal", 1)
    assert status()["state"] == "sealed" and status()["end_time"] > 0
    listed = r.execute_command("BACKUP", "LIST")
    assert len(listed) == 3 and listed[-1].endswith("appendonly.aof.manifest") and any(".incr.aof" in f for f in listed)
    assert "endoffset" in sh("cat /data/backupdir/appendonly.aof.manifest")  # seal 지점까지의 incr 범위를 manifest 가 고정
    side_server(6381, "--preload-file", "aof:/data/backupdir/appendonly.aof.manifest")
    assert side_cli(6381, "exists", PREFIX + "beforeseal") == "1" and side_cli(6381, "exists", PREFIX + "afterseal") == "0"
    assert "DB pre-loaded from append only file: /data/backupdir/appendonly.aof.manifest" in sh("cat /tmp/side-6381/log")
    side_stop(6381)
    assert r.execute_command("BACKUP", "CLEANUP") == "OK" and status()["state"] == "idle" and sh("ls /data/backupdir") == ""


def test_kill_9_then_restart_loads_what_the_config_file_says(r):
    assert r.config_get("appendfsync") == {"appendfsync": "everysec"}
    r.bgsave()
    wait_for(lambda: persist(r)["rdb_bgsave_in_progress"] == 0, timeout=60)
    r.set(PREFIX + "after-save", "v")                                        # 스냅샷 뒤 쓰기 (AOF 에만 있다)
    assert persist(r)["rdb_changes_since_last_save"] >= 1
    run_id = r.info("server")["run_id"]
    docker("kill", "-s", "KILL", CONTAINER)                                  # SIGKILL: 종료 저장 없음
    docker("start", CONTAINER)
    wait_for(lambda: fresh().info("server")["run_id"] != run_id, timeout=30, what="restart")
    assert r.config_get("appendonly") == {"appendonly": "no"}               # CONFIG SET 은 휘발 — 설정 파일(ro) 대로 다시 뜬다
    assert r.get(PREFIX + "after-save") is None and r.exists(PREFIX + "0") == 1   # 그래서 dump.rdb 만 읽었다: 스냅샷 뒤 쓰기는 "유실"
    assert "All AOF files and manifest are valid" in sh("redis-check-aof /data/appendonlydir/appendonly.aof.manifest")
    side_server(6382, "--appendonly", "yes", copy=["/data/dump.rdb", "/data/appendonlydir"])
    assert side_cli(6382, "get", PREFIX + "after-save") == "v"                # 둘 다 있으면 AOF 가 이긴다. everysec 라도 kill -9 로는 안 잃는다(페이지 캐시)
    assert "DB loaded from incr file" in sh("cat /tmp/side-6382/log") and "Done loading RDB" in sh("cat /tmp/side-6382/log")
    side_stop(6382)


def test_truncated_aof_and_redis_check_aof(r):
    d = "/tmp/side-6383"
    cut = f"rm -rf {d} && mkdir -p {d} && cp -r /data/appendonlydir {d}/ && f=$(ls {d}/appendonlydir/*.incr.aof | sort -V | tail -1) && truncate -s -7 $f"
    sh(cut)                                                                  # 마지막 incr 파일 끝을 7 바이트 자른다 (디스크 풀/크래시 흉내)
    out = sh(f"redis-check-aof {d}/appendonlydir/appendonly.aof.manifest", check=False)
    assert "is not valid. Use the --fix option" in out
    sh(f"redis-server --port 6384 --dir {d} --daemonize yes --save '' --appendonly yes --aof-load-truncated no --logfile {d}/log2; sleep 1")
    assert side_cli(6384, "ping") != "PONG" and "Unexpected end of file reading the append only file" in sh(f"cat {d}/log2")   # 기동 거부
    out = sh(f"yes | redis-check-aof --fix {d}/appendonlydir/appendonly.aof.manifest")
    assert "This will shrink the AOF" in out and "Successfully truncated AOF" in out
    assert "All AOF files and manifest are valid" in sh(f"redis-check-aof {d}/appendonlydir/appendonly.aof.manifest")

    sh(cut)
    sh(f"redis-server --port 6383 --dir {d} --daemonize yes --save '' --appendonly yes --logfile {d}/log && sleep 1")
    log = sh(f"cat {d}/log")
    assert "!!! Warning: short read while loading the AOF file" in log and "loaded anyway because aof-load-truncated is enabled" in log
    assert side_cli(6383, "ping") == "PONG" and side_cli(6383, "get", PREFIX + "after-save") == ""   # 기본(yes): 잘린 마지막 명령만 버리고 뜬다
    assert "All AOF files and manifest are valid" in sh(f"redis-check-aof {d}/appendonlydir/appendonly.aof.manifest")   # 뜨면서 파일도 잘라 고쳐 놓는다
    side_stop(6383)


def test_bgsave_failure_blocks_writes_misconf(r):
    assert r.config_get("stop-writes-on-bgsave-error") == {"stop-writes-on-bgsave-error": "yes"}
    docker("exec", "-u", "root", CONTAINER, "chmod", "000", "/data")
    try:
        r.bgsave()
        wait_for(lambda: persist(r)["rdb_last_bgsave_status"] == "err", timeout=10)
        with pytest.raises(redis.ResponseError, match="MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk"):
            r.set(PREFIX + "misconf", 1)
        assert r.exists(PREFIX + "0") == 1                                   # 읽기는 된다
        r.config_set("stop-writes-on-bgsave-error", "no")
        assert r.set(PREFIX + "misconf", 1) is True                          # 끄면 저장 실패를 무시하고 쓴다
        r.config_set("stop-writes-on-bgsave-error", "yes")
    finally:
        docker("exec", "-u", "root", CONTAINER, "chmod", "755", "/data")
    r.bgsave()
    wait_for(lambda: persist(r)["rdb_last_bgsave_status"] == "ok", timeout=10)
    assert r.set(PREFIX + "misconf", 2) is True                              # 저장이 다시 되면 자동 해제
