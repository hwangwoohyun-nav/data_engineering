"""docker-compose.yml 로 띄운 로컬 Redis(127.0.0.1:16379) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 서버는 LEARN_REDIS_HOST/PORT 로 지정한다 (실제 운영 서버에 절대 돌리지 않는다: 테스트가 CONFIG SET/FLUSH/DEBUG 를 쓴다).
- 키는 `unique("prefix")` 로 `learn:<prefix>:<uuid>` 이름을 만들고, `key(prefix)` 로 만든 것은 모듈이 끝나면 지운다.
  한 모듈 안의 테스트는 상태를 공유한다. 서버 설정을 바꾼 테스트는 `restore_config` 로 원래 값으로 되돌린다.
- `r` 은 decode_responses=True(문자열), `rb` 는 bytes 응답 클라이언트. 둘 다 세션 하나를 공유한다 (redis-py 클라이언트는 스레드 안전,
  연결은 풀에서 꺼내 쓴다). 전용 연결이 필요하면(WATCH, SUBSCRIBE, CLIENT ID, 블로킹) `fresh()` 로 새 클라이언트를 만든다.
- redis-py 8 은 RESP3 을 쓰되 응답 형태는 RESP2 시절(legacy) 그대로다. RESP3 형태를 보려면 `fresh(protocol=3)`.
- 10~11장은 docker-compose.ha.yml(마스터 16390, 복제본 16391/16392, Sentinel 26390~26392), 12장은 docker-compose.cluster.yml(17100~17105) 을 쓴다.
"""
import os
import shutil
import subprocess
import time
import uuid

import pytest
import redis

HOST = os.environ.get("LEARN_REDIS_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_REDIS_PORT", "16379"))
CONTAINER = os.environ.get("LEARN_REDIS_CONTAINER", "learn-redis")

HA_PORTS = [16390, 16391, 16392]
HA_CONTAINERS = ["learn-redis-m", "learn-redis-r1", "learn-redis-r2"]
SENTINEL_PORTS = [26390, 26391, 26392]
SENTINEL_CONTAINERS = ["learn-sentinel-1", "learn-sentinel-2", "learn-sentinel-3"]
MASTER_NAME = "learn-master"
CLUSTER_PORTS = list(range(17100, 17106))
CLUSTER_CONTAINERS = [f"learn-redis-c{i}" for i in range(1, 7)]


def unique(prefix="k"):
    return f"learn:{prefix}:{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.2, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = pred()
        except (redis.ConnectionError, redis.TimeoutError) as e:  # 서버를 죽였다 살리는 동안
            last = e
        else:
            if last:
                return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def fresh(port=PORT, host=HOST, decode=True, **kw):
    """새 연결 풀을 가진 클라이언트. socket_timeout 은 블로킹 명령이 멈추지 않게 짧게."""
    opts = {"socket_timeout": 10, "socket_connect_timeout": 3, "decode_responses": decode} | kw
    return redis.Redis(host=host, port=port, **opts)


def _skip_unless(port, hint, container=None):
    try:
        c = fresh(port=port, socket_connect_timeout=1)
        c.ping()
        c.close()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Redis {HOST}:{port} 에 접근할 수 없음 ({type(e).__name__}: {e}). redis/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def server():
    _skip_unless(PORT, "docker compose up -d --wait")


@pytest.fixture(scope="session")
def r(server):
    c = fresh()
    yield c
    c.close()


@pytest.fixture(scope="session")
def rb(server):
    c = fresh(decode=False)
    yield c
    c.close()


@pytest.fixture(scope="module")
def key(r):
    """key(prefix) -> 고유 키 이름. 모듈이 끝나면 만든 키를 지운다."""
    made = []

    def make(prefix="k"):
        name = unique(prefix)
        made.append(name)
        return name

    yield make
    if made:
        r.delete(*made)


@pytest.fixture
def restore_config(r):
    """restore_config("maxmemory", "maxmemory-policy") 처럼 호출하면 테스트가 끝날 때 그 설정을 원래 값으로 되돌린다."""
    saved = {}

    def remember(*names):
        for n in names:
            if n not in saved:
                saved[n] = r.config_get(n)[n]

    yield remember
    for n, v in saved.items():
        r.config_set(n, v)


# ---- 컨테이너/CLI ----
def docker(*args, check=True, timeout=120) -> str:
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너를 다룰 수 없음")
    p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{p.stdout}\n{p.stderr.strip()}")
    return p.stdout


def redis_cli(*args, container=CONTAINER, port=None, check=True, raw=False) -> str:
    """컨테이너 안의 redis-cli 로 명령을 보낸다 (host 네트워크 컨테이너는 port 를 준다). 출력은 strip 한 문자열."""
    cmd = ["exec", "-i", container, "redis-cli"]
    if port:
        cmd += ["-p", str(port)]
    if raw:
        cmd.append("--no-raw")
    return docker(*cmd, *[str(a) for a in args], check=check).strip()


def info(client, section="default") -> dict:
    return client.info(section)


# ---- 10~11장: 마스터/복제본/Sentinel ----
@pytest.fixture(scope="session")
def ha():
    for p in HA_PORTS + SENTINEL_PORTS:
        _skip_unless(p, "docker compose -f docker-compose.ha.yml up -d --wait")
    return {"ports": HA_PORTS, "containers": HA_CONTAINERS, "sentinels": SENTINEL_PORTS}


def role_of(port):
    c = fresh(port=port, socket_connect_timeout=1)
    try:
        return c.role()[0]
    finally:
        c.close()


def current_master_port(ports=HA_PORTS):
    """failover 뒤에도 쓸 수 있게 ROLE 로 현재 마스터를 찾는다."""
    masters = []
    for p in ports:
        try:
            if role_of(p) == "master":
                masters.append(p)
        except (redis.ConnectionError, redis.TimeoutError):
            pass
    assert len(masters) == 1, f"마스터가 하나가 아님: {masters}"
    return masters[0]


# ---- 12장: 클러스터 ----
@pytest.fixture(scope="session")
def cluster():
    for p in CLUSTER_PORTS:
        _skip_unless(p, "docker compose -f docker-compose.cluster.yml up -d --wait")
    c = fresh(port=CLUSTER_PORTS[0])
    try:
        state = c.execute_command("CLUSTER INFO")                             # 한 토큰으로 주면 redis-py 가 dict 로 파싱한다 ("CLUSTER","INFO" 는 문자열)
    finally:
        c.close()
    if state.get("cluster_state") != "ok":
        pytest.skip("클러스터가 아직 ok 상태가 아님 (cluster-init 컨테이너 로그 확인)")
    return {"ports": CLUSTER_PORTS, "containers": CLUSTER_CONTAINERS}


# ---- 컨테이너 안 보조 서버 (09~10장) ----
def sh(script, check=True, container=CONTAINER) -> str:
    """컨테이너 안에서 sh -c 로 스크립트를 돌린다."""
    return docker("exec", container, "sh", "-c", script, check=check)


def side_server(port, *opts, copy=(), keep=False):
    """컨테이너 안 /tmp/side-<port> 디렉터리로 redis-server 를 하나 더 띄운다 (호스트에선 1<port> 로 접근: compose 가 6380~6382 를 매핑).
    copy 로 준 경로들을 그 디렉터리에 복사한다. keep=True 면 기존 디렉터리(RDB/AOF) 를 지우지 않는다. 로그는 <dir>/log, pid 는 <dir>/pid."""
    d = f"/tmp/side-{port}"
    pre = "" if keep else f"rm -rf {d} && mkdir -p {d} && " + "".join(f"cp -r {c} {d}/ && " for c in copy)
    sh(f"{pre}redis-server --port {port} --dir {d} --daemonize yes --protected-mode no --pidfile {d}/pid --logfile {d}/log --save '' {' '.join(opts)}"
       f" && for i in $(seq 1 50); do redis-cli -p {port} ping >/dev/null 2>&1 && break; sleep 0.1; done; true")
    return d


def side_cli(port, *args):
    return redis_cli(*args, port=port, check=False)


def side_stop(port):
    side_cli(port, "shutdown", "nosave")
