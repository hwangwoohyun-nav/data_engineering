"""docker-compose.yml 로 띄운 로컬 Aerospike CE(127.0.0.1:13000) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내). 10~11장 클러스터(13010/13020/13030) 가 없으면 그 장만 skip.
- 다른 서버는 LEARN_AEROSPIKE_HOST/PORT 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다: 테스트가 set-config/truncate/노드 kill 을 쓴다).
- 셋 이름은 `setname("NN")` 픽스처(모듈 스코프) 로 `learn_NN_<uuid8>` 을 만들고 모듈이 끝나면 truncate 한다. 한 모듈 안의 테스트는 상태를 공유한다.
- `client` 는 세션 하나(use_services_alternate=True). 전용 클라이언트가 필요하면 `connect(**config)`.
- info 응답은 `k=v;k=v` 문자열이라 `info(client, cmd)`/`ns_stats`/`stats` 가 dict 로 바꿔 준다. 값은 문자열 그대로다 (숫자 비교 전에 int()).
- 컨테이너 안 도구는 `asinfo(*args)`/`asadm(cmd)`, tools 이미지는 `aql(sql)`/`tools(*args)` (docker compose run, 1초쯤 걸린다).
"""
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import aerospike
import pytest
from aerospike import exception as ex

ROOT = Path(__file__).resolve().parent.parent
HOST = os.environ.get("LEARN_AEROSPIKE_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_AEROSPIKE_PORT", "13000"))
CONTAINER = os.environ.get("LEARN_AEROSPIKE_CONTAINER", "learn-aerospike")
NS = "test"       # 파일 기반 device 엔진
MEM_NS = "mem"    # 메모리 엔진
CLUSTER_PORTS = [13010, 13020, 13030]
CLUSTER_CONTAINERS = ["learn-aerospike-1", "learn-aerospike-2", "learn-aerospike-3"]


def unique(prefix="s"):
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.2, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다. 연결 오류는 삼킨다 (노드를 죽였다 살리는 동안)."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = pred()
        except (ex.ClientError, ex.ClusterError, ex.TimeoutError, ex.ServerError) as e:
            last = e
        else:
            if last:
                return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def connect(hosts=None, **config):
    cfg = {"hosts": hosts or [(HOST, PORT)], "use_services_alternate": True,
           "policies": {"read": {"total_timeout": 5000}, "write": {"total_timeout": 5000}}}
    cfg.update(config)
    return aerospike.client(cfg).connect()


def _skip_unless(hosts, hint):
    try:
        c = aerospike.client({"hosts": hosts, "use_services_alternate": True, "connect_timeout": 1000}).connect()
        c.close()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Aerospike {hosts} 에 접근할 수 없음 ({type(e).__name__}: {e}). aerospike/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def server():
    _skip_unless([(HOST, PORT)], "docker compose up -d --wait")


@pytest.fixture(scope="session")
def client(server):
    c = connect()
    yield c
    c.close()


@pytest.fixture(scope="module")
def setname(client):
    """setname("01") -> 이 모듈 전용 셋 이름 (test 와 mem 네임스페이스 모두에서 쓴다). 모듈이 끝나면 두 네임스페이스에서 truncate."""
    made = []

    def make(prefix="s"):
        name = unique(prefix)
        made.append(name)
        return name

    yield make
    for name in made:
        for ns in (NS, MEM_NS):
            try:
                client.truncate(ns, name, 0)
            except ex.AerospikeError:
                pass


@pytest.fixture(scope="module")
def sindex(client, setname):
    """sindex(set, bin, datatype, name_suffix, index_type=None, ctx=None) -> 인덱스 이름. 보조 인덱스는 truncate 해도 남으므로 모듈이 끝나면 지운다."""
    made = []

    def make(set_name, bin_name, datatype, suffix="idx", index_type=None, ctx=None, ns=NS):
        name = f"{set_name}_{suffix}"
        if index_type == aerospike.INDEX_TYPE_LIST:
            client.index_list_create(ns, set_name, bin_name, datatype, name, ctx=ctx)
        elif index_type == aerospike.INDEX_TYPE_MAPKEYS:
            client.index_map_keys_create(ns, set_name, bin_name, datatype, name, ctx=ctx)
        elif index_type == aerospike.INDEX_TYPE_MAPVALUES:
            client.index_map_values_create(ns, set_name, bin_name, datatype, name, ctx=ctx)
        else:
            client.index_single_value_create(ns, set_name, bin_name, datatype, name, ctx=ctx)
        made.append((ns, name))
        wait_for(lambda: f"indexname={name}:" in info(client, f"sindex-list:ns={ns}") and
                 parse_info(info(client, f"sindex-stat:ns={ns};indexname={name}")).get("load_pct") == "100",
                 timeout=30, what=f"sindex {name} ready")
        return name

    yield make
    for ns, name in made:
        try:
            client.index_remove(ns, name)
        except ex.AerospikeError:
            pass


def sindex_list(client, ns=NS) -> dict:
    """{indexname: {bin, type, indextype, context, exp, state, set}}"""
    out = {}
    for row in info(client, f"sindex-list:ns={ns};v=v2").strip(";").split(";"):
        if row:
            d = parse_info(row, sep=":")
            out[d["indexname"]] = d
    return out


# ---- info 프로토콜 ----
def parse_info(value: str, sep=None) -> dict:
    """'a=1;b=2'(statistics) 또는 'a=1:b=2'(sets) 를 dict 로. 값이 없는 토큰은 True. sep 을 안 주면 ';' 우선."""
    out = {}
    value = value.strip().strip(";")
    sep = sep or (";" if ";" in value else ":")
    for tok in value.split(sep):
        if not tok:
            continue
        k, _, v = tok.partition("=")
        out[k] = v if _ else True
    return out


def info(client, cmd: str, node=None) -> str:
    """info 명령 하나의 응답 문자열 (노드 이름을 주면 그 노드, 아니면 아무 노드)."""
    if node:
        return client.info_single_node(cmd, node).split("\t", 1)[1].strip()
    return client.info_random_node(cmd).split("\t", 1)[1].strip()


def ns_stats(client, ns=NS, node=None) -> dict:
    return parse_info(info(client, f"namespace/{ns}", node))


def stats(client, node=None) -> dict:
    return parse_info(info(client, "statistics", node))


def set_stats(client, ns, setname, node=None) -> dict:
    """sets/<ns>/<set> 의 'ns=test:set=x:objects=1:...' 를 dict 로. 셋이 없으면 {}."""
    raw = info(client, f"sets/{ns}/{setname}", node)
    return parse_info(raw, sep=":") if raw.strip(";") else {}


def set_config(client, context: str, **kv) -> str:
    """set-config:context=namespace;id=test;nsup-period=1 처럼 동적 설정을 바꾼다. 응답 'ok' 가 아니면 예외."""
    parts = [f"context={context}"] + [f"{k}={v}" for k, v in kv.items()]
    r = info(client, "set-config:" + ";".join(parts))
    if r != "ok":
        raise RuntimeError(f"set-config {parts} -> {r}")
    return r


# ---- 컨테이너/CLI ----
def docker(*args, check=True, timeout=180) -> str:
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너를 다룰 수 없음")
    p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{p.stdout}\n{p.stderr.strip()}")
    return p.stdout


def asinfo(*args, container=CONTAINER, check=True) -> str:
    return docker("exec", container, "asinfo", *[str(a) for a in args], check=check).strip()


def asadm(cmd, container=CONTAINER) -> str:
    return docker("exec", container, "asadm", "-e", cmd)


def tools(*args, check=True, service="tools", volumes=()) -> str:
    """tools 이미지(aql/asadm/asinfo/asbench/asconfig) 또는 asbackup 이미지(service="asbackup") 를 compose 네트워크에서 일회성으로 돌린다.
    서버 호스트 이름은 'aerospike'. stdout+stderr 를 합쳐 돌려준다 (asbackup/asbench 는 stderr 에 로그를 쓴다)."""
    vols = [a for v in volumes for a in ("-v", v)]
    p = subprocess.run(["docker", "compose", "run", "--rm", "-T", *vols, service, *args], cwd=ROOT,
                       capture_output=True, text=True, timeout=600)
    if check and p.returncode != 0:
        raise RuntimeError(f"$ {service} {' '.join(args)}\n{p.stdout}\n{p.stderr.strip()}")
    return p.stdout + p.stderr


def aql(sql: str, host="aerospike") -> str:
    return tools("aql", "-h", host, "-c", sql)


# ---- 10~11장: 클러스터 ----
@pytest.fixture(scope="session")
def cluster():
    hosts = [(HOST, p) for p in CLUSTER_PORTS]
    _skip_unless(hosts, "docker compose --profile cluster up -d --wait")
    return {"hosts": hosts, "containers": CLUSTER_CONTAINERS}


@pytest.fixture(scope="session")
def cluster_client(cluster):
    c = connect(hosts=cluster["hosts"])
    yield c
    c.close()
