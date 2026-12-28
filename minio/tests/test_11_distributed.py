"""notes/11-distributed.md 의 증거: 4 노드×2 드라이브 분산 모드(profile cluster) 의 erasure set(8 드라이브 EC:4), 어느 노드로 써도 같은 데이터,
설정/IAM 의 클러스터 전역성, 노드 장애 시 쿼럼과 cluster health 엔드포인트, 복귀 뒤 자동 heal(MRF)."""
import hashlib
import json
import os

import pytest
import requests
from botocore.exceptions import ClientError, ReadTimeoutError

from conftest import CLUSTER_CONTAINERS, CLUSTER_PORTS, TOPIC_DIR, admin, boto_client, config_get, docker, mc, wait_for, xl_meta

ROOT = TOPIC_DIR / ".minio" / "cluster"
N1 = CLUSTER_CONTAINERS[0]
BIG = os.urandom(4 * 1024 * 1024)
BIG_MD5 = hashlib.md5(BIG).hexdigest()


def code(fn, *a, **kw):
    try:
        fn(*a, **kw)
        return "OK"
    except ClientError as e:
        return e.response["Error"]["Code"]


def info():
    return mc("admin", "info", "local", container=N1)["info"]


def servers():
    return {s["endpoint"]: s["state"] for s in info()["servers"]}


def health(path="cluster", port=CLUSTER_PORTS[0]):
    r = requests.get(f"http://127.0.0.1:{port}/minio/health/{path}", timeout=5)
    return r.status_code, {k: v for k, v in r.headers.items() if k.startswith("X-Minio")}


def on_drives(bucket, key):
    return {d.name: (d / bucket / key / "xl.meta").is_file() for d in sorted(ROOT.iterdir())}


@pytest.fixture(scope="module")
def n1(cluster):
    return boto_client(port=CLUSTER_PORTS[0])


@pytest.fixture(scope="module")
def bucket(cluster, make_bucket):
    return make_bucket("dist", port=CLUSTER_PORTS[0], client=boto_client(port=CLUSTER_PORTS[0]))


@pytest.fixture(autouse=True)
def all_nodes_back(cluster):
    def ensure():
        for ct in CLUSTER_CONTAINERS:
            docker("start", ct)
        wait_for(lambda: all(s == "online" for s in servers().values()), timeout=120, interval=2, what="모든 노드 online")
    ensure()
    yield
    ensure()


def test_cluster_layout(n1, bucket):
    i = info()
    assert (i["backend"]["totalDrivesPerSet"], i["backend"]["standardSCParity"], i["backend"]["onlineDisks"]) == ([8], 4, 8)   # 8 드라이브 기본 EC:4
    assert sorted(servers()) == ["minio1:9000", "minio2:9000", "minio3:9000", "minio4:9000"] and all(len(s["drives"]) == 2 for s in i["servers"])
    # 모든 드라이브의 format.json 이 같은 deployment id 와 같은 set 구성을 갖고, this 만 자기 드라이브 uuid 다
    fmts = {d.name: json.loads((d / ".minio.sys" / "format.json").read_text()) for d in ROOT.iterdir()}
    assert len({f["id"] for f in fmts.values()}) == 1 and len({json.dumps(f["xl"]["sets"]) for f in fmts.values()}) == 1
    assert sorted(f["xl"]["this"] for f in fmts.values()) == sorted(fmts["n1d1"]["xl"]["sets"][0])
    assert len({mc("admin", "info", "local", container=c)["info"]["deploymentID"] for c in CLUSTER_CONTAINERS}) == 1
    # 한 노드로 쓰면 8 드라이브(4 노드) 에 샤드가 흩어지고 다른 노드로 읽힌다
    n1.put_object(Bucket=bucket, Key="big.bin", Body=BIG)
    # 쓰기는 쿼럼만 채우면 성공하고 늦은 드라이브(막 복귀한 노드 등) 는 MRF 가 곧 채운다 → 바로가 아니라 잠시 뒤 8개 모두
    wait_for(lambda: all(on_drives(bucket, "big.bin").values()), timeout=60, interval=1, what="8 드라이브 모두 샤드")
    m = xl_meta(bucket, "big.bin", container=N1, data_root="/data1")["Versions"][0]["Metadata"]["V2Obj"]
    assert (m["EcM"], m["EcN"], sorted(m["EcDist"])) == (4, 4, list(range(1, 9)))
    n4 = boto_client(port=CLUSTER_PORTS[3])
    assert hashlib.md5(n4.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert [o["Key"] for o in n4.list_objects_v2(Bucket=bucket)["Contents"]] == ["big.bin"]


def test_config_and_iam_are_cluster_wide(cluster):
    try:
        mc("admin", "config", "set", "local", "api", "requests_max=777", container=N1)
        assert config_get("api", container=CLUSTER_CONTAINERS[3])["requests_max"] == "777"
    finally:
        mc("admin", "config", "reset", "local", "api", container=N1)
    try:
        admin("user", "add", "local", "dist-user", "dist-user-pw-123", container=N1)
        assert admin("user", "info", "local", "dist-user", container=CLUSTER_CONTAINERS[2])["userStatus"] == "enabled"
    finally:
        admin("user", "rm", "local", "dist-user", container=N1, check=False)


def test_node_failure_quorum_and_auto_heal(n1, bucket):
    """8 드라이브 EC:4: 쓰기 쿼럼 5(X-Minio-Write-Quorum), 읽기 쿼럼 4. 노드 1개(2 드라이브) 는 아무 영향 없고 2개(4 드라이브) 면 읽기 전용이 된다."""
    assert health() == (200, {"X-Minio-Storage-Class-Defaults": "false", "X-Minio-Write-Quorum": "5"})
    docker("kill", CLUSTER_CONTAINERS[1])
    wait_for(lambda: servers()["minio2:9000"] == "offline", timeout=60, interval=2, what="minio2 offline")
    assert info()["backend"]["offlineDisks"] == 2
    assert hashlib.md5(n1.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    assert code(n1.put_object, Bucket=bucket, Key="w1.bin", Body=BIG) == "OK"
    assert on_drives(bucket, "w1.bin") == {d: not d.startswith("n2") for d in on_drives(bucket, "w1.bin")}      # 죽은 노드엔 없다
    with pytest.raises(requests.exceptions.ConnectionError):                                                    # 죽은 노드로 간 클라이언트는 그냥 실패 → LB 필요
        requests.get(f"http://127.0.0.1:{CLUSTER_PORTS[1]}/minio/health/live", timeout=3)
    docker("kill", CLUSTER_CONTAINERS[2])
    wait_for(lambda: info()["backend"]["offlineDisks"] == 4, timeout=60, interval=2, what="4 드라이브 offline")
    wait_for(lambda: health()[0] == 503, timeout=60, interval=2, what="쓰기 쿼럼 상실 인지")
    assert hashlib.md5(n1.get_object(Bucket=bucket, Key="big.bin")["Body"].read()).hexdigest() == BIG_MD5
    # 쓰기는 성공하지 않는다. 바로 SlowDownWrite 가 오기도 하지만 대개는 죽은 노드(grid 재접속 "no route to host") 를 기다리며 멈춘다
    # (탐색에서 약 5분 뒤 서버 쪽 RequestTimeout 을 봤다). 그래서 "20초 안에 성공하지 않음" 으로 확인한다
    quick = boto_client(port=CLUSTER_PORTS[0], read_timeout=20, retries={"max_attempts": 0})
    try:
        quick.put_object(Bucket=bucket, Key="w2.bin", Body=b"x")
        outcome = "OK"
    except ClientError as e:
        outcome = e.response["Error"]["Code"]
    except ReadTimeoutError:
        outcome = "ReadTimeout"
    assert outcome in ("SlowDownWrite", "ReadTimeout"), outcome
    assert code(n1.head_object, Bucket=bucket, Key="w2.bin") == "404"
    assert code(n1.list_objects_v2, Bucket=bucket) == "OK"
    assert health()[0] == 503 and health("cluster/read")[0] == 200                                               # 쓰기 쿼럼 깨짐 / 읽기는 가능
    docker("start", CLUSTER_CONTAINERS[1])
    docker("start", CLUSTER_CONTAINERS[2])
    wait_for(lambda: all(s == "online" for s in servers().values()), timeout=120, interval=2, what="노드 복귀")
    assert health()[0] == 200
    # 장애 중 쓴 w1.bin 은 복귀한 노드가 mc admin heal 없이도 채워진다 (MRF: 쓰기 때 못 쓴 샤드를 기억했다가 다시 쓴다). 보통 수 초, 늦으면 몇 분
    wait_for(lambda: all(on_drives(bucket, "w1.bin").values()), timeout=240, interval=3, what="자동 heal")
    healed = mc("admin", "heal", f"local/{bucket}", "--recursive", container=N1)
    assert all(e["after"]["missing"] == 0 for e in (healed if isinstance(healed, list) else [healed]) if e.get("type") == "object")
