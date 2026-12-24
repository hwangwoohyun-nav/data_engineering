"""docker-compose.yml 로 띄운 로컬 Hadoop 클러스터에 붙는 공용 픽스처.

- NameNode(127.0.0.1:19870) 나 ResourceManager(127.0.0.1:18088) 가 없으면 세션 전체를 skip 한다 (`scripts/up.sh` 안내).
- 호스트에서는 WebHDFS/YARN REST 로 붙고, CLI(`hdfs dfs`, `hadoop jar`, `yarn`) 는 namenode 컨테이너에서 `docker exec` 로 돌린다.
- 데이터노드/노드매니저는 고정 IP(10.77.0.x) 로 직접 접근한다 (리눅스 호스트는 docker 브리지로 컨테이너 IP 에 닿는다).
- HDFS 작업 디렉터리는 `/learn/<모듈>-<uuid>` 로 만들고 모듈이 끝나면 지운다.
- 다른 클러스터로 돌리려면 LEARN_HADOOP_* 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
"""
import json
import os
import subprocess
import time
import uuid

import fsspec
import pytest
import requests

NN_HOST = os.environ.get("LEARN_HADOOP_NN_HOST", "127.0.0.1")
NN_HTTP_PORT = int(os.environ.get("LEARN_HADOOP_NN_HTTP_PORT", "19870"))
NN_HTTP = f"http://{NN_HOST}:{NN_HTTP_PORT}"
RM_HTTP = os.environ.get("LEARN_HADOOP_RM_HTTP", "http://127.0.0.1:18088")
HS_HTTP = os.environ.get("LEARN_HADOOP_HS_HTTP", "http://127.0.0.1:19888")
NN_CONTAINER = os.environ.get("LEARN_HADOOP_NN_CONTAINER", "learn-hadoop-namenode")
USER = "hadoop"  # 데몬을 돌리는 유저 = HDFS superuser

DATANODES = {"datanode1": "10.77.0.11", "datanode2": "10.77.0.12", "datanode3": "10.77.0.13"}
NODEMANAGERS = {"nodemanager1": "10.77.0.21", "nodemanager2": "10.77.0.22"}
EXAMPLES_JAR = "/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.5.0.jar"
STREAMING_JAR = "/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar"


def wait_for(pred, timeout=60, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def unique(prefix="t"):
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


# ---------- 컨테이너 안에서 CLI 실행 ----------

def docker_exec(container, *args, input=None, user=None, check=True, timeout=600):
    """컨테이너 안에서 명령을 돌리고 CompletedProcess 를 돌려준다 (stdout/stderr 는 문자열)."""
    cmd = ["docker", "exec", "-i"]
    if user:
        cmd += ["--user", user]
    cmd += [container, *args]
    p = subprocess.run(cmd, input=input, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} 실패 (rc={p.returncode})\n{p.stderr[-3000:]}")
    return p


def hadoop(*args, **kw):
    """namenode 컨테이너에서 `hadoop ...` / `hdfs ...` / `yarn ...` / `mapred ...` 를 돌린다. 첫 인자가 명령 이름."""
    return docker_exec(NN_CONTAINER, *args, **kw)


def hdfs_dfs(*args, **kw):
    """`hdfs dfs <args>` 의 stdout 을 돌려준다."""
    return hadoop("hdfs", "dfs", *args, **kw).stdout


def hdfs_env(*args, env_user=None, **kw):
    """HADOOP_USER_NAME 을 바꿔 다른 유저로 CLI 를 돌린다 (simple 인증: 이름을 그대로 믿는다)."""
    cmd = ["env", f"HADOOP_USER_NAME={env_user}", *args] if env_user else list(args)
    return hadoop(*cmd, **kw)


# ---------- 호스트에서 REST ----------

class WebHdfs:
    """WebHDFS REST 를 얇게 감싼다. 데이터 op(CREATE/OPEN/APPEND) 의 리다이렉트는 호출자가 다룬다."""

    def __init__(self, base=NN_HTTP, user=USER):
        self.base = base
        self.user = user

    def url(self, path, op, **params):
        q = "&".join(f"{k}={v}" for k, v in {"op": op, "user.name": self.user, **params}.items() if v is not None)
        return f"{self.base}/webhdfs/v1{path}?{q}"

    def get(self, path, op, **params):
        return requests.get(self.url(path, op, **params), timeout=30)

    def put(self, path, op, data=None, allow_redirects=False, **params):
        return requests.put(self.url(path, op, **params), data=data, allow_redirects=allow_redirects, timeout=60)

    def post(self, path, op, data=None, allow_redirects=False, **params):
        return requests.post(self.url(path, op, **params), data=data, allow_redirects=allow_redirects, timeout=60)

    def delete(self, path, recursive=True):
        return requests.delete(self.url(path, "DELETE", recursive=str(recursive).lower()), timeout=30)

    def status(self, path):
        r = self.get(path, "GETFILESTATUS")
        r.raise_for_status()
        return r.json()["FileStatus"]

    def liststatus(self, path):
        r = self.get(path, "LISTSTATUS")
        r.raise_for_status()
        return r.json()["FileStatuses"]["FileStatus"]

    def mkdirs(self, path):
        r = self.put(path, "MKDIRS")
        r.raise_for_status()
        return r.json()["boolean"]

    def write(self, path, data: bytes, overwrite=True, **params):
        """2 단계: NN 에 CREATE → 307 Location(데이터노드) → 거기에 PUT. 데이터노드 URL 을 돌려준다."""
        r1 = self.put(path, "CREATE", overwrite=str(overwrite).lower(), **params)
        assert r1.status_code == 307, r1.text
        r2 = requests.put(r1.headers["Location"], data=data, timeout=120)
        assert r2.status_code == 201, r2.text
        return r1.headers["Location"]

    def read(self, path, **params) -> bytes:
        r = requests.get(self.url(path, "OPEN", **params), timeout=120)  # 리다이렉트를 따라간다
        r.raise_for_status()
        return r.content


def rm_get(path, **params):
    """ResourceManager REST (`/ws/v1/cluster` 아래) 의 JSON."""
    r = requests.get(f"{RM_HTTP}/ws/v1/cluster{path}", params=params, headers={"Accept": "application/json"}, timeout=30)
    r.raise_for_status()
    return r.json()


def rm_apps(**params):
    apps = rm_get("/apps", **params).get("apps") or {}
    return apps.get("app") or []


def rm_app(app_id):
    return rm_get(f"/apps/{app_id}")["app"]


def hs_get(path, **params):
    """JobHistoryServer REST (`/ws/v1/history` 아래) 의 JSON."""
    r = requests.get(f"{HS_HTTP}/ws/v1/history{path}", params=params, headers={"Accept": "application/json"}, timeout=30)
    r.raise_for_status()
    return r.json()


def nn_jmx(bean):
    r = requests.get(f"{NN_HTTP}/jmx", params={"qry": f"Hadoop:service=NameNode,name={bean}"}, timeout=10)
    r.raise_for_status()
    return r.json()["beans"][0]


def wait_app(app_id, states=("FINISHED", "FAILED", "KILLED"), timeout=300):
    """앱이 끝 상태가 될 때까지 기다리고 RM 의 앱 JSON 을 돌려준다."""
    return wait_for(lambda: (a := rm_app(app_id)) and a["state"] in states and a, timeout=timeout, interval=1, what=f"{app_id} 종료")


def app_id_from_output(text):
    """CLI 출력에서 application_<ts>_<n> 을 뽑는다 (여러 개면 마지막)."""
    import re
    ids = re.findall(r"application_\d+_\d+", text)
    assert ids, f"application id 를 찾지 못함:\n{text[-2000:]}"
    return ids[-1]


# ---------- 픽스처 ----------

@pytest.fixture(scope="session")
def cluster():
    """클러스터가 없으면 skip. NN safemode OFF + 데이터노드 3 + 노드매니저 2 를 확인한다."""
    try:
        info = nn_jmx("NameNodeInfo")
        metrics = rm_get("/metrics")["clusterMetrics"]
    except (requests.RequestException, KeyError, IndexError) as e:
        pytest.skip(f"Hadoop 클러스터가 없다 (hadoop/scripts/up.sh): {e}")
    if info["Safemode"] != "":
        pytest.skip(f"NameNode 가 safemode: {info['Safemode']}")
    live = json.loads(info["LiveNodes"])
    return {"version": info["Version"], "live_datanodes": live, "active_nodemanagers": metrics["activeNodes"]}


@pytest.fixture(scope="session")
def webhdfs(cluster):
    return WebHdfs()


@pytest.fixture(scope="session")
def fs(cluster):
    """fsspec 의 webhdfs 구현 (pandas/pyarrow 가 쓰는 것과 같다)."""
    return fsspec.filesystem("webhdfs", host=NN_HOST, port=NN_HTTP_PORT, user=USER)


@pytest.fixture(scope="module")
def workdir(webhdfs, request):
    """모듈 전용 HDFS 디렉터리 `/learn/<모듈>-<uuid>`. 끝나면 (휴지통 없이) 지운다."""
    name = request.module.__name__.replace("test_", "", 1).replace("_", "-")
    path = f"/learn/{unique(name)}"
    assert webhdfs.mkdirs(path)
    yield path
    webhdfs.delete(path, recursive=True)


# ---------- Capacity Scheduler 설정 바꾸기 (07/08장) ----------

RM_CONTAINER = os.environ.get("LEARN_HADOOP_RM_CONTAINER", "learn-hadoop-resourcemanager")
CS_XML = "/opt/hadoop/etc/hadoop/capacity-scheduler.xml"


def set_cs_property(name, value):
    """RM 컨테이너의 capacity-scheduler.xml 에서 속성 하나를 바꾸거나 추가한다 (한 줄 형식). refresh_queues() 전엔 반영되지 않는다."""
    line = f"<property><name>{name}</name><value>{value}</value></property>"
    script = (f"grep -q '<name>{name}</name>' {CS_XML} && sed -i 's#<property><name>{name}</name><value>[^<]*</value></property>#{line}#' {CS_XML} "
              f"|| sed -i 's#</configuration>#{line}\\n</configuration>#' {CS_XML}")
    docker_exec(RM_CONTAINER, "bash", "-c", script)


def refresh_queues():
    hadoop("yarn", "rmadmin", "-refreshQueues")


def scheduler_queues():
    return {q["queueName"]: q for q in rm_get("/scheduler")["scheduler"]["schedulerInfo"]["queues"]["queue"]}
