"""docker-compose.yml 로 띄운 로컬 Elasticsearch(http://127.0.0.1:19200)에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait --build` 안내).
- 다른 서버로 돌리려면 LEARN_ES_URL 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 인덱스는 `index` 픽스처로 만들고 테스트가 끝나면 지운다. 이름에 uuid 를 붙여 실행 간 충돌을 막는다.
- 08장은 docker-compose.cluster.yml 의 3 노드 클러스터(127.0.0.1:19201~19203)를 `cluster_es` 로 쓴다.
"""
import os
import shutil
import subprocess
import time
import uuid

import pytest
from elasticsearch import Elasticsearch

ES_URL = os.environ.get("LEARN_ES_URL", "http://127.0.0.1:19200")
CLUSTER_URLS = os.environ.get("LEARN_ES_CLUSTER_URLS", "http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203").split(",")
CONTAINER = os.environ.get("LEARN_ES_CONTAINER", "learn-elasticsearch")


def wait_for(pred, timeout=30, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def _client_or_skip(urls, hint):
    client = Elasticsearch(urls, request_timeout=30)
    try:
        client.info()
    except Exception as e:
        pytest.skip(f"Elasticsearch {urls} 에 접근할 수 없음 ({type(e).__name__}). elasticsearch/ 에서 `{hint}`")
    return client


@pytest.fixture(scope="session")
def es():
    return _client_or_skip([ES_URL], "docker compose up -d --wait --build")


@pytest.fixture(scope="session")
def cluster_es():
    return _client_or_skip(CLUSTER_URLS, "docker compose -f docker-compose.cluster.yml up -d --wait")


def _index_factory(client):
    created = []

    def make(prefix="t", **body):
        """make(prefix="t", mappings=..., settings=...) -> 새 인덱스 이름. 테스트가 끝나면 지운다."""
        name = f"learn-{prefix}-{uuid.uuid4().hex[:8]}"
        client.indices.create(index=name, **body)
        created.append(name)
        return name

    yield make
    for name in created:
        client.indices.delete(index=name, ignore_unavailable=True)


@pytest.fixture
def index(es):
    yield from _index_factory(es)


@pytest.fixture
def cluster_index(cluster_es):
    yield from _index_factory(cluster_es)


def docker(*args, check=True, timeout=60) -> str:
    """docker CLI 를 실행한다. docker 가 없으면 skip."""
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너를 다룰 수 없음")
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stderr.strip()}")
    return r.stdout


def node(name, action):
    """08장: 클러스터 노드 하나를 멈추거나 다시 띄운다. docker 컨테이너 learn-<name> 이 있으면 docker 로, 아니면 scripts/es-local.sh 로."""
    assert action in ("stop", "start")
    if shutil.which("docker") and subprocess.run(["docker", "inspect", f"learn-{name}"], capture_output=True).returncode == 0:
        docker(action, f"learn-{name}", timeout=120)
        return
    script = os.path.join(os.path.dirname(__file__), "..", "scripts", "es-local.sh")
    r = subprocess.run([script, f"node-{action}", name], capture_output=True, text=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(f"$ es-local.sh node-{action} {name}\n{r.stderr.strip()}")
