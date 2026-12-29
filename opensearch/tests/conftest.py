"""docker-compose.yml 로 띄운 로컬 OpenSearch(https://127.0.0.1:19250, 보안 플러그인 on)에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait --build` 안내).
- admin 비밀번호는 `.env` 의 LEARN_OPENSEARCH_PASSWORD 에서 읽는다 (커밋하지 않는다).
- 다른 서버로 돌리려면 LEARN_OPENSEARCH_URL 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 인덱스는 `index` 픽스처로 만들고 테스트가 끝나면 지운다. 이름에 uuid 를 붙여 실행 간 충돌을 막는다.
- 08장은 docker-compose.cluster.yml 의 3 노드 클러스터(127.0.0.1:19251~19253)를 `cluster_osc` 로 쓴다.
- 플러그인 REST(`_plugins/...`) 는 `osc.http.get/post/put/delete(path, body=)` 로 부른다.
"""
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest
from opensearchpy import OpenSearch

ROOT = Path(__file__).resolve().parent.parent


def _load_env():
    """`.env` 의 KEY=VALUE 를 환경 변수에 넣는다 (이미 있는 값은 그대로)."""
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()

URL = os.environ.get("LEARN_OPENSEARCH_URL", "https://127.0.0.1:19250")
CLUSTER_URLS = os.environ.get("LEARN_OPENSEARCH_CLUSTER_URLS",
                              "https://127.0.0.1:19251,https://127.0.0.1:19252,https://127.0.0.1:19253").split(",")
USER = os.environ.get("LEARN_OPENSEARCH_USER", "admin")
PASSWORD = os.environ.get("LEARN_OPENSEARCH_PASSWORD", "")
CONTAINER = os.environ.get("LEARN_OPENSEARCH_CONTAINER", "learn-opensearch")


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


def make_client(urls=None, user=USER, password=PASSWORD, **kw):
    """보안 플러그인(자체 서명 데모 인증서 + basic auth) 에 맞춘 클라이언트. 12장이 다른 사용자로 쓴다."""
    urls = urls or [URL]
    return OpenSearch(hosts=urls, http_auth=(user, password) if user else None,
                      use_ssl=urls[0].startswith("https"), verify_certs=False, ssl_show_warn=False,
                      timeout=30, **kw)


def _client_or_skip(urls, hint):
    if not PASSWORD:
        pytest.skip("LEARN_OPENSEARCH_PASSWORD 가 없음. opensearch/ 에서 `cp .env.example .env`")
    client = make_client(urls)
    try:
        client.info()
    except Exception as e:
        pytest.skip(f"OpenSearch {urls} 에 접근할 수 없음 ({type(e).__name__}). opensearch/ 에서 `{hint}`")
    return client


@pytest.fixture(scope="session")
def osc():
    return _client_or_skip([URL], "docker compose up -d --wait --build")


@pytest.fixture(scope="session")
def cluster_osc():
    return _client_or_skip(CLUSTER_URLS, "docker compose -f docker-compose.cluster.yml up -d --wait --build")


def _index_factory(client):
    created = []

    def make(prefix="t", **body):
        """make(prefix="t", mappings=..., settings=...) -> 새 인덱스 이름. 테스트가 끝나면 지운다."""
        name = f"learn-{prefix}-{uuid.uuid4().hex[:8]}"
        client.indices.create(index=name, body=body or None)
        created.append(name)
        return name

    yield make
    for name in created:
        client.indices.delete(index=name, ignore_unavailable=True)


@pytest.fixture
def index(osc):
    yield from _index_factory(osc)


@pytest.fixture
def cluster_index(cluster_osc):
    yield from _index_factory(cluster_osc)


def docker(*args, check=True, timeout=60) -> str:
    """docker CLI 를 실행한다. docker 가 없으면 skip."""
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너를 다룰 수 없음")
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stderr.strip()}")
    return r.stdout


def node(name, action):
    """08장: 클러스터 노드 컨테이너 learn-<name> 을 멈추거나 다시 띄운다."""
    assert action in ("stop", "start")
    docker(action, f"learn-{name}", timeout=120)
