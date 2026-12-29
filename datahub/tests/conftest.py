"""docker-compose.yml 로 띄운 로컬 DataHub(GMS http://127.0.0.1:17080, UI :17002) 에 붙는 공용 픽스처.

- GMS 가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
- 다른 서버로 돌리려면 LEARN_DATAHUB_GMS_URL 로 지정한다 (실제 운영 인스턴스에 절대 돌리지 않는다).
- 테스트가 만드는 엔터티는 `unique(prefix)` 이름(`learn_<prefix>_<uuid8>`, 플랫폼 `learn`) 으로 짓고 모듈의 `urns`
  픽스처에 등록해 끝나면 hard delete 한다. 한 모듈 안의 테스트는 상태를 공유한다.
- 검색/그래프 인덱스는 Kafka(MCL) 를 거쳐 비동기로 갱신되므로 `wait_for`/`wait_indexed` 로 기다린다.
"""
import os
import subprocess
import sys
import time
import uuid
import warnings
from pathlib import Path

import pytest
import requests

warnings.filterwarnings("ignore", message=".*datahub SDK.*experimental.*")

from datahub.emitter.mce_builder import make_dataset_urn  # noqa: E402
from datahub.emitter.rest_emitter import DatahubRestEmitter  # noqa: E402
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph  # noqa: E402
from datahub.sdk import DataHubClient  # noqa: E402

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

GMS = os.environ.get("LEARN_DATAHUB_GMS_URL", "http://127.0.0.1:17080")
FRONTEND = os.environ.get("LEARN_DATAHUB_FRONTEND_URL", "http://127.0.0.1:17002")
SEARCH = os.environ.get("LEARN_DATAHUB_SEARCH_URL", "http://127.0.0.1:17200")
KAFKA = os.environ.get("LEARN_DATAHUB_KAFKA", "127.0.0.1:17092")
MYSQL = dict(host="127.0.0.1", port=int(os.environ.get("LEARN_DATAHUB_MYSQL_PORT", "17306")),
             user="root", password=os.environ.get("LEARN_DATAHUB_MYSQL_PASSWORD", ""), database="datahub")
PLATFORM = "learn"
ENV = "PROD"
UI_USER, UI_PASSWORD = "datahub", "datahub"
os.environ.setdefault("DATAHUB_GMS_URL", GMS)   # CLI(`datahub ...`) 도 같은 서버를 보게 한다
os.environ.setdefault("DATAHUB_TELEMETRY_ENABLED", "false")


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


def unique(prefix):
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


def dataset_urn(name, platform=PLATFORM, env=ENV):
    return make_dataset_urn(platform, name, env)


def gql(graph, query, variables=None):
    return graph.execute_graphql(query, variables or {})


def openapi(method, path, **kw):
    """GMS OpenAPI(`/openapi/...`) 호출. 상태 코드 검사는 호출자가 한다."""
    return requests.request(method, f"{GMS}/openapi{path}", timeout=60, **kw)


def search_urns(graph, urn=None, query="*", entity_types=None, extra_filters=None):
    """검색 인덱스에서 urn 목록을 가져온다 (urn 을 주면 그 하나만 EQUAL 필터)."""
    filters = list(extra_filters or [])
    if urn:
        filters.append({"field": "urn", "values": [urn], "condition": "EQUAL"})
    return list(graph.get_urns_by_filter(query=query, entity_types=entity_types, extraFilters=filters or None))


def wait_indexed(graph, urn, present=True, timeout=30):
    """urn 이 검색 인덱스에 보일(present=True)/빠질(False) 때까지 기다린다."""
    return wait_for(lambda: (urn in search_urns(graph, urn=urn)) == present, timeout=timeout,
                    what=f"{urn} indexed={present}")


def cli(*args, env=None, check=True, input=None):
    """`datahub ...` CLI 를 subprocess 로 돌린다 (venv 의 datahub 모듈, DATAHUB_GMS_URL 은 환경에서)."""
    e = dict(os.environ, **(env or {}))
    r = subprocess.run([sys.executable, "-m", "datahub", *args], capture_output=True, text=True, env=e,
                       input=input, timeout=300)
    if check and r.returncode != 0:
        raise AssertionError(f"datahub {' '.join(args)} 실패(rc={r.returncode}):\n{r.stdout}\n{r.stderr}")
    return r


def docker_exec(container, *cmd, check=True):
    r = subprocess.run(["docker", "exec", container, *cmd], capture_output=True, text=True, timeout=300)
    if check and r.returncode != 0:
        raise AssertionError(f"docker exec {container} {' '.join(cmd)} 실패:\n{r.stdout}\n{r.stderr}")
    return r.stdout


def ui_login(user=UI_USER, password=UI_PASSWORD):
    """frontend 에 로그인한 requests.Session (PLAY_SESSION 쿠키). GraphQL 은 `{FRONTEND}/api/v2/graphql`."""
    s = requests.Session()
    r = s.post(f"{FRONTEND}/logIn", json={"username": user, "password": password}, timeout=30)
    if r.status_code != 200:
        raise AssertionError(f"frontend 로그인 실패 {r.status_code}: {r.text[:200]}")
    return s


def ui_gql(session, query, variables=None):
    r = session.post(f"{FRONTEND}/api/v2/graphql", json={"query": query, "variables": variables or {}}, timeout=60)
    r.raise_for_status()
    return r.json()


@pytest.fixture(scope="session")
def gms():
    try:
        r = requests.get(f"{GMS}/health", timeout=5)
        ok = r.status_code == 200
    except Exception as e:
        ok = False
        r = e
    if not ok:
        pytest.skip(f"DataHub GMS {GMS} 에 접근할 수 없음 ({r}). datahub/ 에서 `cp .env.example .env && docker compose up -d --wait`")
    return GMS


@pytest.fixture(scope="session")
def graph(gms):
    g = DataHubGraph(DatahubClientConfig(server=gms))
    yield g
    g.close()


@pytest.fixture(scope="session")
def client(graph):
    return DataHubClient(graph=graph)


@pytest.fixture(scope="session")
def emitter(gms):
    return DatahubRestEmitter(gms)


@pytest.fixture(scope="session")
def ui(gms):
    try:
        return ui_login()
    except Exception as e:
        pytest.skip(f"frontend {FRONTEND} 에 로그인할 수 없음: {e}")


@pytest.fixture(scope="module")
def urns(graph):
    """모듈이 만든 엔터티 urn 등록부. 끝나면 역순으로 hard delete 한다."""
    created = []
    yield created
    for u in reversed(created):
        try:
            graph.delete_entity(u, hard=True)
        except Exception as e:  # 정리 실패는 다음 테스트를 막지 않는다
            print(f"cleanup {u}: {e}")


@pytest.fixture(scope="session")
def mysql_conn():
    import pymysql
    try:
        conn = pymysql.connect(**MYSQL, autocommit=True, connect_timeout=5)
    except Exception as e:
        pytest.skip(f"DataHub MySQL {MYSQL['host']}:{MYSQL['port']} 에 접근할 수 없음: {e}")
    yield conn
    conn.close()
