"""notes/09-app.md 의 증거. 01~08 에서 배운 것을 Helm 차트 하나로 묶은 3-tier 앱."""
import json
import os
import shutil
import subprocess
import urllib.error
import urllib.request

import pytest

from conftest import CONTEXT, MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-09"
CHART = MANIFESTS / "09-app" / "todo"
RELEASE = "todo"
HOST = "todo.local"
PORT = int(os.environ.get("LEARN_INGRESS_PORT", "18080"))

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm CLI 없음")


def helm(*args, ns=None) -> str:
    cmd = ["helm", "--kube-context", CONTEXT, "-n", ns, *map(str, args)]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=400)
    if r.returncode != 0:
        raise RuntimeError(f"$ {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout.strip()


def http(path, method="GET", body=None):
    headers = {"Host": HOST}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers |= {"Content-Type": "application/json", "Prefer": "return=representation"}
    req = urllib.request.Request(f"http://localhost:{PORT}{path}", data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return None, ""


def todos():
    status, body = http("/api/todos")
    return json.loads(body) if status == 200 else None


def sql(ns, query) -> str:
    return kubectl("exec", f"{RELEASE}-db-0", "--", "psql", "-U", "postgres", "-tAc", query, ns=ns)


@pytest.fixture(scope="module", autouse=True)
def ingress_controller():
    ready = kubectl("get", "deploy", "ingress-nginx-controller", "-n", "ingress-nginx",
                    "-o", "jsonpath={.status.readyReplicas}", check=False)
    if ready not in ("1", "2", "3"):
        pytest.skip("ingress-nginx 컨트롤러가 없음: manifests/00-cluster/install-ingress.sh 실행")


def test_install_brings_up_all_three_tiers(ns):
    helm("install", RELEASE, CHART, "--wait", "--timeout", "300s", ns=ns)
    assert len(pods(ns, f"app={RELEASE}-db", running_only=True)) == 1
    assert len(pods(ns, f"app={RELEASE}-backend", running_only=True)) == 2
    assert len(pods(ns, f"app={RELEASE}-frontend", running_only=True)) == 2
    assert get_json("get", "pvc", f"data-{RELEASE}-db-0", ns=ns)["status"]["phase"] == "Bound"
    assert sql(ns, "select count(*) from todos") == "2"          # init.sql 이 실행됐다


def test_request_flows_ingress_to_frontend_to_backend_to_db():
    wait_for(lambda: http("/")[0] == 200, timeout=90, what="Ingress 규칙 반영")
    assert "<title>Todo</title>" in http("/")[1]                    # 프론트: ConfigMap 의 index.html
    rows = wait_for(todos, timeout=60, what="/api/todos 응답")       # 프록시 -> PostgREST -> PostgreSQL
    assert [r["task"] for r in rows] == ["learn kubernetes", "ship it"]


def test_api_write_lands_in_database(ns):
    status, body = http("/api/todos", method="POST", body={"task": "from test"})
    assert status == 201, body
    assert json.loads(body)[0]["task"] == "from test"
    assert sql(ns, "select task from todos where id = 3") == "from test"


def test_backend_reads_from_db_via_service_env_and_secret(ns):
    backend = next(iter(pods(ns, f"app={RELEASE}-backend").values()))
    env = {e["name"]: e for e in backend["spec"]["containers"][0]["env"]}
    assert env["PGRST_DB_URI"]["value"].startswith(f"postgres://postgres:$(POSTGRES_PASSWORD)@{RELEASE}-db:5432")
    assert env["POSTGRES_PASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == f"{RELEASE}-db"
    # 비밀번호는 매니페스트 어디에도 평문으로 없고 Secret 에만 있다
    assert "learn-only-password" not in json.dumps(backend)


def test_data_survives_db_pod_restart(ns):
    kubectl("delete", "pod", f"{RELEASE}-db-0", "--now", ns=ns)
    kubectl("wait", "--for=condition=Ready", f"pod/{RELEASE}-db-0", "--timeout=180s", ns=ns)
    assert sql(ns, "select count(*) from todos") == "3"             # PVC 에 남아 있다
    # 백엔드는 끊긴 DB 연결을 스스로 다시 맺는다
    rows = wait_for(lambda: (t := todos()) and len(t) == 3 and t, timeout=90, interval=3, what="백엔드 재연결")
    assert rows[2]["task"] == "from test"


def test_frontend_pod_loss_is_invisible_through_ingress(ns):
    victim = sorted(pods(ns, f"app={RELEASE}-frontend"))[0]
    kubectl("delete", "pod", victim, "--wait=false", ns=ns)
    for _ in range(5):
        assert http("/api/todos")[0] == 200                         # 남은 replica 가 받는다
    wait_for(lambda: len(pods(ns, f"app={RELEASE}-frontend", running_only=True)) == 2, timeout=120, what="복구")


def test_upgrade_scales_backend_and_helm_test_passes(ns):
    helm("upgrade", RELEASE, CHART, "--set", "backend.replicas=3", "--wait", "--timeout", "300s", ns=ns)
    assert len(pods(ns, f"app={RELEASE}-backend", running_only=True)) == 3
    assert json.loads(helm("list", "-o", "json", ns=ns))[0]["revision"] == "2"
    helm("test", RELEASE, "--timeout", "120s", ns=ns)


def test_uninstall_keeps_the_database_volume(ns):
    helm("uninstall", RELEASE, "--wait", ns=ns)
    assert kubectl("get", "deploy,sts,svc,ingress", "-o", "name", ns=ns) == ""
    assert get_json("get", "pvc", f"data-{RELEASE}-db-0", ns=ns)["status"]["phase"] == "Bound"   # 데이터는 남긴다
    kubectl("delete", "pvc", f"data-{RELEASE}-db-0", ns=ns)
