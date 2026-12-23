"""notes/03-ingress.md 의 증거. ingress-nginx 가 설치되어 있어야 한다 (manifests/00-cluster/install-ingress.sh)."""
import json
import os
import subprocess
import urllib.error
import urllib.request

import pytest

from conftest import CONTEXT, MANIFESTS, kubectl, wait_for

NS = "learn-test-03"
DIR = MANIFESTS / "03-ingress"
PORT = int(os.environ.get("LEARN_INGRESS_PORT", "18080"))  # kind-config.yaml 의 hostPort


def http(path, host=None):
    req = urllib.request.Request(f"http://localhost:{PORT}{path}", headers={"Host": host} if host else {})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return None, ""


@pytest.fixture(scope="module", autouse=True)
def ingress_controller():
    ready = kubectl("get", "deploy", "ingress-nginx-controller", "-n", "ingress-nginx",
                    "-o", "jsonpath={.status.readyReplicas}", check=False)
    if ready not in ("1", "2", "3"):
        pytest.skip("ingress-nginx 컨트롤러가 없음: manifests/00-cluster/install-ingress.sh 실행")


def apply_or_skip(path, ns):
    """ingress-nginx 의 validating webhook 은 다른 네임스페이스라도 같은 host+path 의 Ingress 를 거부한다.
    직접 실습 중인 리소스와 겹치면 지우지 않고 skip 한다."""
    r = subprocess.run(
        ["kubectl", "--context", CONTEXT, "-n", ns, "apply", "-f", str(path)],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        if "already defined in ingress" in r.stderr:
            pytest.skip(f"같은 경로의 Ingress 가 이미 있음 (실습 중인 리소스 정리 후 재실행): {r.stderr.strip()}")
        raise RuntimeError(r.stderr.strip())


@pytest.fixture(scope="module", autouse=True)
def apps(ns, ingress_controller):
    apply_or_skip(DIR / "01-apps.yaml", ns)
    apply_or_skip(DIR / "02-ingress.yaml", ns)
    for d in ("shop", "blog"):
        kubectl("rollout", "status", f"deploy/{d}", "--timeout=180s", ns=ns)
    # 컨트롤러가 규칙을 읽어 nginx 를 리로드할 때까지 몇 초 걸린다
    wait_for(lambda: http("/shop")[0] == 200, timeout=90, what="Ingress 규칙 반영")


@pytest.fixture(scope="module")
def echo(ns, apps):
    apply_or_skip(DIR / "03-echo-rewrite.yaml", ns)
    kubectl("rollout", "status", "deploy/echo", "--timeout=180s", ns=ns)
    wait_for(lambda: http("/echo/ping")[0] == 200, timeout=90, what="echo Ingress 반영")


def test_path_based_routing():
    assert "SHOP service" in http("/shop")[1]
    assert "BLOG service" in http("/blog")[1]
    assert "SHOP service" in http("/shop/items")[1]     # /shop(/|$)(.*) 이므로 하위 경로도


def test_unmatched_path_is_404():
    assert http("/nothing")[0] == 404


def test_host_based_routing():
    assert "SHOP service" in http("/", host="shop.local")[1]
    assert "BLOG service" in http("/anything", host="blog.local")[1]


def test_rewrite_target_strips_prefix(echo):
    """/echo/items 로 보내면 백엔드는 /items 로 받는다 (rewrite-target: /$2)."""
    status, body = http("/echo/items?x=1")
    assert status == 200
    assert json.loads(body)["path"] == "/items"
