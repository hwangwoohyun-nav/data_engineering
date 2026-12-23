"""kubectl 을 subprocess 로 호출하는 공용 헬퍼.

- 컨텍스트: 기본 `kind-learn`. 환경변수 LEARN_KUBE_CONTEXT 로 바꿀 수 있다.
  실수로 실제 클러스터를 건드리지 않도록 항상 --context 를 명시한다.
- 네임스페이스: 모듈마다 `NS` 상수를 두고 `ns` 픽스처가 만들고 지운다.
"""
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

MANIFESTS = Path(__file__).resolve().parent.parent / "manifests"
CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")


def kubectl(*args, ns=None, check=True, input=None, timeout=240) -> str:
    cmd = ["kubectl", "--context", CONTEXT]
    if ns:
        cmd += ["-n", ns]
    cmd += [str(a) for a in args]
    r = subprocess.run(cmd, capture_output=True, text=True, input=input, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout.strip()


def get_json(*args, ns=None) -> dict:
    return json.loads(kubectl(*args, "-o", "json", ns=ns))


def pods(ns, selector, running_only=False) -> dict[str, dict]:
    """이름 → Pod 객체. running_only 면 Running 이고 삭제 중이 아닌 것만."""
    items = get_json("get", "pods", "-l", selector, ns=ns)["items"]
    out = {}
    for p in items:
        if running_only and (
            p["status"].get("phase") != "Running" or p["metadata"].get("deletionTimestamp")
        ):
            continue
        out[p["metadata"]["name"]] = p
    return out


def wait_for(pred, timeout=120, interval=2, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


@pytest.fixture(scope="session", autouse=True)
def cluster():
    r = subprocess.run(
        ["kubectl", "--context", CONTEXT, "get", "nodes", "--request-timeout=10s"],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        pytest.skip(
            f"kubectl 컨텍스트 '{CONTEXT}' 에 접근할 수 없음. "
            "kind create cluster --config manifests/00-cluster/kind-config.yaml"
        )


@pytest.fixture(scope="module")
def ns(request):
    name = request.module.NS
    # 이전 실행이 지우는 중(Terminating)이면 끝날 때까지 기다린다
    wait_for(lambda: kubectl("get", "ns", name, "--ignore-not-found") == "",
             timeout=180, what=f"네임스페이스 {name} 정리")
    kubectl("create", "ns", name)
    yield name
    kubectl("delete", "ns", name, "--wait=false", check=False)
