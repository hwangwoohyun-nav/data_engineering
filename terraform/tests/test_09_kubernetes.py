"""notes/09-kubernetes.md 의 증거: kubernetes/helm 프로바이더로 kind 에 리소스 생성, drift 복구, ConfigMap 해시 롤링, destroy."""
import json
import os
import subprocess

import pytest

from conftest import apply, changes, destroy, init, outputs, plan_json, tf

CONFIG = "09-kubernetes"
CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
NS = "learn-tf-09"


def kubectl(*args, check=True):
    r = subprocess.run(["kubectl", "--context", CONTEXT, "-n", NS, *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(r.stderr)
    return r.stdout.strip()


@pytest.fixture(scope="module", autouse=True)
def cluster():
    r = subprocess.run(["kubectl", "--context", CONTEXT, "get", "nodes", "--request-timeout=10s"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip(f"kubectl 컨텍스트 '{CONTEXT}' 에 접근할 수 없음")
    subprocess.run(["kind", "load", "docker-image", "nginx:1.27-alpine", "--name", "learn"], capture_output=True)
    yield
    subprocess.run(["kubectl", "--context", CONTEXT, "delete", "ns", NS, "--ignore-not-found", "--wait=false"],
                   capture_output=True)


def ctx_var():
    return ["-var", f"context={CONTEXT}"]


def test_validate_passes_but_plan_needs_the_api_server_for_manifest(workdir):
    init(workdir)
    tf("validate", "-no-color", cwd=workdir)
    r = tf("plan", "-no-color", "-var", "context=no-such-context", cwd=workdir, check=False)
    assert r.returncode == 1
    assert "kubernetes_manifest" in r.stderr or "context" in r.stderr.lower()


def test_apply_creates_namespace_workload_quota_and_helm_release(workdir):
    apply(workdir, *ctx_var())
    out = outputs(workdir)
    assert out["helm_status"] == "deployed" and out["deployment_generation"] == 1
    assert out["service_cluster_ip"].startswith("10.")
    dep = json.loads(kubectl("get", "deploy", "web", "-o", "json"))
    assert dep["status"]["readyReplicas"] == 1                          # wait_for_rollout = true
    assert kubectl("get", "cm", "web-config", "-o", "jsonpath={.data.index\\.html}") == "<h1>hello from terraform</h1>"
    assert kubectl("get", "cm", "hello-hello", "-o", "jsonpath={.data.message}") == "from helm"
    assert kubectl("get", "quota", "pods-quota", "-o", "jsonpath={.spec.hard.pods}") == "10"
    # helm 도 자기 장부(Secret sh.helm.release.v1.*)를 쓴다
    assert "sh.helm.release.v1.hello.v1" in kubectl("get", "secret", "-o", "name")


def test_scaling_outside_is_reverted_as_drift(workdir):
    kubectl("scale", "deploy/web", "--replicas=2")
    plan = plan_json(workdir, *ctx_var())
    assert changes(plan) == {"kubernetes_deployment_v1.web": ["update"]}
    rc = {r["address"]: r["change"] for r in plan["resource_changes"]}["kubernetes_deployment_v1.web"]
    assert rc["before"]["spec"][0]["replicas"] == "2" and rc["after"]["spec"][0]["replicas"] == "1"
    apply(workdir, *ctx_var())
    assert kubectl("get", "deploy", "web", "-o", "jsonpath={.spec.replicas}") == "1"


def test_configmap_change_rolls_the_deployment_in_place(workdir):
    rs_before = set(kubectl("get", "rs", "-o", "name").split())
    gen_before = outputs(workdir)["deployment_generation"]             # 앞 테스트의 replicas 복구로 이미 2
    plan = plan_json(workdir, *ctx_var(), "-var", "message=changed")
    assert changes(plan) == {"kubernetes_config_map_v1.cfg": ["update"], "kubernetes_deployment_v1.web": ["update"]}
    apply(workdir, *ctx_var(), "-var", "message=changed")
    assert outputs(workdir)["deployment_generation"] == gen_before + 1
    rs_after = set(kubectl("get", "rs", "-o", "name").split())
    assert len(rs_after - rs_before) == 1                               # 새 ReplicaSet (롤링)
    assert kubectl("get", "cm", "web-config", "-o", "jsonpath={.data.index\\.html}") == "<h1>changed</h1>"


def test_destroy_removes_everything_including_helm_objects(workdir):
    r = destroy(workdir, *ctx_var(), "-var", "message=changed")
    assert "Resources: 6 destroyed" in r.stdout
    log = r.stdout
    assert log.index("helm_release.hello: Destruction complete") < log.index("kubernetes_namespace_v1.ns: Destruction complete")
    r = subprocess.run(["kubectl", "--context", CONTEXT, "get", "ns", NS], capture_output=True, text=True)
    assert r.returncode != 0 or "Terminating" in r.stdout
