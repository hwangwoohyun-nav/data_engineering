"""notes/05-namespace-rbac-quota.md 의 증거. learn-test-05 와 learn-test-05-b 두 네임스페이스를 쓴다."""
import subprocess
import uuid

import pytest

from conftest import CONTEXT, MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-05"
NS_B = "learn-test-05-b"
DIR = MANIFESTS / "05-namespace-rbac-quota"
SA = f"system:serviceaccount:{NS}:dev-sa"


@pytest.fixture(scope="module")
def ns_b():
    wait_for(lambda: kubectl("get", "ns", NS_B, "--ignore-not-found") == "", timeout=180, what=f"{NS_B} 정리")
    kubectl("create", "ns", NS_B)
    yield NS_B
    kubectl("delete", "ns", NS_B, "--wait=false", check=False)


def apply_err(path, ns) -> str:
    """apply 가 실패하면 stderr 를, 성공하면 빈 문자열을 돌려준다."""
    r = subprocess.run(["kubectl", "--context", CONTEXT, "-n", ns, "apply", "-f", str(path)],
                       capture_output=True, text=True)
    return "" if r.returncode == 0 else r.stderr.strip()


def can_i(verb, resource, ns) -> bool:
    out = kubectl("auth", "can-i", verb, resource, f"--as={SA}", ns=ns, check=False)
    return out == "yes"


def endpoints_ready(ns, svc) -> bool:
    slices = get_json("get", "endpointslice", "-l", f"kubernetes.io/service-name={svc}", ns=ns)["items"]
    return any(ep.get("conditions", {}).get("ready") for s in slices for ep in (s.get("endpoints") or []))


def run_in(ns, *cmd) -> str:
    return kubectl("run", f"tmp-{uuid.uuid4().hex[:6]}", "--rm", "-i", "--restart=Never",
                   "--image=busybox:1.36", "--", *cmd, ns=ns)


def test_namespace_is_cluster_scoped_but_pod_is_namespaced():
    cluster_scoped = kubectl("api-resources", "--namespaced=false", "-o", "name").splitlines()
    namespaced = kubectl("api-resources", "--namespaced=true", "-o", "name").splitlines()
    assert "namespaces" in cluster_scoped and "nodes" in cluster_scoped and "persistentvolumes" in cluster_scoped
    assert "pods" in namespaced and "services" in namespaced and "persistentvolumeclaims" in namespaced


def test_same_names_coexist_in_different_namespaces(ns, ns_b):
    kubectl("apply", "-f", DIR / "02-web.yaml", ns=ns)
    kubectl("apply", "-f", DIR / "02-web.yaml", ns=ns_b)
    for n in (ns, ns_b):
        kubectl("wait", "--for=condition=Ready", "pod/web", "--timeout=120s", ns=n)
        # Pod 가 Ready 여도 Service 엔드포인트가 kube-proxy 에 반영되기까지 몇 초 걸린다 (아니면 connection refused)
        wait_for(lambda: endpoints_ready(n, "web"), timeout=60, what=f"{n}/web 엔드포인트")
    assert get_json("get", "pod", "web", ns=ns)["metadata"]["uid"] != get_json("get", "pod", "web", ns=ns_b)["metadata"]["uid"]


def test_service_dns_is_namespace_scoped(ns, ns_b):
    own = run_in(ns, "wget", "-qO-", "http://web")                                  # 같은 네임스페이스: 짧은 이름
    other = run_in(ns, "wget", "-qO-", f"http://web.{ns_b}.svc.cluster.local")      # 다른 네임스페이스: FQDN
    assert "Welcome to nginx!" in own and "Welcome to nginx!" in other
    # 짧은 이름은 자기 네임스페이스에서만 풀린다: 존재하지 않는 이름은 실패
    r = subprocess.run(["kubectl", "--context", CONTEXT, "-n", ns, "run", f"tmp-{uuid.uuid4().hex[:6]}",
                        "--rm", "-i", "--restart=Never", "--image=busybox:1.36", "--",
                        "wget", "-qO-", "-T", "3", "http://web-b-only"], capture_output=True, text=True)
    assert r.returncode != 0


def test_role_limits_verbs_and_is_confined_to_its_namespace(ns, ns_b):
    kubectl("apply", "-f", DIR / "03-rbac.yaml", ns=ns)
    assert can_i("list", "pods", ns) is True
    assert can_i("get", "pods/log", ns) is True
    assert can_i("delete", "pods", ns) is False          # Role 에 없는 verb
    assert can_i("list", "services", ns) is False        # Role 에 없는 resource
    assert can_i("list", "pods", ns_b) is False          # Role/RoleBinding 은 네임스페이스 안에서만

    # 실제 요청도 동일하게 동작한다 (--as 로 ServiceAccount 로 가장)
    assert "web" in kubectl("get", "pods", f"--as={SA}", ns=ns)
    r = subprocess.run(["kubectl", "--context", CONTEXT, "-n", ns, "delete", "pod", "web", f"--as={SA}"],
                       capture_output=True, text=True)
    assert r.returncode != 0 and "forbidden" in r.stderr.lower()


def test_quota_rejects_pod_without_requests(ns):
    kubectl("delete", "-f", DIR / "02-web.yaml", "--now", ns=ns)       # 쿼터 계산을 깨끗하게
    kubectl("apply", "-f", DIR / "04-resourcequota.yaml", ns=ns)
    wait_for(lambda: get_json("get", "quota", "compute-quota", ns=ns).get("status", {}).get("hard"),
             timeout=30, what="쿼터 status 계산")
    err = apply_err(DIR / "02-web.yaml", ns)        # web Pod 는 resources 가 없다
    assert "must specify" in err and "requests.cpu" in err
    kubectl("delete", "-f", DIR / "02-web.yaml", "--ignore-not-found", ns=ns)  # Service 는 만들어졌으므로 정리


def test_limitrange_fills_default_resources(ns):
    kubectl("apply", "-f", DIR / "05-limitrange.yaml", ns=ns)
    assert apply_err(DIR / "02-web.yaml", ns) == ""   # 이제 같은 Pod 가 만들어진다
    res = get_json("get", "pod", "web", ns=ns)["spec"]["containers"][0]["resources"]
    assert res["requests"] == {"cpu": "100m", "memory": "64Mi"}
    assert res["limits"] == {"cpu": "200m", "memory": "128Mi"}
    kubectl("delete", "-f", DIR / "02-web.yaml", "--now", ns=ns)


def test_quota_caps_pod_count_and_rest_wait_in_replicaset_events(ns):
    kubectl("apply", "-f", DIR / "06-deploy-many.yaml", ns=ns)
    wait_for(lambda: len(pods(ns, "app=many", running_only=True)) == 3, timeout=120, what="Pod 3개")
    used = get_json("get", "quota", "compute-quota", ns=ns)["status"]["used"]
    assert used["pods"] == "3"
    assert used["requests.cpu"] == "300m"           # 100m × 3 (LimitRange 기본값)
    deploy = get_json("get", "deploy", "many", ns=ns)
    assert deploy["spec"]["replicas"] == 5 and deploy["status"]["availableReplicas"] == 3
    events = kubectl("get", "events", "--field-selector", "reason=FailedCreate", "-o",
                     "jsonpath={.items[*].message}", ns=ns)
    assert "exceeded quota" in events


def test_pod_over_quota_is_rejected_at_creation_not_pending(ns):
    err = apply_err(DIR / "07-big-pod.yaml", ns)
    assert "exceeded quota" in err and "requests.cpu" in err
    assert kubectl("get", "pod", "big", "--ignore-not-found", ns=ns) == ""   # Pending 으로도 안 남는다
