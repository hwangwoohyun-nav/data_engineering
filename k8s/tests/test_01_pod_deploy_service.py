"""notes/01-pod-deploy-service.md 의 증거. 네임스페이스 learn-test-01 을 공유하며 순서대로 실행된다."""
import uuid

from conftest import MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-01"
DIR = MANIFESTS / "01-pod-deploy-service"


def image_of(ns, deploy):
    return get_json("get", "deploy", deploy, ns=ns)["spec"]["template"]["spec"]["containers"][0]["image"]


def test_bare_pod_is_gone_for_good_after_delete(ns):
    """Pod 를 직접 만들면 지웠을 때 아무도 되살리지 않는다."""
    kubectl("apply", "-f", DIR / "01-pod.yaml", ns=ns)
    kubectl("wait", "--for=condition=Ready", "pod/hello-pod", "--timeout=120s", ns=ns)
    assert list(pods(ns, "app=hello")) == ["hello-pod"]

    kubectl("delete", "pod", "hello-pod", "--now", ns=ns)
    assert pods(ns, "app=hello") == {}


def test_deployment_creates_replicaset_which_creates_pods(ns):
    """Deployment -> ReplicaSet -> Pod 계층. ownerReferences 로 확인."""
    kubectl("apply", "-f", DIR / "02-deployment.yaml", ns=ns)
    kubectl("rollout", "status", "deploy/hello-deploy", "--timeout=180s", ns=ns)

    rs = get_json("get", "rs", "-l", "app=hello-deploy", ns=ns)["items"]
    assert len(rs) == 1
    assert rs[0]["metadata"]["ownerReferences"][0]["kind"] == "Deployment"

    ps = pods(ns, "app=hello-deploy", running_only=True)
    assert len(ps) == 3
    for p in ps.values():
        assert p["metadata"]["ownerReferences"][0]["kind"] == "ReplicaSet"


def test_deployment_self_heals_when_a_pod_is_deleted(ns):
    before = pods(ns, "app=hello-deploy", running_only=True)
    victim = sorted(before)[0]
    kubectl("delete", "pod", victim, "--wait=false", ns=ns)

    def healed():
        now = pods(ns, "app=hello-deploy", running_only=True)
        return now if (len(now) == 3 and victim not in now) else None

    after = wait_for(healed, timeout=120, what="새 Pod 로 3개 복구")
    assert victim not in after                 # 죽은 건 돌아오지 않고
    assert len(set(after) - set(before)) == 1  # 새 이름의 Pod 가 하나 생겼다


def test_scale_changes_pod_count(ns):
    kubectl("scale", "deploy/hello-deploy", "--replicas=5", ns=ns)
    kubectl("rollout", "status", "deploy/hello-deploy", "--timeout=180s", ns=ns)
    assert len(pods(ns, "app=hello-deploy", running_only=True)) == 5


def test_rolling_update_and_undo(ns):
    assert image_of(ns, "hello-deploy") == "nginx:1.27-alpine"

    kubectl("set", "image", "deploy/hello-deploy", "web=nginx:1.28-alpine", ns=ns)
    kubectl("rollout", "status", "deploy/hello-deploy", "--timeout=240s", ns=ns)
    assert image_of(ns, "hello-deploy") == "nginx:1.28-alpine"
    # 롤링 업데이트는 새 ReplicaSet 을 만들고 옛 것은 replicas=0 으로 남긴다 (롤백용)
    rs = get_json("get", "rs", "-l", "app=hello-deploy", ns=ns)["items"]
    assert sorted(r["spec"]["replicas"] for r in rs) == [0, 5]
    assert "2" in kubectl("rollout", "history", "deploy/hello-deploy", ns=ns)

    kubectl("rollout", "undo", "deploy/hello-deploy", ns=ns)
    kubectl("rollout", "status", "deploy/hello-deploy", "--timeout=240s", ns=ns)
    assert image_of(ns, "hello-deploy") == "nginx:1.27-alpine"


def endpoint_ips(ns, svc):
    slices = get_json("get", "endpointslice", "-l", f"kubernetes.io/service-name={svc}", ns=ns)["items"]
    return sorted(
        addr
        for s in slices
        for ep in (s.get("endpoints") or [])   # 엔드포인트가 없으면 null 로 온다
        if ep.get("conditions", {}).get("ready")
        for addr in ep["addresses"]
    )


def test_service_endpoints_are_pod_ips_selected_by_label(ns):
    kubectl("apply", "-f", DIR / "03-service.yaml", ns=ns)
    pod_ips = sorted(p["status"]["podIP"] for p in pods(ns, "app=hello-deploy", running_only=True).values())
    assert len(pod_ips) == 5

    ips = wait_for(lambda: endpoint_ips(ns, "hello-svc") == pod_ips and pod_ips,
                   timeout=60, what="EndpointSlice 가 Pod IP 5개와 일치")
    assert ips == pod_ips


def test_service_name_resolves_inside_cluster(ns):
    out = kubectl(
        "run", f"tmp-{uuid.uuid4().hex[:6]}", "--rm", "-i", "--restart=Never",
        "--image=busybox:1.36", "--", "wget", "-qO-", "http://hello-svc", ns=ns,
    )
    assert "Welcome to nginx!" in out


def test_service_with_mismatched_selector_has_no_endpoints(ns):
    """selector 와 Pod 라벨이 다르면 Service 는 있어도 트래픽 갈 곳이 없다."""
    kubectl("patch", "svc", "hello-svc", "-p", '{"spec":{"selector":{"app":"nothing"}}}', ns=ns)
    wait_for(lambda: endpoint_ips(ns, "hello-svc") == [], timeout=60, what="엔드포인트 비워짐")
    assert endpoint_ips(ns, "hello-svc") == []
