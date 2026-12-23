"""notes/06-probes-resources-hpa.md 의 증거. HPA 테스트는 metrics-server 가 없으면 skip."""
import pytest

from conftest import MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-06"
DIR = MANIFESTS / "06-probes-resources-hpa"


def cstatus(ns, pod):
    return get_json("get", "pod", pod, ns=ns)["status"]["containerStatuses"][0]


def condition(ns, pod, kind):
    conds = get_json("get", "pod", pod, ns=ns)["status"].get("conditions", [])
    return next((c for c in conds if c["type"] == kind), {})


def ready_endpoints(ns, svc) -> int:
    slices = get_json("get", "endpointslice", "-l", f"kubernetes.io/service-name={svc}", ns=ns)["items"]
    return sum(1 for s in slices for ep in (s.get("endpoints") or []) if ep.get("conditions", {}).get("ready"))


def test_liveness_failure_restarts_the_container_not_the_pod(ns):
    kubectl("apply", "-f", DIR / "01-liveness.yaml", ns=ns)
    uid = get_json("get", "pod", "liveness-demo", ns=ns)["metadata"]["uid"]
    wait_for(lambda: cstatus(ns, "liveness-demo")["restartCount"] >= 1, timeout=120, what="liveness 재시작")
    assert get_json("get", "pod", "liveness-demo", ns=ns)["metadata"]["uid"] == uid   # Pod 는 같은 객체
    events = kubectl("get", "events", "--field-selector", "reason=Unhealthy",
                     "-o", "jsonpath={.items[*].message}", ns=ns)
    assert "Liveness probe failed" in events
    kubectl("delete", "pod", "liveness-demo", "--now", ns=ns)


def test_readiness_failure_removes_pod_from_service_without_restart(ns):
    kubectl("apply", "-f", DIR / "02-readiness.yaml", ns=ns)
    kubectl("rollout", "status", "deploy/ready-demo", "--timeout=180s", ns=ns)
    wait_for(lambda: ready_endpoints(ns, "ready-demo") == 2, timeout=60, what="엔드포인트 2개")

    victim = sorted(pods(ns, "app=ready-demo"))[0]
    kubectl("exec", victim, "--", "rm", "/usr/share/nginx/html/index.html", ns=ns)   # / 가 403 이 된다

    wait_for(lambda: ready_endpoints(ns, "ready-demo") == 1, timeout=60, what="엔드포인트 1개로 감소")
    assert condition(ns, victim, "Ready")["status"] == "False"
    assert cstatus(ns, victim)["restartCount"] == 0                        # 재시작하지 않는다
    assert get_json("get", "pod", victim, ns=ns)["status"]["phase"] == "Running"

    kubectl("exec", victim, "--", "sh", "-c", "echo ok > /usr/share/nginx/html/index.html", ns=ns)
    wait_for(lambda: ready_endpoints(ns, "ready-demo") == 2, timeout=60, what="엔드포인트 복구")


def test_startup_probe_protects_slow_starting_container(ns):
    kubectl("apply", "-f", DIR / "03-startup.yaml", ns=ns)
    kubectl("wait", "--for=condition=Ready", "pod/startup-demo", "--timeout=120s", ns=ns)
    # liveness 는 failureThreshold 1, 3초 주기인데 15초 걸려 뜨는 컨테이너가 한 번도 안 죽었다
    assert cstatus(ns, "startup-demo")["restartCount"] == 0
    kubectl("delete", "pod", "startup-demo", "--now", ns=ns)


def test_qos_class_is_derived_from_requests_and_limits(ns):
    kubectl("apply", "-f", DIR / "04-qos.yaml", ns=ns)
    qos = {name: get_json("get", "pod", name, ns=ns)["status"]["qosClass"]
           for name in ("qos-guaranteed", "qos-burstable", "qos-besteffort")}
    assert qos == {"qos-guaranteed": "Guaranteed", "qos-burstable": "Burstable", "qos-besteffort": "BestEffort"}
    kubectl("delete", "-f", DIR / "04-qos.yaml", "--now", ns=ns)


def test_memory_limit_is_enforced_by_oom_kill(ns):
    kubectl("apply", "-f", DIR / "05-oom.yaml", ns=ns)
    term = wait_for(lambda: cstatus(ns, "oom-demo")["state"].get("terminated"), timeout=120, what="컨테이너 종료")
    assert term["reason"] == "OOMKilled"
    assert get_json("get", "pod", "oom-demo", ns=ns)["status"]["phase"] == "Failed"   # restartPolicy: Never


def test_pod_requesting_more_than_any_node_stays_pending(ns):
    kubectl("apply", "-f", DIR / "06-too-big.yaml", ns=ns)
    cond = wait_for(lambda: (c := condition(ns, "too-big", "PodScheduled")).get("status") == "False" and c,
                    timeout=60, what="Unschedulable 판정")
    assert cond["reason"] == "Unschedulable"
    assert "Insufficient cpu" in cond["message"]
    assert get_json("get", "pod", "too-big", ns=ns)["status"]["phase"] == "Pending"
    kubectl("delete", "pod", "too-big", "--now", ns=ns)


@pytest.fixture(scope="module")
def metrics_server():
    if kubectl("top", "nodes", check=False) == "":
        pytest.skip("metrics-server 없음: manifests/00-cluster/install-metrics-server.sh 실행")


def replicas(ns):
    return get_json("get", "deploy", "php-apache", ns=ns)["status"].get("readyReplicas", 0)


def test_hpa_scales_up_under_load_and_down_when_idle(ns, metrics_server):
    kubectl("apply", "-f", DIR / "07-hpa.yaml", ns=ns)
    kubectl("rollout", "status", "deploy/php-apache", "--timeout=240s", ns=ns)
    # HPA 가 메트릭을 읽기 시작할 때까지 (ScalingActive=True)
    wait_for(lambda: any(c["type"] == "ScalingActive" and c["status"] == "True"
                         for c in get_json("get", "hpa", "php-apache", ns=ns)["status"].get("conditions", [])),
             timeout=120, interval=5, what="HPA 메트릭 수집")
    assert replicas(ns) == 1

    kubectl("apply", "-f", DIR / "08-load.yaml", ns=ns)
    try:
        wait_for(lambda: replicas(ns) >= 2, timeout=300, interval=5, what="부하로 scale-up")
        hpa = get_json("get", "hpa", "php-apache", ns=ns)["status"]
        assert hpa["currentMetrics"][0]["resource"]["current"]["averageUtilization"] > 50
    finally:
        kubectl("delete", "pod", "load", "--now", "--ignore-not-found", ns=ns)

    wait_for(lambda: replicas(ns) == 1, timeout=420, interval=10, what="부하 제거 후 scale-down")
