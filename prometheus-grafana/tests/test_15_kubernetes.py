"""notes/15-kubernetes.md 의 증거. kind 클러스터(kind-learn) 의 kubernetes_sd_configs(pod/service/endpointslice + 애노테이션 relabel) 와
Prometheus Operator(Prometheus/ServiceMonitor/PodMonitor/PrometheusRule) 가 만들어 내는 설정·타깃·규칙. 클러스터나 Operator CRD 가 없으면 skip."""
import gzip
import json
import os
import socket
import subprocess
import time

import pytest
import requests
import yaml

from conftest import ROOT, Prom, wait_for

CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
NS = "learn-prom-15"
MANIFESTS = ROOT / "manifests" / "15-kubernetes"


def kubectl(*args, ns=NS, check=True, input=None, timeout=240):
    cmd = ["kubectl", "--context", CONTEXT] + (["-n", ns] if ns else []) + [str(a) for a in args]
    r = subprocess.run(cmd, capture_output=True, text=True, input=input, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ {' '.join(cmd)}\n{r.stderr.strip()}")
    return r


def get_json(*args, ns=NS):
    return json.loads(kubectl(*args, "-o", "json", ns=ns).stdout)


def apply(path):
    text = path.read_text().replace("__NS__", NS)
    return kubectl("apply", "-f", "-", input=text).stdout


class PortForward:
    def __init__(self, target, remote_port):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.proc = subprocess.Popen(["kubectl", "--context", CONTEXT, "-n", NS, "port-forward", target, f"{self.port}:{remote_port}"],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.url = f"http://127.0.0.1:{self.port}"
        wait_for(lambda: requests.get(f"{self.url}/-/ready", timeout=3).status_code == 200, timeout=60, what=f"port-forward {target}")

    def close(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)


@pytest.fixture(scope="module")
def cluster():
    r = subprocess.run(["kubectl", "--context", CONTEXT, "get", "crd", "prometheuses.monitoring.coreos.com", "--request-timeout=10s"], capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip(f"kubectl 컨텍스트 {CONTEXT} 또는 Prometheus Operator CRD 가 없다: manifests/15-kubernetes/install.sh")
    wait_for(lambda: kubectl("get", "ns", NS, "--ignore-not-found", ns=None).stdout == "", timeout=180, what=f"namespace {NS} gone")
    kubectl("create", "ns", NS, ns=None)
    try:
        for f in ["app.yaml", "sd-prometheus.yaml", "operator.yaml"]:
            apply(MANIFESTS / f)
        kubectl("rollout", "status", "deploy/learn-app", "deploy/learn-noscrape", "deploy/learn-sd-prom", "--timeout=180s")
        wait_for(lambda: kubectl("get", "statefulset", "prometheus-learn", "--ignore-not-found").stdout, timeout=60, what="operator creates statefulset")
        kubectl("rollout", "status", "statefulset/prometheus-learn", "--timeout=180s")
        yield NS
    finally:
        kubectl("delete", "ns", NS, "--wait=false", ns=None, check=False)


@pytest.fixture(scope="module")
def sd_prom(cluster):
    pf = PortForward("svc/learn-sd-prom", 9090)
    yield Prom(pf.url)
    pf.close()


@pytest.fixture(scope="module")
def op_prom(cluster):
    pf = PortForward("svc/prometheus-operated", 9090)      # Operator 가 만드는 headless Service
    yield Prom(pf.url)
    pf.close()


def app_pods():
    return {p["metadata"]["name"]: p for p in get_json("get", "pods", "-l", "app=learn-app")["items"]}


# ---------------------------------------------------------------- kubernetes_sd_configs (Operator 없이)

def test_pod_role_annotation_relabel(sd_prom):
    pods = app_pods()
    active = wait_for(lambda: (lambda t: t if len(t) == 2 and all(x["health"] == "up" for x in t) else None)(sd_prom.targets("k8s-pods")),
                      timeout=60, what="2 annotated pods up")
    by_pod = {t["labels"]["pod"]: t for t in active}
    assert set(by_pod) == set(pods)
    for name, t in by_pod.items():
        ip = pods[name]["status"]["podIP"]
        assert t["labels"]["instance"] == f"{ip}:8000" and t["scrapeUrl"] == f"http://{ip}:8000/metrics"
        assert t["labels"]["namespace"] == NS and t["labels"]["app"] == "learn-app" and t["labels"]["team"] == "learn"   # labelmap
        assert t["labels"]["node"] == pods[name]["spec"]["nodeName"]
        d = t["discoveredLabels"]
        assert d["__meta_kubernetes_pod_annotation_prometheus_io_scrape"] == "true" and d["__meta_kubernetes_pod_annotation_prometheus_io_port"] == "8000"
        assert d["__meta_kubernetes_pod_annotationpresent_prometheus_io_scrape"] == "true"
        assert d["__meta_kubernetes_pod_container_name"] == "app" and d["__meta_kubernetes_pod_container_port_name"] == "metrics"
        assert d["__meta_kubernetes_pod_ready"] == "true" and d["__meta_kubernetes_pod_phase"] == "Running" and d["__meta_kubernetes_pod_controller_kind"] == "ReplicaSet"
        assert d["__address__"] == f"{ip}:8000"          # 기본 __address__ 는 pod IP:컨테이너 포트
    # 애노테이션이 없는 Pod 는 keep 에 걸려 dropped 로 간다 (다른 Pod 들도 함께)
    data = sd_prom.get("/api/v1/targets", state="dropped")
    dropped = [t for t in data["droppedTargets"] if t["scrapePool"] == "k8s-pods"]
    assert any(t["discoveredLabels"].get("__meta_kubernetes_pod_label_app") == "learn-noscrape" for t in dropped)
    assert all(set(t) == {"discoveredLabels", "scrapePool"} for t in dropped)    # dropped 타깃엔 relabel 뒤 레이블이 없다 (labels 키 자체가 없다)
    assert data["droppedTargetCounts"]["k8s-pods"] == len(dropped) >= 3            # learn-noscrape, learn-sd-prom, prometheus-learn-0 …
    vals = sd_prom.series_values('learn_k8s_app_info{job="k8s-pods"}', "pod")
    assert set(k[0] for k in vals) == set(pods)


def test_service_and_endpointslice_roles(sd_prom):
    svc = {t["labels"]["service"]: t for t in sd_prom.targets("k8s-services")}
    assert {"learn-app", "learn-noscrape", "learn-sd-prom"} <= set(svc)
    assert svc["learn-app"]["labels"]["port_name"] == "metrics" and svc["learn-app"]["labels"]["instance"] == f"learn-app.{NS}.svc:8000"
    assert svc["learn-app"]["health"] == "up"             # Service 역할은 Service DNS 이름:포트 하나를 긁는다 (ClusterIP 뒤의 Pod 하나가 응답) → 서비스 당 1 타깃
    es = wait_for(lambda: sd_prom.targets("k8s-endpointslices") or None, timeout=30)
    assert {t["labels"]["service"] for t in es} == {"learn-app"} and len(es) == 2      # 포트 이름 metrics 인 엔드포인트만 (learn-noscrape 는 http)
    assert {t["labels"]["pod"] for t in es} == set(app_pods())
    assert all(t["health"] == "up" for t in es)


# ---------------------------------------------------------------- Operator

def generated_config():
    sec = get_json("get", "secret", "prometheus-learn")
    import base64
    raw = gzip.decompress(base64.b64decode(sec["data"]["prometheus.yaml.gz"]))
    return yaml.safe_load(raw)


def test_operator_generates_statefulset_secret_and_config(cluster):
    sts = get_json("get", "statefulset", "prometheus-learn")
    spec = sts["spec"]["template"]["spec"]
    assert {c["name"] for c in spec["containers"]} == {"prometheus", "config-reloader"}
    assert {c["name"] for c in spec.get("initContainers", [])} == {"init-config-reloader"}
    (prom_c,) = [c for c in spec["containers"] if c["name"] == "prometheus"]
    assert prom_c["image"] == "prom/prometheus:v3.17.0"
    args = " ".join(prom_c["args"])
    assert "--config.file=/etc/prometheus/config_out/prometheus.env.yaml" in args and "--web.enable-lifecycle" in args and "--web.config.file=" in args
    assert "retention" not in args                                                          # 예측(플래그) 과 달리 retention 은 설정 파일의 storage.tsdb 로 들어간다
    (rl,) = [c for c in spec["containers"] if c["name"] == "config-reloader"]
    assert "--reload-url=http://localhost:9090/-/reload" in rl["args"] and "--watched-dir=/etc/prometheus/rules/prometheus-learn-rulefiles-0" in rl["args"]
    cfg = generated_config()
    jobs = {sc["job_name"]: sc for sc in cfg["scrape_configs"]}
    assert f"serviceMonitor/{NS}/learn-app/0" in jobs and f"serviceMonitor/{NS}/learn-wrongport/0" in jobs and f"podMonitor/{NS}/learn-app-pods/0" in jobs
    assert not any("learn-nolabel" in j for j in jobs)                                     # 셀렉터 레이블이 없는 ServiceMonitor 는 설정에도 없다
    sm = jobs[f"serviceMonitor/{NS}/learn-app/0"]
    # 예측은 role: endpointslice 였지만 v0.96 기본은 아직 role: endpoints 다 (Prometheus CR 의 serviceDiscoveryRole: EndpointSlice 로 바꿀 수 있다)
    (sd,) = sm["kubernetes_sd_configs"]
    assert sd["role"] == "endpoints" and sd["namespaces"] == {"names": [NS]}
    assert sm["scrape_interval"] == "5s"
    keeps = [r for r in sm["relabel_configs"] if r.get("action") == "keep"]
    assert any(r["source_labels"] == ["__meta_kubernetes_endpoint_port_name"] and r["regex"] == "metrics" for r in keeps)
    assert any(r["source_labels"] == ["__meta_kubernetes_service_label_app", "__meta_kubernetes_service_labelpresent_app"] and r["regex"] == "(learn-app);true" for r in keeps)
    assert any(r.get("target_label") == "job" and r["source_labels"] == ["__meta_kubernetes_service_name"] for r in sm["relabel_configs"])   # job = Service 이름
    assert any(r.get("target_label") == "endpoint" and r["replacement"] == "metrics" for r in sm["relabel_configs"])
    pm = jobs[f"podMonitor/{NS}/learn-app-pods/0"]
    assert pm["kubernetes_sd_configs"][0]["role"] == "pod"
    assert cfg["global"]["external_labels"] == {"prometheus": f"{NS}/learn", "prometheus_replica": "$(POD_NAME)"}   # config-reloader 가 envsubst 한다
    assert cfg["storage"] == {"tsdb": {"retention": {"time": "1h"}}}
    assert cfg["rule_files"] == [f"/etc/prometheus/rules/prometheus-learn-rulefiles-{i}/*.yaml" for i in range(3)]  # 규칙 ConfigMap 은 3 개로 샤딩
    cm = get_json("get", "configmap", "prometheus-learn-rulefiles-0")
    (key,) = cm["data"]
    assert key.startswith(f"{NS}-learn-rules-") and key.endswith(".yaml") and "learn:k8s_app_pods:count" in cm["data"][key]


def test_operator_targets_and_labels(op_prom):
    pods = app_pods()
    sm = wait_for(lambda: (lambda t: t if len(t) == 2 and all(x["health"] == "up" for x in t) else None)(op_prom.targets("learn-app")),
                  timeout=120, what="ServiceMonitor targets up")
    for t in sm:
        ip = pods[t["labels"]["pod"]]["status"]["podIP"]
        assert t["scrapePool"] == f"serviceMonitor/{NS}/learn-app/0"
        assert t["labels"]["instance"] == f"{ip}:8000" and t["labels"]["namespace"] == NS and t["labels"]["service"] == "learn-app"
        assert t["labels"]["endpoint"] == "metrics" and t["labels"]["container"] == "app"
        assert "app" not in t["labels"]                                                     # Pod/Service 레이블은 기본적으로 안 옮긴다 (podTargetLabels/targetLabels)
    # PodMonitor 타깃: 예측은 "job = PodMonitor 이름" 이었지만 실제는 "<namespace>/<PodMonitor 이름>"
    pm = wait_for(lambda: (lambda t: t if len(t) == 2 else None)(op_prom.targets(f"{NS}/learn-app-pods")), timeout=60, what="PodMonitor targets")
    assert all(t["scrapePool"] == f"podMonitor/{NS}/learn-app-pods/0" and t["labels"]["endpoint"] == "metrics" and "service" not in t["labels"] for t in pm)
    # 포트 이름이 틀린 ServiceMonitor: 잡(scrape pool) 은 있지만 활성 타깃이 없고 dropped 에만 보인다
    pools = op_prom.get("/api/v1/scrape_pools")["scrapePools"]
    assert f"serviceMonitor/{NS}/learn-wrongport/0" in pools and not any(t["scrapePool"] == f"serviceMonitor/{NS}/learn-wrongport/0" for t in op_prom.targets())
    dropped = [t for t in op_prom.get("/api/v1/targets", state="dropped")["droppedTargets"] if t["scrapePool"] == f"serviceMonitor/{NS}/learn-wrongport/0"]
    # endpoints 역할은 네임스페이스의 모든 Endpoints(와 Pod 의 다른 컨테이너 포트) 를 후보로 올리고 relabel keep 이 거른다
    assert any(t["discoveredLabels"].get("__meta_kubernetes_service_name") == "learn-noscrape" and t["discoveredLabels"].get("__meta_kubernetes_endpoint_port_name") == "http" for t in dropped)
    assert op_prom.value('count(up{job="learn-app"} == 1)') == 2
    # external_labels 는 Pod 이름으로 치환된다
    ext = yaml.safe_load(op_prom.get("/api/v1/status/config")["yaml"])["global"]["external_labels"]
    assert ext == {"prometheus": f"{NS}/learn", "prometheus_replica": "prometheus-learn-0"}
    assert op_prom.get("/api/v1/status/flags")["storage.tsdb.retention.time"] == "1h"      # 설정 파일의 retention 이 플래그 값으로도 보인다


def test_prometheus_rule_loaded(op_prom):
    groups = wait_for(lambda: [g for g in op_prom.rules() if g["name"] == "learn-15"] or None, timeout=90, what="PrometheusRule group")
    (g,) = groups
    assert g["file"].startswith(f"/etc/prometheus/rules/prometheus-learn-rulefiles-0/{NS}-learn-rules-") and g["interval"] == 5
    kinds = {r["name"]: r["type"] for r in g["rules"]}
    assert kinds == {"learn:k8s_app_pods:count": "recording", "LearnAppDown": "alerting"}
    assert op_prom.wait_value("learn:k8s_app_pods:count", lambda v: v == 2, timeout=30) == 2
    (alert,) = [r for r in g["rules"] if r["name"] == "LearnAppDown"]
    assert alert["state"] == "inactive" and alert["labels"] == {"severity": "warning"}


def test_crd_validation_and_status(cluster):
    bad = {"apiVersion": "monitoring.coreos.com/v1", "kind": "ServiceMonitor", "metadata": {"name": "learn-bad", "labels": {"learn": "15"}},
           "spec": {"selector": {"matchLabels": {"app": "learn-app"}}, "endpoints": [{"port": "metrics", "interval": "5sec"}]}}
    r = kubectl("apply", "-f", "-", input=json.dumps(bad), check=False)
    assert r.returncode != 0 and "interval" in r.stderr and "Invalid value" in r.stderr                  # CRD 스키마가 admission 에서 거른다
    assert kubectl("get", "servicemonitor", "learn-bad", "--ignore-not-found").stdout == ""
    p = get_json("get", "prometheus", "learn")
    st = p["status"]
    assert st["availableReplicas"] == 1 and st["replicas"] == 1
    conds = {c["type"]: c["status"] for c in st["conditions"]}
    assert conds == {"Available": "True", "Reconciled": "True"}
    assert st["selector"] == f"app.kubernetes.io/instance=learn,app.kubernetes.io/managed-by=prometheus-operator,app.kubernetes.io/name=prometheus,operator.prometheus.io/name=learn,prometheus=learn"
    # Operator 가 만든 리소스
    assert get_json("get", "svc", "prometheus-operated")["spec"]["clusterIP"] == "None"
    pod = get_json("get", "pod", "prometheus-learn-0")
    assert pod["metadata"]["labels"]["prometheus"] == "learn" and pod["metadata"]["labels"]["app.kubernetes.io/managed-by"] == "prometheus-operator"
    assert pod["metadata"]["ownerReferences"][0]["kind"] == "StatefulSet"
    # 셀렉터 함정: Prometheus CR 이 ServiceMonitor 를 고르는 건 레이블 + 네임스페이스. 선택된 개수를 상태로 볼 수 있는 건 없고 생성된 설정(secret) 이 진실이다
    jobs = [sc["job_name"] for sc in generated_config()["scrape_configs"]]
    assert sorted(jobs) == sorted([f"serviceMonitor/{NS}/learn-app/0", f"serviceMonitor/{NS}/learn-wrongport/0", f"podMonitor/{NS}/learn-app-pods/0"])
