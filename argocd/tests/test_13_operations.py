"""notes/13-operations.md 의 증거. 리소스 추적 방식, 설정의 핫리로드 vs 재시작, resource.exclusions, Prometheus 메트릭,
argocd admin export/import, cluster stats/shards."""
import json
import subprocess
import time
from datetime import datetime, timezone

import pytest
import requests
import yaml

from conftest import (ARGOCD_NS, CONTEXT, MANIFESTS, app_get, app_status, argocd, free_port, get_json, kubectl, refresh,
                      wait_app, wait_for)

NS = "learn-argocd-13"
SRC = MANIFESTS / "13-operations"
SERVER = "https://kubernetes.default.svc"
APP = "learn-13-app"
TRACK = "argocd.argoproj.io/tracking-id"
INSTANCE = "app.kubernetes.io/instance"


def admin(*args, timeout=300):
    """argocd admin 은 API 서버가 아니라 kube API(와 redis port-forward) 로 동작한다."""
    r = subprocess.run(["argocd", "admin", *args, "-n", ARGOCD_NS, "--context", CONTEXT], capture_output=True, text=True,
                       timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"$ argocd admin {' '.join(args)}\n{r.stderr.strip()[-2000:]}")
    return r.stdout


def cm_data(name):
    return get_json("get", "cm", name, ns=ARGOCD_NS).get("data") or {}


def set_keys(name, data: dict):
    """값이 None 이면 키 삭제."""
    present = cm_data(name)
    ops = []
    for k, v in data.items():
        path = "/data/" + k.replace("/", "~1")
        if v is None:
            if k in present:
                ops.append({"op": "remove", "path": path})
        elif not present:
            ops.append({"op": "add", "path": "/data", "value": {k: v}}); present = {k: v}
        else:
            ops.append({"op": "add", "path": path, "value": v})
    if ops:
        kubectl("patch", "cm", name, "--type=json", "-p", json.dumps(ops), ns=ARGOCD_NS)


def restart_controller():
    kubectl("rollout", "restart", "sts/argocd-application-controller", ns=ARGOCD_NS)
    kubectl("rollout", "status", "sts/argocd-application-controller", "--timeout=180s", ns=ARGOCD_NS)


def metrics(svc, port):
    local = free_port()
    pf = subprocess.Popen(["kubectl", "--context", CONTEXT, "-n", ARGOCD_NS, "port-forward", f"svc/{svc}", f"{local}:{port}"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        return wait_for(lambda: _get(f"http://127.0.0.1:{local}/metrics"), timeout=30, interval=1, what=f"{svc} metrics")
    finally:
        pf.terminate()


def _get(url):
    try:
        return requests.get(url, timeout=5).text
    except requests.RequestException:
        return None


def samples(text, name):
    """prometheus 텍스트에서 name{labels} value 줄을 (labels dict, value) 로."""
    out = []
    for line in text.splitlines():
        if line.startswith(name + "{"):
            labels, value = line[len(name) + 1:].rsplit("} ", 1)
            out.append(({k: v.strip('"') for k, v in (p.split("=", 1) for p in labels.split('",'))}, float(value)))
    return out


def meta(kind, name, ns):
    m = get_json("get", kind, name, ns=ns)["metadata"]
    return m.get("annotations", {}), m.get("labels", {})


def reconciled_at():
    return app_get(APP)["status"]["reconciledAt"]


@pytest.fixture(scope="module", autouse=True)
def setup(repo, ns, apps):
    repo.add_dir(SRC / "app", "app")
    repo.commit_push("v1")
    argocd("app", "create", APP, "--repo", repo.internal_url, "--path", "app", "--dest-server", SERVER, "--dest-namespace", ns,
           "-l", "team=learn")
    apps.append(APP)
    argocd("app", "sync", APP)
    wait_app(APP)
    cm_before, params_before = cm_data("argocd-cm"), cm_data("argocd-cmd-params-cm")
    yield
    for name, before in (("argocd-cm", cm_before), ("argocd-cmd-params-cm", params_before)):
        now = cm_data(name)
        set_keys(name, {k: before.get(k) for k in set(now) | set(before) if now.get(k) != before.get(k)})
    restart_controller()


def test_default_tracking_is_annotation_only(ns):
    ann, labels = meta("cm", "ops-config", ns)
    assert ann[TRACK] == f"{APP}:/ConfigMap:{ns}/ops-config" and INSTANCE not in labels
    ann, labels = meta("deploy", "ops-web", ns)
    assert ann[TRACK] == f"{APP}:apps/Deployment:{ns}/ops-web" and INSTANCE not in labels
    assert "argocd.argoproj.io/installation-id" not in ann
    assert "application.resourceTrackingMethod" not in cm_data("argocd-cm")      # 기본값 annotation


def test_tracking_method_switch_is_hot_but_needs_sync(ns):
    set_keys("argocd-cm", {"application.resourceTrackingMethod": "annotation+label"})
    wait_for(lambda: (refresh(APP), app_status(APP)[0] == "OutOfSync")[1], timeout=60, what="라벨이 추가된 desired 와 차이")
    argocd("app", "sync", APP)
    wait_app(APP)
    ann, labels = meta("cm", "ops-config", ns)
    assert ann[TRACK] == f"{APP}:/ConfigMap:{ns}/ops-config" and labels[INSTANCE] == APP
    set_keys("argocd-cm", {"application.resourceTrackingMethod": "label"})
    wait_for(lambda: (refresh(APP), app_status(APP)[0] == "OutOfSync")[1], timeout=60, what="annotation 제거 차이")
    argocd("app", "sync", APP)
    wait_app(APP)
    ann, labels = meta("cm", "ops-config", ns)
    assert TRACK not in ann and labels[INSTANCE] == APP                           # apply 가 last-applied 기준으로 애노테이션을 지운다
    set_keys("argocd-cm", {"application.resourceTrackingMethod": None, "installationID": "learn"})
    wait_for(lambda: (refresh(APP), app_status(APP)[0] == "OutOfSync")[1], timeout=60, what="installation-id 차이")
    argocd("app", "sync", APP)
    wait_app(APP)
    ann, labels = meta("cm", "ops-config", ns)
    assert ann["argocd.argoproj.io/installation-id"] == "learn" and ann[TRACK].startswith(APP + ":") and INSTANCE not in labels
    set_keys("argocd-cm", {"installationID": None})
    wait_for(lambda: (refresh(APP), app_status(APP)[0] == "OutOfSync")[1], timeout=60, what="복귀 차이")
    argocd("app", "sync", APP)
    wait_app(APP)
    assert "argocd.argoproj.io/installation-id" not in meta("cm", "ops-config", ns)[0]


def test_resource_exclusions_hot_reload(ns):
    original = cm_data("argocd-cm").get("resource.exclusions", "")
    extra = (SRC / "exclude-configmaps.yaml").read_text()
    set_keys("argocd-cm", {"resource.exclusions": original.rstrip("\n") + "\n" + extra})
    def excluded():
        refresh(APP)
        app = app_get(APP)
        kinds = {r["kind"] for r in app["status"].get("resources", [])}
        conds = {c["type"]: c["message"] for c in app["status"].get("conditions", [])}
        return "ConfigMap" not in kinds and "ExcludedResourceWarning" in conds and (kinds, conds)
    kinds, conds = wait_for(excluded, timeout=60, what="ConfigMap 제외")
    assert kinds == {"Deployment"} and app_status(APP) == ("Synced", "Healthy")  # 비교 대상에서 빠지니 Synced
    assert conds["ExcludedResourceWarning"] == "Resource /ConfigMap ops-config is excluded in the settings"
    assert kubectl("get", "cm", "ops-config", "-o", "name", ns=ns) == "configmap/ops-config"   # 리소스 자체는 그대로
    set_keys("argocd-cm", {"resource.exclusions": original or None})
    wait_for(lambda: (refresh(APP), {r["kind"] for r in app_get(APP)["status"]["resources"]} == {"ConfigMap", "Deployment"})[1],
             timeout=60, what="복귀")
    assert "ExcludedResourceWarning" not in {c["type"] for c in app_get(APP)["status"].get("conditions", [])}


def test_prometheus_metrics(ns):
    ctrl = metrics("argocd-metrics", 8082)
    info = [l for l, _ in samples(ctrl, "argocd_app_info") if l["name"] == APP]
    assert len(info) == 1 and info[0]["sync_status"] == "Synced" and info[0]["health_status"] == "Healthy"
    assert info[0]["project"] == "default" and info[0]["dest_server"] == SERVER and info[0]["dest_namespace"] == ns
    syncs = {l["phase"]: v for l, v in samples(ctrl, "argocd_app_sync_total") if l["name"] == APP}
    assert syncs.get("Succeeded", 0) >= 5                                        # 앞 테스트들의 sync
    assert not samples(ctrl, "argocd_app_labels")                                # 아직 라벨 노출 설정 전
    assert any(l["server"] == SERVER for l, _ in samples(ctrl, "argocd_cluster_api_resources"))
    repo_m = metrics("argocd-repo-server", 8084)
    assert sum(v for l, v in samples(repo_m, "argocd_git_request_total") if l["request_type"] == "ls-remote") > 0
    server_m = metrics("argocd-server-metrics", 8083)
    assert "grpc_server_handled_total" in server_m and "argocd_redis_request_total" in server_m


def test_reconciliation_timeout_and_cmd_params_need_restart(ns):
    t0 = reconciled_at()
    set_keys("argocd-cm", {"timeout.reconciliation": "20s", "timeout.reconciliation.jitter": "0s"})
    set_keys("argocd-cmd-params-cm", {"controller.metrics.application.labels": "team",
                                      "controller.resource.health.persist": "true"})
    time.sleep(45)
    assert reconciled_at() == t0                                                 # 3분 주기 그대로: 아직 재조정 안 함
    assert not samples(metrics("argocd-metrics", 8082), "argocd_app_labels")
    assert "health" not in [r for r in app_get(APP)["status"]["resources"] if r["kind"] == "Deployment"][0]
    restart_controller()
    wait_for(lambda: reconciled_at() != t0, timeout=90, what="재시작 후 첫 reconcile")
    t1 = reconciled_at()
    wait_for(lambda: reconciled_at() != t1, timeout=60, what="20초 주기 reconcile")       # refresh 없이 저절로
    t2 = reconciled_at()
    gap = (datetime.strptime(t2, "%Y-%m-%dT%H:%M:%SZ") - datetime.strptime(t1, "%Y-%m-%dT%H:%M:%SZ")).total_seconds()
    assert 15 <= gap <= 45, gap
    labels = [l for l, _ in samples(metrics("argocd-metrics", 8082), "argocd_app_labels") if l["name"] == APP]
    assert labels and labels[0]["label_team"] == "learn"
    dep = [r for r in app_get(APP)["status"]["resources"] if r["kind"] == "Deployment"][0]
    assert dep["health"]["status"] == "Healthy"                                  # persist=true 면 CR 에 리소스별 health 가 남는다
    assert app_get(APP)["status"].get("resourceHealthSource") in (None, "")


def test_export_and_import(ns):
    backup = admin("export")
    docs = [d for d in yaml.safe_load_all(backup) if d]
    by_kind = {}
    for d in docs:
        by_kind.setdefault(d["kind"], []).append(d["metadata"]["name"])
    # 설정 ConfigMap 네 개 + argocd-secret + secret-type 라벨 Secret + 프로젝트/앱/ApplicationSet 만. notifications-cm, cmd-params-cm 은 빠진다
    assert set(by_kind["ConfigMap"]) == {"argocd-cm", "argocd-rbac-cm", "argocd-ssh-known-hosts-cm", "argocd-tls-certs-cm"}
    assert "argocd-secret" in by_kind["Secret"] and "default" in by_kind["AppProject"] and APP in by_kind["Application"]
    for d in docs:                                                                # 모두 argocd 네임스페이스, 관리 필드/uid 는 제거됨
        assert d["metadata"].get("namespace") in (None, ARGOCD_NS) and "uid" not in d["metadata"] and "managedFields" not in d["metadata"]
    exported = [d for d in docs if d["kind"] == "Application" and d["metadata"]["name"] == APP][0]
    assert "status" in exported and exported["status"]["history"]
    stripped = [d for d in yaml.safe_load_all(admin("export", "--strip-status")) if d and d.get("kind") == "Application"
                and d["metadata"]["name"] == APP][0]
    assert "status" not in stripped
    # 앱만 지우고(리소스는 남김) 백업에서 복원
    path = SRC.parent.parent / ".argocd" / "backup-13.yaml"
    path.write_text(backup)
    try:
        kubectl("patch", "app", APP, "--type=merge", "-p", '{"metadata":{"finalizers":null}}', ns=ARGOCD_NS)
        kubectl("delete", "app", APP, ns=ARGOCD_NS)
        dry = admin("import", "--dry-run", str(path))
        assert f"argoproj.io/Application {APP} in namespace argocd created (dry run)" in dry
        assert kubectl("get", "app", APP, "--ignore-not-found", ns=ARGOCD_NS) == ""   # dry-run 은 안 만든다
        out = admin("import", str(path))
        assert f"argoproj.io/Application {APP} in namespace argocd created" in out
        assert "argocd-cm" not in out                                             # 바뀌지 않은 것은 출력하지 않는다 (--verbose 면 unchanged 로 나옴)
        app = app_get(APP)
        assert app["spec"] == exported["spec"] and app["status"]["history"] == exported["status"]["history"]
        wait_app(APP)                                                            # 남아 있던 리소스를 그대로 입양
    finally:
        path.unlink(missing_ok=True)


def test_admin_cluster_stats_and_shards(ns):
    stats = admin("cluster", "stats")
    row = [l.split() for l in stats.splitlines() if l.startswith(SERVER)][0]
    assert stats.splitlines()[0].split() == ["SERVER", "SHARD", "CONNECTION", "NAMESPACES", "COUNT", "APPS", "COUNT", "RESOURCES", "COUNT"]
    assert row[1] == "0" and row[2] == "Successful" and int(row[-2]) >= 1 and int(row[-1]) > 100   # 앱 수, 캐시한 리소스 수
    shards = admin("cluster", "shards").splitlines()                              # 샤드별 리소스 분포 (컨트롤러 1 replica → shard 0 이 100%)
    assert shards[0].startswith("SHARD  RESOURCES COUNT") and shards[1].split()[:1] == ["0"] and "100%" in shards[1]
    assert int(shards[1].split()[1]) == int(row[-1])
