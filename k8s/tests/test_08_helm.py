"""notes/08-helm.md 의 증거. helm CLI 가 없으면 skip."""
import json
import shutil
import subprocess

import pytest

from conftest import CONTEXT, MANIFESTS, get_json, kubectl, pods, wait_for

NS = "learn-test-08"
CHART = MANIFESTS / "08-helm" / "hello"
VALUES_FILE = MANIFESTS / "08-helm" / "custom-values.yaml"
RELEASE = "demo"
FULLNAME = f"{RELEASE}-hello"

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm CLI 없음")


def helm(*args, ns=None, check=True, env=None) -> str:
    cmd = ["helm", "--kube-context", CONTEXT]
    if ns:
        cmd += ["-n", ns]
    cmd += [str(a) for a in args]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=300, env=env)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout.strip()


def release(ns) -> dict:
    items = json.loads(helm("list", "-o", "json", ns=ns))
    return next((r for r in items if r["name"] == RELEASE), {})


def user_values(ns) -> dict:
    out = helm("get", "values", RELEASE, "-o", "json", ns=ns)
    return json.loads(out) if out and out != "null" else {}


def page(ns) -> str:
    pod = next(iter(pods(ns, f"app.kubernetes.io/instance={RELEASE}", running_only=True)))
    return kubectl("exec", pod, "--", "wget", "-qO-", "localhost", ns=ns)


def test_lint_and_template_render_without_a_cluster():
    assert "0 chart(s) failed" in helm("lint", CHART)
    rendered = helm("template", RELEASE, CHART, "--set", "message=Rendered!")
    assert "<h1>Rendered!</h1>" in rendered
    assert f"name: {FULLNAME}" in rendered                       # {{ .Release.Name }}-{{ .Chart.Name }}
    assert "image: \"nginx:1.27-alpine\"" in rendered            # tag 비면 Chart.appVersion
    assert "app.kubernetes.io/managed-by: Helm" in rendered


def test_value_precedence_set_beats_file_beats_defaults():
    rendered = helm("template", RELEASE, CHART, "-f", VALUES_FILE, "--set", "message=from --set")
    assert "replicas: 2" in rendered                 # -f 파일이 values.yaml(1) 을 이김
    assert "<h1>from --set</h1>" in rendered         # --set 이 -f 파일을 이김


def test_install_creates_release_stored_as_secret_and_labeled_resources(ns):
    helm("install", RELEASE, CHART, "--wait", "--timeout", "180s", ns=ns)
    rel = release(ns)
    assert rel["status"] == "deployed" and rel["revision"] == "1"
    deploy = get_json("get", "deploy", FULLNAME, ns=ns)
    assert deploy["metadata"]["labels"]["app.kubernetes.io/managed-by"] == "Helm"
    # 릴리스 상태는 네임스페이스의 Secret 에 저장된다 (sh.helm.release.v1.<release>.v<revision>)
    secrets = [s["metadata"]["name"] for s in get_json("get", "secrets", ns=ns)["items"]]
    assert f"sh.helm.release.v1.{RELEASE}.v1" in secrets
    assert "<h1>Hello from Helm</h1>" in page(ns)


def test_upgrade_with_set_bumps_revision_and_rolls_pods(ns):
    helm("upgrade", RELEASE, CHART, "--set", "replicaCount=2", "--set", "message=Upgraded",
         "--wait", "--timeout", "180s", ns=ns)
    assert release(ns)["revision"] == "2"
    assert user_values(ns) == {"replicaCount": 2, "message": "Upgraded"}   # 사용자가 준 값만 기억한다
    assert get_json("get", "deploy", FULLNAME, ns=ns)["spec"]["replicas"] == 2
    wait_for(lambda: "<h1>Upgraded</h1>" in page(ns), timeout=60, what="새 ConfigMap 을 쓰는 Pod")


def test_rollback_creates_a_new_revision_with_old_values(ns):
    helm("rollback", RELEASE, "1", "--wait", "--timeout", "180s", ns=ns)
    assert release(ns)["revision"] == "3"                 # 1 로 돌아가는 게 아니라 revision 3 이 생긴다
    assert user_values(ns) == {}
    assert get_json("get", "deploy", FULLNAME, ns=ns)["spec"]["replicas"] == 1
    history = json.loads(helm("history", RELEASE, "-o", "json", ns=ns))
    assert [h["revision"] for h in history] == [1, 2, 3]
    assert history[-1]["description"] == "Rollback to 1"
    assert [h["status"] for h in history] == ["superseded", "superseded", "deployed"]
    wait_for(lambda: "<h1>Hello from Helm</h1>" in page(ns), timeout=60, what="원래 페이지 복귀")


def test_helm_test_runs_the_chart_test_hook(ns):
    out = helm("test", RELEASE, "--timeout", "120s", ns=ns)
    assert "Phase:          Succeeded" in out or "Succeeded" in out


def test_uninstall_removes_resources_and_release_secrets(ns):
    helm("uninstall", RELEASE, "--wait", ns=ns)
    assert release(ns) == {}
    assert kubectl("get", "deploy,svc,cm", "-l", f"app.kubernetes.io/instance={RELEASE}", "-o", "name", ns=ns) == ""
    secrets = [s["metadata"]["name"] for s in get_json("get", "secrets", ns=ns)["items"]]
    assert not any(s.startswith("sh.helm.release") for s in secrets)


def test_repo_search_and_show_values(tmp_path):
    """공개 저장소에서 차트를 찾고 values 를 읽는다. 저장소 설정은 임시 디렉터리에 격리 (내 helm 설정을 건드리지 않음)."""
    iso = ["--repository-config", str(tmp_path / "repos.yaml"), "--repository-cache", str(tmp_path / "cache")]
    r = subprocess.run(["helm", "repo", "add", "ingress-nginx", "https://kubernetes.github.io/ingress-nginx", *iso],
                       capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        pytest.skip(f"저장소 접근 실패 (네트워크?): {r.stderr.strip()}")
    found = json.loads(subprocess.run(["helm", "search", "repo", "ingress-nginx", "-o", "json", *iso],
                                      capture_output=True, text=True, check=True).stdout)
    assert any(c["name"] == "ingress-nginx/ingress-nginx" for c in found)
    values = subprocess.run(["helm", "show", "values", "ingress-nginx/ingress-nginx", *iso],
                            capture_output=True, text=True, check=True).stdout
    assert "controller:" in values
