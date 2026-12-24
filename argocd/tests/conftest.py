"""Argo CD 학습 테스트 공용 헬퍼.

- 대상: kind 클러스터(컨텍스트 `kind-learn`, LEARN_KUBE_CONTEXT 로 변경) 의 Argo CD(네임스페이스 argocd) 와
  클러스터 안 Gitea(네임스페이스 gitea). 둘 다 manifests/00-setup/install.sh 가 설치한다. 없으면 전체 skip.
- argocd CLI: 호출마다 `--port-forward` 로 argocd-server 에 붙는다 (서버 재시작에도 안전). 로그인 정보는
  argocd/.argocd/config(gitignore) 에 둔다. 세션 시작 때 admin 초기 비밀번호로 로그인한다.
- Gitea: 세션 동안 `kubectl port-forward svc/gitea` 를 하나 띄워 호스트에서 API/push 한다. Argo CD 는 클러스터
  내부 주소(GITEA_INTERNAL) 로 읽는다. 저장소는 모듈마다 `repo` 픽스처가 만들고 지운다.
- 네임스페이스: 모듈마다 `NS = "learn-argocd-NN"` 을 두고 `ns` 픽스처가 만들고 지운다. Application 은 `argocd`
  네임스페이스에 `learn-NN-*` 이름으로 만들고 `apps` 픽스처가 끝날 때 cascade 삭제한다.
"""
import base64
import json
import os
import shutil
import socket
import subprocess
import time
import uuid
from pathlib import Path

import pytest
import requests

TOPIC = Path(__file__).resolve().parent.parent
MANIFESTS = TOPIC / "manifests"
CONTEXT = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
ARGOCD_NS = "argocd"
ARGOCD_CONFIG = TOPIC / ".argocd" / "config"
GITEA_NS = "gitea"
GITEA_USER = "learn"
GITEA_PASSWORD = os.environ.get("LEARN_GITEA_PASSWORD", "learn-gitea-pw0")
GITEA_INTERNAL = "http://gitea.gitea.svc.cluster.local:3000"   # Argo CD(repo-server) 가 보는 주소


# ---------------------------------------------------------------- kubectl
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


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ---------------------------------------------------------------- argocd CLI
def argocd(*args, check=True, timeout=300, input=None, config=None) -> str:
    """argocd CLI. port-forward 로 argocd-server 에 붙는다. stdout 만 돌려준다 (port-forward 잡음은 stderr)."""
    cmd = ["argocd", "--config", str(config or ARGOCD_CONFIG),
           "--port-forward", "--port-forward-namespace", ARGOCD_NS] + [str(a) for a in args]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, input=input)
    if check and r.returncode != 0:
        err = "\n".join(l for l in r.stderr.splitlines()
                        if "Error copying from remote stream" not in l)   # port-forward 의 broken pipe 잡음 제거
        raise RuntimeError(f"$ {' '.join(cmd)}\n{err.strip()}")
    return r.stdout.strip()


def argocd_json(*args, **kw):
    return json.loads(argocd(*args, "-o", "json", **kw))


def admin_password() -> str:
    data = get_json("get", "secret", "argocd-initial-admin-secret", ns=ARGOCD_NS)["data"]["password"]
    return base64.b64decode(data).decode()


def argocd_login(username, password, config=None):
    argocd("login", "--insecure", "--username", username, "--password", password, config=config)


# ---------------------------------------------------------------- Application 상태
def app_get(name) -> dict:
    return get_json("get", "application", name, ns=ARGOCD_NS)


def app_status(name) -> tuple[str, str]:
    """(sync status, health status). 아직 계산 전이면 ('', '')."""
    st = app_get(name).get("status", {})
    return st.get("sync", {}).get("status", ""), st.get("health", {}).get("status", "")


def resources(name) -> dict[str, tuple[str, str | None]]:
    """kind/name → (sync status, health). 리소스별 health 는 CR 에 저장되지 않으므로(appTree) CLI 로 본다."""
    out = {}
    for r in argocd_json("app", "get", name)["status"].get("resources", []):
        key = f"{r['kind']}/{r['name']}"
        out[key] = (r.get("status"), (r.get("health") or {}).get("status"))
    return out


def wait_app(name, sync="Synced", health="Healthy", timeout=180):
    return wait_for(lambda: (app_status(name) == (sync, health)) and app_get(name),
                    timeout=timeout, what=f"{name} {sync}/{health}")


def refresh(name, hard=False):
    """수동 refresh: Git 을 다시 읽어 상태를 재계산한다 (기본 폴링 주기 3분을 기다리지 않기 위해)."""
    argocd("app", "get", name, "--hard-refresh" if hard else "--refresh")


def delete_app(name, cascade=True, timeout=180):
    if kubectl("get", "application", name, "--ignore-not-found", ns=ARGOCD_NS) == "":
        return
    dest_ns = app_get(name)["spec"].get("destination", {}).get("namespace")
    argocd("app", "delete", name, "--yes", f"--cascade={'true' if cascade else 'false'}", check=False)
    gone = lambda: kubectl("get", "application", name, "--ignore-not-found", ns=ARGOCD_NS) == ""
    try:
        wait_for(gone, timeout=20, what=f"app {name} 삭제")
    except AssertionError:
        # 남아 있는 훅의 hook-finalizer 가 cascade 삭제를 막는다 (05장). 떼어 주면 바로 끝난다
        if dest_ns:
            strip_hook_finalizers(dest_ns)
        wait_for(gone, timeout=timeout, what=f"app {name} 삭제")


# ---------------------------------------------------------------- Gitea
class Gitea:
    """호스트 → (port-forward) → Gitea. API 와 git push 에 쓴다."""

    def __init__(self):
        self.port = None
        self.proc = None
        self.session = requests.Session()
        self.session.auth = (GITEA_USER, GITEA_PASSWORD)

    def start(self):
        self.port = free_port()
        self.proc = subprocess.Popen(
            ["kubectl", "--context", CONTEXT, "-n", GITEA_NS, "port-forward", "svc/gitea", f"{self.port}:3000"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_for(self._alive, timeout=60, interval=1, what="gitea port-forward")

    def _alive(self):
        try:
            return self.session.get(f"{self.url}/api/healthz", timeout=3).ok
        except requests.RequestException:
            return False

    def ensure(self):
        if self.proc.poll() is not None or not self._alive():
            self.stop()
            self.start()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(10)

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"

    def api(self, method, path, expect=(200, 201, 204), **kw) -> requests.Response:
        self.ensure()
        r = self.session.request(method, f"{self.url}/api/v1{path}", timeout=30, **kw)
        if r.status_code not in expect:
            raise RuntimeError(f"{method} {path} → {r.status_code} {r.text[:300]}")
        return r

    def create_repo(self, name, private=False) -> "Repo":
        self.api("POST", "/user/repos", json={"name": name, "private": private, "auto_init": False,
                                              "default_branch": "main"})
        return Repo(self, name)

    def delete_repo(self, name):
        self.api("DELETE", f"/repos/{GITEA_USER}/{name}", expect=(204, 404))


class Repo:
    """Gitea 저장소 하나 + 로컬 클론. 파일을 쓰고 push 하면 Argo CD 가 읽을 수 있다."""

    def __init__(self, gitea: Gitea, name: str):
        self.gitea = gitea
        self.name = name
        self.path = GITEA_USER + "/" + name
        self.internal_url = f"{GITEA_INTERNAL}/{self.path}.git"       # Application.spec.source.repoURL
        self.local: Path | None = None

    def clone(self, into: Path) -> "Repo":
        self.local = into / self.name
        self.local.mkdir(parents=True)
        self.git("init", "-b", "main")
        self.git("config", "user.email", "learn@example.com")
        self.git("config", "user.name", "learn")
        self.git("remote", "add", "origin", self.push_url())
        return self

    def push_url(self):
        self.gitea.ensure()
        return f"http://{GITEA_USER}:{GITEA_PASSWORD}@127.0.0.1:{self.gitea.port}/{self.path}.git"

    def git(self, *args, check=True) -> str:
        r = subprocess.run(["git", "-C", str(self.local), *args], capture_output=True, text=True, timeout=120)
        if check and r.returncode != 0:
            raise RuntimeError(f"$ git {' '.join(args)}\n{r.stderr.strip()}")
        return r.stdout.strip()

    def write(self, relpath: str, content: str):
        p = self.local / relpath
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content)

    def add_dir(self, src: Path, dest: str = ""):
        """manifests/ 아래 디렉터리를 저장소 안 dest 로 복사한다 (dest 기본: 같은 이름)."""
        shutil.copytree(src, self.local / (dest or src.name), dirs_exist_ok=True)

    def remove(self, relpath: str):
        p = self.local / relpath
        if p.is_dir():
            shutil.rmtree(p)
        else:
            p.unlink()

    def commit(self, message: str) -> str:
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def push(self, ref="main", extra=()) -> str:
        self.git("remote", "set-url", "origin", self.push_url())
        self.git("push", "-q", *extra, "origin", ref)
        return self.git("rev-parse", "HEAD")

    def commit_push(self, message: str) -> str:
        self.commit(message)
        return self.push()

    def head(self) -> str:
        return self.git("rev-parse", "HEAD")


# ---------------------------------------------------------------- fixtures
@pytest.fixture(scope="session", autouse=True)
def cluster():
    r = subprocess.run(["kubectl", "--context", CONTEXT, "get", "nodes", "--request-timeout=10s"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip(f"kubectl 컨텍스트 '{CONTEXT}' 에 접근할 수 없음 (k8s/manifests/00-cluster 참고)")
    if kubectl("get", "deploy", "argocd-server", "--ignore-not-found", ns=ARGOCD_NS) == "" \
            or kubectl("get", "deploy", "gitea", "--ignore-not-found", ns=GITEA_NS) == "":
        pytest.skip("Argo CD/Gitea 가 설치되지 않음: manifests/00-setup/install.sh")
    if shutil.which("argocd") is None:
        pytest.skip("argocd CLI 가 PATH 에 없음 (README 설치 방법)")
    ARGOCD_CONFIG.parent.mkdir(exist_ok=True)
    argocd_login("admin", admin_password())


@pytest.fixture(scope="session")
def gitea():
    g = Gitea()
    g.start()
    yield g
    g.stop()


@pytest.fixture(scope="module")
def repo(request, gitea, tmp_path_factory):
    """모듈 전용 Gitea 저장소(learn-NN-<uuid>) 와 로컬 클론."""
    name = f"learn-{request.module.NS.rsplit('-', 1)[-1]}-{uuid.uuid4().hex[:8]}"
    r = gitea.create_repo(name).clone(tmp_path_factory.mktemp("repo"))
    yield r
    gitea.delete_repo(name)


def strip_hook_finalizers(ns):
    """남아 있는 훅 리소스의 argocd.argoproj.io/hook-finalizer 를 뗀다. 앱을 지워도 훅은 안 지워지고,
    finalizer 가 남은 Job 이 있으면 네임스페이스 삭제가 영원히 Terminating 에 머문다."""
    for kind in ("job", "pod"):
        for item in get_json("get", kind, ns=ns).get("items", []):
            if "argocd.argoproj.io/hook-finalizer" in item["metadata"].get("finalizers", []):
                kubectl("patch", kind, item["metadata"]["name"], "--type=json", "-p",
                        '[{"op":"remove","path":"/metadata/finalizers"}]', ns=ns, check=False)


@pytest.fixture(scope="module")
def ns(request):
    name = request.module.NS
    wait_for(lambda: kubectl("get", "ns", name, "--ignore-not-found") == "",
             timeout=180, what=f"네임스페이스 {name} 정리")
    kubectl("create", "ns", name)
    yield name
    strip_hook_finalizers(name)
    kubectl("delete", "ns", name, "--wait=false", check=False)


@pytest.fixture(scope="module")
def apps():
    """테스트가 만든 Application 이름을 등록해 두면 모듈이 끝날 때 cascade 삭제한다."""
    names: list[str] = []
    yield names
    for n in reversed(names):
        try:
            delete_app(n)
        except Exception:
            kubectl("patch", "application", n, "--type=json", "-p", '[{"op":"remove","path":"/metadata/finalizers"}]',
                    ns=ARGOCD_NS, check=False)
            kubectl("delete", "application", n, "--ignore-not-found", "--wait=false", ns=ARGOCD_NS, check=False)
