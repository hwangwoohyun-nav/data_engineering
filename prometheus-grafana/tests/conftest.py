"""docker-compose.yml 로 띄운 로컬 Prometheus + Grafana 스택에 붙는 공용 픽스처.

- Prometheus(127.0.0.1:19090) 가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
  Grafana(13000)/Alertmanager(19093) 등 다른 서비스는 그 장만 skip 한다. 다른 서버는 LEARN_PROM_URL 등으로 지정한다 (실제 운영 서버에 절대 돌리지 않는다).
- 컨테이너 → 호스트는 `host.docker.internal`(docker bridge 게이트웨이, 보통 172.17.0.1) 로 온다. 테스트가 띄우는 /metrics 앱과 webhook 수신기는
  그 IP 에만 바인딩한다 (`HOST_BIND`, `LEARN_HOST_BIND` 로 덮어쓸 수 있다).
- 타깃 등록은 file_sd: `config/prometheus/targets/<종류>-<uuid>.json` 을 쓰고(`register_target`) 끝나면 지운다. 규칙은 `rules/learn-*.yml` + `/-/reload` (`install_rules`).
- `metrics_app` 은 모듈마다 prometheus_client 레지스트리 + HTTP 서버를 띄워 job=learn-app 으로 등록하고 up==1 까지 기다린다. 한 모듈 안의 테스트는 상태를 공유한다.
- `Prom.query()` 는 instant query 의 result 리스트, `Prom.value()` 는 단일 샘플의 float, `Prom.series_values()` 는 {레이블 튜플: 값}.
"""
import json
import os
import re
import socket
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests
import yaml
from prometheus_client import CollectorRegistry, start_http_server

ROOT = Path(__file__).resolve().parent.parent
TARGETS_DIR = ROOT / "config" / "prometheus" / "targets"
RULES_DIR = ROOT / "config" / "prometheus" / "rules"
TEXTFILE_DIR = ROOT / "config" / "node-exporter" / "textfile"
LOCAL_DIR = ROOT / ".prom"          # promtool 입력, 스냅샷 복사본 등 (gitignore)


def _load_env():
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()

PROM_URL = os.environ.get("LEARN_PROM_URL", "http://127.0.0.1:19090")
PROM_REMOTE_URL = os.environ.get("LEARN_PROM_REMOTE_URL", "http://127.0.0.1:19095")
PROM_AGENT_URL = os.environ.get("LEARN_PROM_AGENT_URL", "http://127.0.0.1:19096")
AM_URL = os.environ.get("LEARN_AM_URL", "http://127.0.0.1:19093")
PGW_URL = os.environ.get("LEARN_PGW_URL", "http://127.0.0.1:19091")
NODE_URL = os.environ.get("LEARN_NODE_URL", "http://127.0.0.1:19100")
BLACKBOX_URL = os.environ.get("LEARN_BLACKBOX_URL", "http://127.0.0.1:19115")
GRAFANA_URL = os.environ.get("LEARN_GRAFANA_URL", "http://127.0.0.1:13000")
GRAFANA_AUTH = (os.environ.get("LEARN_GRAFANA_USER", "admin"), os.environ.get("LEARN_GRAFANA_PASSWORD", ""))
HOST_FROM_CONTAINER = os.environ.get("LEARN_HOST_FROM_CONTAINER", "host.docker.internal")
PROM_IMAGE = "prom/prometheus:v3.17.0"
AM_IMAGE = "prom/alertmanager:v0.35.1"
AM_WEBHOOK_PORT = 19099     # alertmanager.yml 의 webhook 수신 포트
GRAFANA_WEBHOOK_PORT = 19098


def _bridge_gateway():
    if os.environ.get("LEARN_HOST_BIND"):
        return os.environ["LEARN_HOST_BIND"]
    try:
        out = subprocess.run(["docker", "network", "inspect", "bridge", "-f", "{{(index .IPAM.Config 0).Gateway}}"],
                             capture_output=True, text=True, timeout=10)
        if out.returncode == 0 and out.stdout.strip():
            return out.stdout.strip()
    except Exception:
        pass
    return "0.0.0.0"


HOST_BIND = _bridge_gateway()


# ---------------------------------------------------------------- 공용 유틸

def wait_for(pred, timeout=60, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = pred()
        except Exception as e:   # noqa: BLE001 - 일시적 연결 오류는 다시 시도
            last = e
        if last and not isinstance(last, Exception):
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what} (last={last!r})")


def free_port():
    with socket.socket() as s:
        s.bind((HOST_BIND, 0))
        return s.getsockname()[1]


def write_atomic(path: Path, text: str):
    """Prometheus 가 반쯤 쓴 파일을 읽지 않도록 임시 파일에 쓰고 rename 한다."""
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


def docker_exec(container, *args, check=True):
    return subprocess.run(["docker", "exec", container, *args], capture_output=True, text=True, check=check)


def docker_run(image, *args, mounts=(), entrypoint=None, check=True, stdin=None):
    """현재 사용자 uid 로 일회성 컨테이너를 돌린다 (promtool/amtool). mounts: [(host_dir, container_dir)]."""
    cmd = ["docker", "run", "--rm", "-i", "--user", f"{os.getuid()}:{os.getgid()}", "--network", "none"]
    for h, c in mounts:
        cmd += ["-v", f"{h}:{c}:ro"]
    if entrypoint:
        cmd += ["--entrypoint", entrypoint]
    cmd += [image, *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=check, input=stdin)


def promtool(*args, workdir: Path | None = None, check=True):
    """promtool 을 컨테이너로 실행한다. workdir 은 /t 로 마운트된다."""
    mounts = [(str(workdir), "/t")] if workdir else []
    return docker_run(PROM_IMAGE, *args, mounts=mounts, entrypoint="promtool", check=check)


def amtool(*args, workdir: Path | None = None, check=True):
    mounts = [(str(workdir), "/t")] if workdir else []
    return docker_run(AM_IMAGE, *args, mounts=mounts, entrypoint="amtool", check=check)


# ---------------------------------------------------------------- Prometheus 클라이언트

class Prom:
    def __init__(self, url):
        self.url = url.rstrip("/")
        self.s = requests.Session()

    def api(self, path, method="GET", **kw):
        r = self.s.request(method, f"{self.url}{path}", timeout=30, **kw)
        return r

    def get(self, path, **params):
        r = self.api(path, params=params)
        body = r.json()
        if body.get("status") != "success":
            raise AssertionError(f"{path} {params}: {body}")
        return body["data"]

    def query(self, expr, time_=None, **params):
        """instant query 의 data.result (벡터면 리스트, 스칼라면 [ts, 'v'])."""
        p = {"query": expr, **params}
        if time_ is not None:
            p["time"] = time_
        return self.get("/api/v1/query", **p)["result"]

    def query_full(self, expr, **params):
        return self.get("/api/v1/query", query=expr, **params)

    def value(self, expr, time_=None):
        """단일 샘플/스칼라 결과의 float. 결과가 없으면 None."""
        r = self.query(expr, time_)
        if isinstance(r, list):
            if not r:
                return None
            assert len(r) == 1, f"{expr} -> {len(r)} series: {r}"
            return float(r[0]["value"][1])
        return float(r[1])

    def series_values(self, expr, *label_names, time_=None):
        """{(레이블값, ...): float}. label_names 가 없으면 metric dict 전체를 frozenset 으로 키로 쓴다."""
        out = {}
        for s in self.query(expr, time_):
            key = tuple(s["metric"].get(n) for n in label_names) if label_names else frozenset(s["metric"].items())
            out[key] = float(s["value"][1])
        return out

    def query_range(self, expr, start, end, step):
        return self.get("/api/v1/query_range", query=expr, start=start, end=end, step=step)["result"]

    def targets(self, job=None, state="active"):
        ts = self.get("/api/v1/targets", state=state)["activeTargets" if state == "active" else "droppedTargets"]
        return [t for t in ts if job is None or t["labels"].get("job") == job]

    def target(self, job, instance):
        for t in self.targets(job):
            if t["labels"].get("instance") == instance:
                return t
        return None

    def reload(self):
        r = self.api("/-/reload", method="POST")
        assert r.status_code == 200, r.text
        return r

    def rules(self):
        return self.get("/api/v1/rules")["groups"]

    def alerts(self):
        return self.get("/api/v1/alerts")["alerts"]

    def wait_value(self, expr, pred, timeout=30, what=None):
        """expr 의 단일 값이 pred 를 만족할 때까지 기다렸다가 그 값을 돌려준다 (0.0 도 값이다)."""
        box = wait_for(lambda: (lambda v: [v] if v is not None and pred(v) else None)(self.value(expr)),
                       timeout=timeout, what=what or f"{expr} to satisfy predicate")
        return box[0]

    def wait_present(self, expr, timeout=30):
        return wait_for(lambda: self.query(expr) or None, timeout=timeout, what=f"{expr} to return data")

    def wait_absent(self, expr, timeout=30):
        return wait_for(lambda: not self.query(expr), timeout=timeout, what=f"{expr} to return no data")


def prom_available(url=PROM_URL):
    try:
        return requests.get(f"{url}/-/ready", timeout=3).status_code == 200
    except Exception:
        return False


# ---------------------------------------------------------------- file_sd / rules

class Target:
    """file_sd 로 등록한 타깃 하나. kind 는 prometheus.yml 의 파일 패턴(app/relabel/honor/limit/blackbox) 과 짝이다."""

    def __init__(self, kind, address, labels=None, prom=None):
        self.kind, self.address, self.labels = kind, address, dict(labels or {})
        self.prom = prom
        self.path = TARGETS_DIR / f"{kind}-{uuid.uuid4().hex[:8]}.json"
        write_atomic(self.path, json.dumps([{"targets": [address], "labels": self.labels}]))

    def update(self, address=None, labels=None):
        if address:
            self.address = address
        if labels is not None:
            self.labels = dict(labels)
        write_atomic(self.path, json.dumps([{"targets": [self.address], "labels": self.labels}]))

    def remove(self):
        self.path.unlink(missing_ok=True)


def register_target(prom, kind, address, labels=None, job=None, wait=True, timeout=30):
    t = Target(kind, address, labels, prom)
    if wait:
        job = job or f"learn-{kind}"
        wait_for(lambda: any(x["scrapeUrl"].split("//")[1].split("/")[0] == address or
                             x["discoveredLabels"].get("__address__") == address
                             for x in prom.targets(job)),
                 timeout=timeout, what=f"target {address} in job {job}")
    return t


def install_rules(prom, name, groups):
    """rules/learn-<name>.yml 에 groups 를 쓰고 reload 한 뒤 그 그룹들이 보일 때까지 기다린다. 돌려주는 함수로 제거한다."""
    path = RULES_DIR / f"learn-{name}.yml"
    write_atomic(path, yaml.safe_dump({"groups": groups}, allow_unicode=True, sort_keys=False))
    prom.reload()
    names = {g["name"] for g in groups}
    wait_for(lambda: names <= {g["name"] for g in prom.rules()}, timeout=30, what=f"rule groups {names}")

    def remove():
        path.unlink(missing_ok=True)
        prom.reload()
        wait_for(lambda: not (names & {g["name"] for g in prom.rules()}), timeout=30, what=f"rule groups {names} gone")
    return remove


# ---------------------------------------------------------------- 테스트용 /metrics 앱

class MetricsApp:
    """prometheus_client 레지스트리 + HTTP 서버. address 는 컨테이너에서 보는 주소."""

    def __init__(self, registry=None, port=None):
        self.registry = registry or CollectorRegistry()
        self.port = port or free_port()
        self.server, self.thread = start_http_server(self.port, addr=HOST_BIND, registry=self.registry)
        self.address = f"{HOST_FROM_CONTAINER}:{self.port}"
        self.local_url = f"http://{HOST_BIND}:{self.port}"

    def scrape_text(self):
        return requests.get(f"{self.local_url}/metrics", timeout=5).text

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class CapturingHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n)
        try:
            data = json.loads(body)
        except Exception:
            data = body.decode(errors="replace")
        self.server.received.append({"path": self.path, "headers": dict(self.headers), "json": data, "at": time.time()})
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):   # 조용히
        pass


class Receiver:
    """webhook 수신기 (Alertmanager/Grafana 알림)."""

    def __init__(self, port):
        self.server = ThreadingHTTPServer((HOST_BIND, port), CapturingHandler)
        self.server.received = []
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = port

    @property
    def received(self):
        return self.server.received

    def clear(self):
        self.server.received.clear()

    def wait(self, pred, timeout=60, what="webhook"):
        return wait_for(lambda: [r for r in self.received if pred(r)] or None, timeout=timeout, what=what)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


# ---------------------------------------------------------------- Grafana 클라이언트

class Grafana:
    def __init__(self, url, auth=None, token=None):
        self.url = url.rstrip("/")
        self.s = requests.Session()
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"
        else:
            self.s.auth = auth

    def req(self, method, path, ok=(200, 201, 202, 204), **kw):
        r = self.s.request(method, f"{self.url}{path}", timeout=60, **kw)
        if ok and r.status_code not in ok:
            raise GrafanaError(r)
        return r

    def get(self, path, **params):
        return self.req("GET", path, params=params).json()

    def post(self, path, body=None, **kw):
        return self.req("POST", path, json=body, **kw).json()

    def put(self, path, body=None, **kw):
        return self.req("PUT", path, json=body, **kw).json()

    def patch(self, path, body=None, **kw):
        return self.req("PATCH", path, json=body, **kw).json()

    def delete(self, path, **kw):
        return self.req("DELETE", path, **kw)

    def ds_query(self, queries, from_="now-5m", to="now"):
        """POST /api/ds/query. 패널이 뒤에서 호출하는 것과 같은 API."""
        return self.post("/api/ds/query", {"from": from_, "to": to, "queries": queries})


class GrafanaError(AssertionError):
    def __init__(self, r):
        self.status = r.status_code
        try:
            self.body = r.json()
        except Exception:
            self.body = r.text
        super().__init__(f"{r.request.method} {r.request.url} -> {r.status_code}: {self.body}")


def grafana_available():
    try:
        return requests.get(f"{GRAFANA_URL}/api/health", timeout=3).json().get("database") == "ok"
    except Exception:
        return False


def service_available(url, path):
    try:
        return requests.get(f"{url}{path}", timeout=3).status_code == 200
    except Exception:
        return False


# ---------------------------------------------------------------- 픽스처

@pytest.fixture(scope="session")
def prom():
    if not prom_available():
        pytest.skip(f"Prometheus 가 {PROM_URL} 에 없다: cd prometheus-grafana && cp .env.example .env && docker compose up -d --wait")
    return Prom(PROM_URL)


@pytest.fixture(scope="session")
def prom_remote(prom):
    if not prom_available(PROM_REMOTE_URL):
        pytest.skip(f"prometheus-remote 가 {PROM_REMOTE_URL} 에 없다")
    return Prom(PROM_REMOTE_URL)


@pytest.fixture(scope="session")
def alertmanager(prom):
    if not service_available(AM_URL, "/-/ready"):
        pytest.skip(f"Alertmanager 가 {AM_URL} 에 없다")
    return AM_URL


@pytest.fixture(scope="session")
def grafana(prom):
    if not grafana_available():
        pytest.skip(f"Grafana 가 {GRAFANA_URL} 에 없다")
    if not GRAFANA_AUTH[1]:
        pytest.skip("LEARN_GRAFANA_PASSWORD 가 없다 (.env.example 참고)")
    return Grafana(GRAFANA_URL, auth=GRAFANA_AUTH)


@pytest.fixture(scope="module")
def metrics_app(prom):
    """모듈 전용 /metrics 앱을 띄워 job=learn-app 으로 등록한다. app.registry 에 메트릭을 등록해 쓴다."""
    app = MetricsApp()
    module_label = {"module": os.environ.get("PYTEST_CURRENT_TEST", "x").split("::")[0].split("/")[-1][:-3]}
    app.target = register_target(prom, "app", app.address, module_label, job="learn-app")
    wait_for(lambda: (prom.target("learn-app", app.address) or {}).get("health") == "up", timeout=30,
             what=f"learn-app {app.address} up")
    yield app
    app.target.remove()
    app.close()
    wait_for(lambda: prom.target("learn-app", app.address) is None, timeout=30, what="target removed")


@pytest.fixture(scope="session")
def am_receiver(prom):
    r = Receiver(AM_WEBHOOK_PORT)
    yield r
    r.close()


@pytest.fixture(scope="session")
def grafana_receiver(prom):
    r = Receiver(GRAFANA_WEBHOOK_PORT)
    yield r
    r.close()


@pytest.fixture(scope="session", autouse=True)
def _cleanup_stale_files():
    """이전 실행이 남긴 타깃/규칙 파일을 지운다 (테스트가 죽었을 때)."""
    LOCAL_DIR.mkdir(exist_ok=True)
    for p in TARGETS_DIR.glob("*.json"):
        p.unlink()
    for p in RULES_DIR.glob("learn-*.yml"):
        p.unlink()
    yield


# ---------------------------------------------------------------- promtool 단위 테스트 (결정적 PromQL 검증)

def promql_test(workdir: Path, input_series, tests, interval="1m", rule_files=None, alert_tests=None, name="case"):
    """promtool test rules 로 PromQL/규칙을 결정적으로 검증한다.
    input_series: [{"series": 'a{k="x"}', "values": "0+1x10"}], tests: [{"expr": ..., "eval_time": "2m", "exp_samples": [{"labels": '{k="x"}', "value": 3}]}].
    returncode 0 이면 기대와 일치. 실패 출력은 stdout 에 온다."""
    workdir.mkdir(parents=True, exist_ok=True)
    workdir.chmod(0o755)
    doc = {"evaluation_interval": interval, "tests": [{"interval": interval, "input_series": input_series}]}
    if rule_files:
        doc["rule_files"] = rule_files
    if tests:
        doc["tests"][0]["promql_expr_test"] = tests
    if alert_tests:
        doc["tests"][0]["alert_rule_test"] = alert_tests
    path = workdir / f"{name}.yml"
    path.write_text(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True))
    return promtool("test", "rules", f"/t/{path.name}", workdir=workdir, check=False)


def expect(workdir, input_series, expr, eval_time, samples, **kw):
    """promql_test 한 건. samples: [(labels, value), ...]. 틀리면 promtool 출력으로 실패한다."""
    r = promql_test(workdir, input_series, [{"expr": expr, "eval_time": eval_time,
                                             "exp_samples": [{"labels": l, "value": v} for l, v in samples]}], **kw)
    assert r.returncode == 0, f"{expr} @ {eval_time}\n{r.stdout}{r.stderr}"
