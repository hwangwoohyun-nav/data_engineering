"""로컬 Prefect 서버에 붙는 공용 픽스처. 모든 로컬 상태는 prefect/.prefect/ (gitignore, PREFECT_HOME) 아래에 둔다.

- 서버: `LEARN_PREFECT_API_URL` 이 있으면 그 서버, 없으면 127.0.0.1:14200 이 살아 있는지 보고, 없으면 세션 동안
  `prefect server start`(SQLite) 를 직접 띄우고 끝나면 내린다. 실제 운영 서버에 절대 돌리지 않는다.
- 서버 설정은 학습용으로 스케줄러 주기/늦은 실행 판정을 5초로 줄인다 (`prefect.toml`, 서버를 cwd=ROOT 로 띄워 읽게 한다).
- 이름은 `unique(prefix)` → `learn-<prefix>-<8자리>` 로 만들고, 서버에 만든 리소스(배포/워크풀/블록…) 는 만든 테스트가 지운다.
- `api()` 는 REST, `client` 는 SyncPrefectClient, `prefect_cli()` 는 venv 의 `prefect` CLI 를 subprocess 로 돌린다.
- 비동기(스케줄러, 워커 폴링, 자동화) 는 `wait_for` 로 기다린다.
"""
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
HOME = ROOT / ".prefect"
FLOWS = ROOT / "flows"
PORT = int(os.environ.get("LEARN_PREFECT_PORT", "14200"))
API_URL = os.environ.get("LEARN_PREFECT_API_URL", f"http://127.0.0.1:{PORT}/api")
BIN = Path(sys.executable).parent          # venv 의 prefect CLI

HOME.mkdir(exist_ok=True)
(HOME / "logs").mkdir(exist_ok=True)
os.environ["PREFECT_HOME"] = str(HOME)
os.environ["PREFECT_API_URL"] = API_URL
os.environ["PREFECT_PROFILES_PATH"] = str(HOME / "profiles.toml")
os.environ["PREFECT_LOCAL_STORAGE_PATH"] = str(HOME / "storage")
os.environ.setdefault("PREFECT_LOGGING_TO_API_BATCH_INTERVAL", "0.5")   # 로그가 API 에 빨리 보이게

SERVER_ENV = {"PREFECT_HOME": str(HOME)}      # 서비스 주기 등 서버 설정은 prefect.toml (cwd=ROOT 로 띄운다)


def healthy(url=API_URL, timeout=2):
    try:
        return requests.get(f"{url}/health", timeout=timeout).ok
    except requests.RequestException:
        return False


def start_server(host="127.0.0.1", port=PORT, extra_env=None, log_name="server"):
    """prefect server start 를 subprocess 로 띄우고 /api/health 가 될 때까지 기다린다. 돌려준 Popen 은 stop_server 로 내린다."""
    env = {**os.environ, **SERVER_ENV, **(extra_env or {})}
    env.pop("PREFECT_API_URL", None)     # 서버 프로세스는 자기 자신을 가리킬 필요가 없다
    log = open(HOME / "logs" / f"{log_name}.log", "w")
    proc = subprocess.Popen([str(BIN / "prefect"), "server", "start", "--host", host, "--port", str(port)],
                            env=env, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)
    url = f"http://{host}:{port}/api"
    for _ in range(120):
        if healthy(url):
            return proc
        if proc.poll() is not None:
            break
        time.sleep(1)
    stop_server(proc)
    raise RuntimeError(f"prefect server 가 뜨지 않았다: {HOME / 'logs' / (log_name + '.log')}")


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


@pytest.fixture(scope="session", autouse=True)
def server():
    """세션 공용 서버. 이미 떠 있으면 그대로 쓰고(외부/수동), 없으면 띄우고 끝나면 내린다."""
    if healthy():
        yield API_URL
        return
    if "LEARN_PREFECT_API_URL" in os.environ:
        pytest.skip(f"Prefect 서버 {API_URL} 에 연결할 수 없다")
    proc = start_server()
    try:
        yield API_URL
    finally:
        stop_server(proc)


# ---- 헬퍼 ----
def unique(prefix):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.5, what="condition"):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timeout {timeout}s: {what} (last={last!r})")


def api(method, path, url=API_URL, ok=(200, 201, 204), **kw):
    """REST 호출. 2xx 가 아니면 본문을 포함해 실패시킨다. 204 는 None.
    SQLite 서버는 쓰기가 몰리면 가끔 503 Service Unavailable 을 돌려주므로 잠깐 쉬고 몇 번 다시 보낸다."""
    for attempt in range(6):
        r = requests.request(method, f"{url}{path}", timeout=30, **kw)
        if r.status_code != 503 or 503 in ok:
            break
        time.sleep(0.5 * (attempt + 1))
    assert r.status_code in ok, f"{method} {path} -> {r.status_code}: {r.text[:800]}"
    return None if r.status_code == 204 or not r.content else r.json()


def flow_run(flow_run_id):
    return api("GET", f"/flow_runs/{flow_run_id}")


def task_runs(flow_run_id, n=None, timeout=20):
    """flow run 의 task run 목록 (expected_start_time 순). task run 은 클라이언트가 이벤트로 보내고 서버의 TaskRunRecorder 가
    비동기로 기록하므로(최종 일관성) n 을 주면 그 수가 전부 종료 상태로 보일 때까지 기다린다."""
    def fetch():
        return api("POST", "/task_runs/filter", json={"flow_runs": {"id": {"any_": [str(flow_run_id)]}}, "sort": "EXPECTED_START_TIME_ASC"})

    if n is None:
        return fetch()

    def settled():
        r = fetch()
        done = [t for t in r if t["state"] and t["state"]["type"] not in ("PENDING", "RUNNING")]
        return r if len(done) >= n else None

    return wait_for(settled, timeout=timeout, what=f"{n} task runs of {flow_run_id}")


def task_run(task_run_id, timeout=20):
    """단일 task run (TaskRunRecorder 가 기록할 때까지 기다린다)."""
    def fetch():
        r = api("GET", f"/task_runs/{task_run_id}", ok=(200, 404))
        return r if "id" in r and r.get("state") else None                   # 기록 직후엔 state 가 None 인 순간이 있다

    return wait_for(fetch, timeout=timeout, what=f"task run {task_run_id}")


def flow_run_states(flow_run_id):
    return [s["type"] for s in api("GET", f"/flow_run_states/?flow_run_id={flow_run_id}")]


def prefect_cli(*args, env=None, check=True, timeout=180, cwd=ROOT, input=None):
    r = subprocess.run([str(BIN / "prefect"), *args], capture_output=True, text=True, timeout=timeout,
                       env={**os.environ, "COLUMNS": "250", **(env or {})}, cwd=cwd, input=input)   # rich 표가 잘리지 않게
    assert not check or r.returncode == 0, f"prefect {' '.join(args)} -> {r.returncode}\n{r.stdout[-1500:]}\n{r.stderr[-1500:]}"
    return r


def start_worker(pool, *, queues=(), env=None, log_name=None, limit=None, extra=()):
    """prefect worker start 를 subprocess 로 띄운다. 돌려준 Popen 은 stop_proc 로 내린다. 로그는 .prefect/logs/."""
    args = [str(BIN / "prefect"), "worker", "start", "--pool", pool, "--name", f"{pool}-worker"]
    for q in queues:
        args += ["--work-queue", q]
    if limit is not None:
        args += ["--limit", str(limit)]
    args += list(extra)
    log = open(HOME / "logs" / f"{log_name or pool}.log", "w")
    return subprocess.Popen(args, env={**os.environ, **(env or {})}, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)


def stop_proc(proc, timeout=30):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


@pytest.fixture(scope="module")
def client():
    from prefect.client.orchestration import get_client

    with get_client(sync_client=True) as c:
        yield c


@pytest.fixture(scope="module")
def tmp_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("learn")
    yield d
    shutil.rmtree(d, ignore_errors=True)


def load_flows(stem):
    """flows/<stem>.py 를 모듈로 import 한다 (이름이 숫자로 시작하므로 importlib). 같은 stem 은 한 번만 로드한다."""
    import importlib.util

    name = f"flows_{stem}"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, FLOWS / f"{stem}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod
