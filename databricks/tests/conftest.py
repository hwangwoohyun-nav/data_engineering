"""공용 헬퍼: Databricks CLI 위치, docker/워크스페이스 유무에 따른 skip, 깨끗한 환경."""
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from dotenv import load_dotenv

TOPIC = Path(__file__).resolve().parent.parent
SCRATCH = TOPIC / ".databricks"          # 로컬 산출물 (gitignore)
load_dotenv(TOPIC / ".env")

DATABRICKS_ENV_KEYS = [k for k in os.environ if k.startswith("DATABRICKS_")]


def cli_path() -> str | None:
    explicit = os.environ.get("DATABRICKS_CLI")
    if explicit and Path(explicit).exists():
        return explicit
    local = TOPIC / ".cli" / "databricks"
    if local.exists():
        return str(local)
    return shutil.which("databricks")


def docker_available() -> bool:
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=20).returncode == 0
    except Exception:
        return False


def workspace_configured() -> bool:
    return bool(os.environ.get("DATABRICKS_HOST")) and bool(os.environ.get("DATABRICKS_TOKEN") or os.environ.get("DATABRICKS_CLIENT_ID"))


@pytest.fixture
def clean_env(monkeypatch, tmp_path):
    """DATABRICKS_* 환경변수와 ~/.databrickscfg 의 영향을 없앤 상태. 인증 테스트는 여기서 시작한다."""
    for k in list(os.environ):
        if k.startswith("DATABRICKS_"):
            monkeypatch.delenv(k)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(tmp_path / "no-such-cfg"))
    monkeypatch.setenv("HOME", str(tmp_path))
    return tmp_path


@pytest.fixture
def cli():
    path = cli_path()
    if path is None:
        pytest.skip("Databricks CLI 없음 (README 참고)")
    return path


# ---- mock 워크스페이스 (02장부터 REST 동작을 재현한다) ----
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class MockWorkspace:
    """route(method, path) -> (status, body) 를 등록하고, 받은 요청을 기록하는 로컬 HTTP 서버.
    body 는 dict(JSON) 또는 callable(request) -> (status, dict). 등록 안 된 경로는 404."""

    def __init__(self):
        self.routes = {}
        self.prefix_routes = []          # (method, path_prefix, handler): 경로에 파라미터가 들어가는 API 용
        self.requests = []
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _handle(self):
                url = urlparse(self.path)
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                req = {"method": self.command, "path": url.path, "query": parse_qs(url.query), "headers": dict(self.headers),
                       "body": raw.decode(errors="replace") if raw else "", "raw": raw}
                mock.requests.append(req)
                handler = mock.routes.get((self.command, url.path))
                if handler is None:
                    handler = next((h for m_, prefix, h in mock.prefix_routes if m_ == self.command and url.path.startswith(prefix)), None)
                if handler is None:
                    status, body = 404, {"error_code": "NOT_FOUND", "message": f"no route {self.command} {url.path}"}
                elif callable(handler):
                    status, body = handler(req)
                else:
                    status, body = 200, handler
                payload = json.dumps(body).encode() if not isinstance(body, (bytes, str)) else (body if isinstance(body, bytes) else body.encode())
                self.send_response(status)
                self.send_header("Content-Type", "application/octet-stream" if isinstance(body, bytes) else "application/json")
                self.send_header("X-Databricks-Org-Id", "1234567890")          # 실제 워크스페이스가 모든 응답에 붙이는 workspace id
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.host = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def route(self, method, path, body):
        self.routes[(method, path)] = body

    def route_prefix(self, method, prefix, handler):
        self.prefix_routes.append((method, prefix, handler))

    def calls(self, path_prefix=""):
        return [r for r in self.requests if r["path"].startswith(path_prefix)]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def mock_ws(clean_env):
    ws = MockWorkspace()
    yield ws
    ws.close()


FAST = dict(retry_timeout_seconds=1, http_timeout_seconds=2)   # 가짜 호스트에 쓸 때 Config() 가 오래 멈추지 않게 (00장)


# ---- Unity Catalog OSS 서버 (03~04장): docker 로 띄우고 호스트 디렉터리를 /data 로 공유한다 ----
import time
import uuid

import requests

UC_IMAGE = "unitycatalog/unitycatalog:v0.8.0"


class UCServer:
    """호스트 디렉터리를 컨테이너 안 같은 절대 경로에 마운트한다: file:// storage_location 이 양쪽에서 똑같이 열린다."""

    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.name = f"learn-uc-{uuid.uuid4().hex[:8]}"
        data_dir.mkdir(parents=True, exist_ok=True)
        data_dir.chmod(0o777)                                   # 컨테이너 안 사용자가 쓸 수 있게
        subprocess.run(["docker", "run", "-d", "--name", self.name, "-p", "127.0.0.1:0:8080",
                        "-v", f"{data_dir}:{data_dir}", UC_IMAGE], check=True, capture_output=True)
        port = subprocess.run(["docker", "port", self.name, "8080/tcp"], capture_output=True, text=True, check=True).stdout.strip().rsplit(":", 1)[1]
        self.host = f"http://127.0.0.1:{port}"
        self.api = f"{self.host}/api/2.1/unity-catalog"
        for _ in range(90):
            try:
                if requests.get(f"{self.api}/catalogs", timeout=2).ok:
                    break
            except requests.RequestException:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("UC 서버가 뜨지 않았다")

    def location(self, name: str) -> str:
        return f"file://{self.data_dir}/{name}"

    def call(self, method, path, **kw):
        r = requests.request(method, self.api + path, timeout=30, **kw)
        try:
            return r.status_code, r.json()
        except ValueError:
            return r.status_code, r.text

    def close(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)


@pytest.fixture(scope="module")
def uc(tmp_path_factory):
    if not docker_available():
        pytest.skip("docker 없음 (Unity Catalog OSS 서버 필요)")
    server = UCServer(tmp_path_factory.mktemp("uc-data"))
    yield server
    server.close()
