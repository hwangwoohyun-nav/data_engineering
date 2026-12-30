"""scripts/up.sh 로 띄운 로컬 Vault(127.0.0.1:18200, server 모드 + raft) 에 붙는 공용 픽스처.

- Vault 가 없거나 봉인돼 있으면 세션 전체를 skip 한다 (`scripts/up.sh` 안내). 루트 토큰/unseal 키는 `.vault/init.json` 에서 읽는다
  (`LEARN_VAULT_TOKEN` 으로 덮어쓸 수 있다). 다른 서버는 `LEARN_VAULT_ADDR` (실제 운영 Vault 에 절대 돌리지 않는다: seal/rekey/audit 를 건드린다).
- `vault` 는 세션 공용 루트 hvac 클라이언트. 마운트/정책/인증 메서드는 `mounts`/`policies`/`auths` 모듈 레지스트리로 만들고
  (`learn-<prefix>-<uuid8>` 이름) 모듈이 끝나면 지운다. 한 모듈 안의 테스트는 상태를 공유한다.
- `cli(...)` 는 호스트의 vault CLI(2.2.3, ~/.local/bin) 를 subprocess 로 돌린다. 없으면 그 테스트만 skip (`vault_cli` 픽스처).
- `raw(method, path)` 는 requests 로 API 를 직접 호출해 상태 코드/헤더를 본다 (hvac 는 오류를 예외로 바꾼다).
- 봉인을 건드린 테스트는 끝에 `ensure_unsealed()` 로 되돌린다.
"""
import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import hvac
import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
ADDR = os.environ.get("LEARN_VAULT_ADDR", "http://127.0.0.1:18200")
CONTAINER = os.environ.get("LEARN_VAULT_CONTAINER", "learn-vault")
INIT_FILE = ROOT / ".vault" / "init.json"
CLI = os.environ.get("LEARN_VAULT_CLI") or shutil.which("vault") or str(Path.home() / ".local/bin/vault")

PG = {
    "host": "127.0.0.1",
    "port": int(os.environ.get("LEARN_VAULT_PG_PORT", "15481")),
    "user": "vaultadmin",
    "password": os.environ.get("LEARN_VAULT_PG_PASSWORD", "learn-vault-pg-pw0"),
    "dbname": "appdb",
}


def _load_env():
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()
PG["password"] = os.environ.get("LEARN_VAULT_PG_PASSWORD", PG["password"])


def init_data():
    if INIT_FILE.exists():
        return json.loads(INIT_FILE.read_text())
    return {}


ROOT_TOKEN = os.environ.get("LEARN_VAULT_TOKEN") or init_data().get("root_token")
UNSEAL_KEYS = init_data().get("unseal_keys_b64", [])


def unique(prefix="x"):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.3, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다. 예외는 삼키지 않는다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def client(token=None, addr=ADDR, **kw):
    return hvac.Client(url=addr, token=token, timeout=30, **kw)


def raw(method, path, token=ROOT_TOKEN, addr=ADDR, headers=None, **kw):
    """requests 로 /v1/<path> 를 직접 호출한다. 상태 코드와 헤더를 그대로 본다."""
    h = dict(headers or {})
    if token is not None:
        h.setdefault("X-Vault-Token", token)
    return requests.request(method, f"{addr}/v1/{path.lstrip('/')}", headers=h, timeout=30, **kw)


def ensure_unsealed(addr=ADDR, keys=None):
    c = client(addr=addr)
    if c.sys.is_sealed():
        for k in (keys or UNSEAL_KEYS):
            c.sys.submit_unseal_key(k)
            if not c.sys.is_sealed():
                break
    assert not c.sys.is_sealed()


def cli(*args, token=ROOT_TOKEN, addr=ADDR, env=None, check=True, input=None, timeout=120):
    """호스트 vault CLI 실행. 성공하면 stdout 문자열, check=False 면 CompletedProcess."""
    e = {k: v for k, v in os.environ.items() if not k.startswith("VAULT_")}
    e["VAULT_ADDR"] = addr
    if token:
        e["VAULT_TOKEN"] = token
    e.update(env or {})
    p = subprocess.run([CLI, *args], capture_output=True, text=True, env=e, input=input, timeout=timeout)
    if check:
        assert p.returncode == 0, f"vault {' '.join(args)} 실패 (rc={p.returncode}): {p.stderr.strip()}\n{p.stdout.strip()}"
        return p.stdout
    return p


def docker(*args, check=True, timeout=120):
    p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check:
        assert p.returncode == 0, f"docker {' '.join(args)} 실패: {p.stderr.strip()}"
    return p


def docker_exec(container, *cmd, check=True):
    return docker("exec", container, *cmd, check=check).stdout


def compose(*args, check=True, env=None, timeout=300):
    e = dict(os.environ)
    e.update(env or {})
    p = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, env=e, timeout=timeout)
    if check:
        assert p.returncode == 0, f"docker compose {' '.join(args)} 실패: {p.stderr.strip()}"
    return p


@pytest.fixture(scope="session")
def vault():
    """루트 토큰 hvac 클라이언트. Vault 가 없거나 봉인돼 있으면 세션 skip."""
    try:
        c = client(token=ROOT_TOKEN)
        status = c.sys.read_seal_status()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Vault {ADDR} 에 접근할 수 없음 ({type(e).__name__}: {e}). vault/ 에서 `scripts/up.sh`")
    if not status["initialized"] or status["sealed"]:
        pytest.skip(f"Vault {ADDR} 가 초기화/unseal 되지 않음: {status}. vault/ 에서 `scripts/up.sh`")
    if not ROOT_TOKEN or not c.is_authenticated():
        pytest.skip("루트 토큰을 모른다 (.vault/init.json 또는 LEARN_VAULT_TOKEN)")
    return c


@pytest.fixture(scope="session")
def vault_cli(vault):
    if not Path(CLI).exists():
        pytest.skip(f"vault CLI 가 없다 ({CLI}). README 의 설치 방법 참고")
    return cli


class Registry:
    """모듈이 만든 서버 객체를 기억했다가 역순으로 지운다."""

    def __init__(self, vault):
        self.vault = vault
        self._cleanups = []

    def add(self, fn):
        self._cleanups.append(fn)

    def mount(self, backend_type, prefix=None, path=None, **options):
        path = path or unique(prefix or backend_type)
        self.vault.sys.enable_secrets_engine(backend_type=backend_type, path=path, **options)
        self.add(lambda: self.vault.sys.disable_secrets_engine(path=path))
        return path

    def auth(self, method_type, prefix=None, path=None, **options):
        path = path or unique(prefix or method_type)
        self.vault.sys.enable_auth_method(method_type=method_type, path=path, **options)
        self.add(lambda: self.vault.sys.disable_auth_method(path=path))
        return path

    def policy(self, hcl, prefix="pol", name=None):
        name = name or unique(prefix)
        self.vault.sys.create_or_update_policy(name=name, policy=hcl)
        self.add(lambda: self.vault.sys.delete_policy(name=name))
        return name

    def token(self, **kw):
        """자식 서비스 토큰을 만들고 끝나면 revoke 한다. 반환은 auth 딕셔너리."""
        auth = self.vault.auth.token.create(**kw)["auth"]
        self.add(lambda: self.vault.auth.token.revoke_accessor(auth["accessor"]) if self._alive(auth["accessor"]) else None)
        return auth

    def _alive(self, accessor):
        try:
            self.vault.auth.token.lookup_accessor(accessor)
            return True
        except hvac.exceptions.VaultError:
            return False

    def close(self):
        errors = []
        for fn in reversed(self._cleanups):
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))
        self._cleanups.clear()
        assert not errors, f"정리 실패: {errors}"


@pytest.fixture(scope="module")
def reg(vault):
    r = Registry(vault)
    yield r
    r.close()


def mount_accessor(vault, path):
    return vault.sys.list_auth_methods()["data"][path.rstrip("/") + "/"]["accessor"]
