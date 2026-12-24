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
