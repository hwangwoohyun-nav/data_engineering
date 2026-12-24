"""notes/00-setup.md 의 증거."""
import subprocess
import time

import databricks.sdk
import mlflow
import pyspark
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

from conftest import cli_path, docker_available, workspace_configured


def test_pinned_versions():
    assert databricks.sdk.version.__version__ == "0.180.0"
    assert pyspark.__version__ == "4.3.0"
    assert mlflow.__version__ == "3.19.0"


def test_cli_is_available_and_reports_its_version(cli):
    out = subprocess.run([cli, "--version"], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0 and out.stdout.strip() == "Databricks CLI v1.33.0"


def test_without_credentials_even_config_creation_fails(clean_env):
    with pytest.raises(ValueError, match="default auth: cannot configure default credentials") as e:
        Config()                                        # 생성 시점에 인증 방법을 결정한다 (늦게 실패하지 않는다)
    assert "Env: DATABRICKS_CONFIG_FILE" in str(e.value)   # 어떤 환경변수를 봤는지 메시지에 적어 준다
    with pytest.raises(ValueError, match="cannot configure default credentials"):
        WorkspaceClient()
    t0 = time.time()
    config = Config(host="http://127.0.0.1:9", token="dapi-fake", retry_timeout_seconds=1, http_timeout_seconds=2)
    assert config.auth_type == "pat" and config.host == "http://127.0.0.1:9"
    assert time.time() - t0 < 10        # host 가 있으면 /.well-known/databricks-config 를 조회한다: 재시도 예산을 줄이지 않으면 최대 300초


def test_local_substitutes_are_reported():
    # 어떤 장이 돌 수 있는지 한눈에: skip 사유를 미리 확인하는 용도
    print({"cli": cli_path(), "docker": docker_available(), "workspace": workspace_configured()})
