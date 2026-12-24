"""notes/01-auth.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import os
import textwrap
import time

import pytest
from databricks.sdk.core import Config

from conftest import FAST

PROFILES = textwrap.dedent("""
    [DEFAULT]
    host = https://profile-default.example
    token = dapi-profile
    [dev]
    host = profile-dev.example/
    token = dapi-dev
    [basic]
    host = http://127.0.0.1:9
    username = u
    password = p
    [both]
    host = http://127.0.0.1:9
    token = t
    client_id = cid
    client_secret = sec
""")


@pytest.fixture
def cfgfile(clean_env, monkeypatch):
    path = clean_env / "cfg"
    path.write_text(PROFILES)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(path))
    return path


def test_precedence_argument_over_env_over_profile(cfgfile, monkeypatch):
    c = Config(**FAST)
    assert (c.host, c.token, c.auth_type) == ("https://profile-default.example", "dapi-profile", "pat")   # DEFAULT 프로필
    assert Config(profile="dev", **FAST).host == "https://profile-dev.example"                             # profile 인자
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "dev")
    assert Config(**FAST).token == "dapi-dev"                                                              # 프로필 선택 환경변수

    monkeypatch.setenv("DATABRICKS_HOST", "env-host.example")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-env")
    assert (Config(**FAST).host, Config(**FAST).token) == ("https://env-host.example", "dapi-env")         # 환경변수 > 프로필
    c = Config(host="http://127.0.0.1:9", token="dapi-arg", **FAST)
    assert (c.host, c.token) == ("http://127.0.0.1:9", "dapi-arg")                                        # 인자 > 환경변수
    c = Config(host="http://127.0.0.1:9", **FAST)
    assert (c.host, c.token) == ("http://127.0.0.1:9", "dapi-env")                                        # 필드 단위로 섞인다


def test_missing_profile_and_missing_host_are_errors(cfgfile):
    with pytest.raises(ValueError, match="has no nope profile configured"):
        Config(profile="nope", **FAST)
    os.environ.pop("DATABRICKS_CONFIG_FILE")
    with pytest.raises(ValueError, match="cannot configure default credentials"):
        Config(token="dapi-only", **FAST)                                      # 토큰만으로는 부족: host 가 있어야 pat


def test_auth_type_is_derived_from_fields_and_conflicts_are_rejected(cfgfile):
    assert Config(host="http://127.0.0.1:9", token="dapi-x", **FAST).authenticate() == {"Authorization": "Bearer dapi-x"}
    basic = Config(profile="basic", **FAST)
    assert basic.auth_type == "basic" and basic.authenticate() == {"Authorization": "Basic dTpw"}   # base64("u:p")
    with pytest.raises(ValueError, match="more than one authorization method configured: oauth and pat"):
        Config(profile="both", **FAST)
    forced = Config(profile="both", auth_type="pat", **FAST)                   # auth_type 을 지정하면 그 방법만 본다
    assert forced.authenticate() == {"Authorization": "Bearer t"}


def test_host_is_normalized_and_cloud_is_detected(clean_env):
    assert Config(host="my-ws.cloud.databricks.com/", token="t", **FAST).host == "https://my-ws.cloud.databricks.com"
    azure = Config(host="https://adb-123.4.azuredatabricks.net", token="t", **FAST)
    assert (azure.is_azure, azure.is_aws, azure.is_gcp, azure.is_account_client) == (True, False, False, False)
    acct = Config(host="https://accounts.cloud.databricks.com", account_id="acc", token="t", **FAST)
    assert acct.is_account_client and acct.account_id == "acc"


def test_debug_string_masks_secrets(cfgfile):
    s = Config(host="http://127.0.0.1:9", token="dapi-secret", **FAST).debug_string()
    assert "dapi-secret" not in s and "token=***" in s and "Env: DATABRICKS_CONFIG_FILE" in s


def oidc_mock(mock_ws, token_lifetime=3600):
    issued = []

    def token(req):
        issued.append(req["body"])
        return 200, {"access_token": f"at-{len(issued)}", "token_type": "Bearer", "expires_in": token_lifetime}

    mock_ws.route("GET", "/.well-known/databricks-config", {"oidc_endpoint": f"{mock_ws.host}/oidc", "workspace_id": "123"})
    mock_ws.route("GET", "/oidc/.well-known/oauth-authorization-server",
                  {"token_endpoint": f"{mock_ws.host}/oidc/v1/token", "authorization_endpoint": f"{mock_ws.host}/oidc/v1/authorize"})
    mock_ws.route("POST", "/oidc/v1/token", token)
    return issued


def test_oauth_m2m_fetches_a_token_via_oidc_discovery_and_caches_it(mock_ws):
    issued = oidc_mock(mock_ws)
    c = Config(host=mock_ws.host, client_id="cid", client_secret="sec", **FAST)
    assert c.auth_type == "oauth-m2m" and c.workspace_id == "123"                 # host 메타데이터에서 workspace_id 를 채운다
    assert c.authenticate() == {"Authorization": "Bearer at-1"}
    assert c.authenticate() == {"Authorization": "Bearer at-1"}                     # 만료 전엔 재사용
    assert len(issued) == 1 and "grant_type=client_credentials" in issued[0] and "scope=all-apis" in issued[0]
    assert [r["path"] for r in mock_ws.requests][:3] == ["/.well-known/databricks-config", "/oidc/.well-known/oauth-authorization-server", "/oidc/v1/token"]


def test_oauth_m2m_against_unreachable_host_fails_at_construction(clean_env):
    with pytest.raises(ValueError, match="oauth-m2m"):
        Config(host="http://127.0.0.1:9", client_id="cid", client_secret="sec", **FAST)   # OIDC 디스커버리를 못 하면 생성 실패
