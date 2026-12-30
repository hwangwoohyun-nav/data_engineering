"""12 Vault Agent 와 Proxy: AppRole auto-auth(wrapped secret_id), token sink, template 렌더/재렌더, exec + env_template, API proxy(use_auto_auth_token),
lease 캐시, exit_after_auth, vault proxy. 호스트 vault 바이너리로 agent/proxy 를 subprocess 로 띄운다."""
import json
import os
import signal
import subprocess
import time

import pytest
import requests

from conftest import ADDR, CLI, client, raw, wait_for
from test_00_setup import free_port
from test_05_database import CREATE, REVOKE, db, mgr   # noqa: F401  (database creds 캐시 실험)

KV_POLICY = '''
path "{kv}/data/*"   {{ capabilities = ["read"] }}
path "{kv}/metadata/*" {{ capabilities = ["read", "list"] }}
path "{db}/creds/reader" {{ capabilities = ["read"] }}
path "sys/leases/renew" {{ capabilities = ["update"] }}
path "sys/leases/revoke" {{ capabilities = ["update"] }}
'''


class Agent:
    """vault agent/proxy 프로세스. 로그는 메모리에 모은다."""

    def __init__(self, cmd, hcl_path, env=None):
        self.proc = subprocess.Popen([CLI, cmd, f"-config={hcl_path}", "-log-level=debug"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                     env={"PATH": "/usr/bin:/bin", "HOME": str(hcl_path.parent), **(env or {})})

    def stop(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        return self.proc.stdout.read()


@pytest.fixture(scope="module")
def kv(reg):
    m = reg.mount("kv", prefix="12", options={"version": "2"})
    return m


@pytest.fixture(scope="module")
def approle(vault, reg, kv, db):
    path = reg.auth("approle", prefix="12")
    pol = reg.policy(KV_POLICY.format(kv=kv, db=db), prefix="agent")
    vault.auth.approle.create_or_update_approle("agent", token_policies=[pol], token_ttl="2m", token_max_ttl="1h", secret_id_num_uses=0, secret_id_ttl="10m", mount_point=path)
    role_id = vault.auth.approle.read_role_id("agent", mount_point=path)["data"]["role_id"]
    vault.secrets.database.create_role("reader", db_name="pg", creation_statements=CREATE, revocation_statements=REVOKE, default_ttl="1m", max_ttl="3m", mount_point=db)
    return {"path": path, "role_id": role_id, "policy": pol}


def wrapped_secret_id(vault, approle, ttl="5m"):
    r = raw("POST", f"auth/{approle['path']}/role/agent/secret-id", headers={"X-Vault-Wrap-TTL": ttl}).json()
    return r["wrap_info"]["token"]


def base_hcl(tmp, approle, vault, wrap=True, remove=True, extra=""):
    (tmp / "role_id").write_text(approle["role_id"])
    (tmp / "secret_id").write_text(wrapped_secret_id(vault, approle) if wrap else raw("POST", f"auth/{approle['path']}/role/agent/secret-id").json()["data"]["secret_id"])
    return f'''
pid_file = "{tmp}/agent.pid"
vault {{ address = "{ADDR}" }}
auto_auth {{
  method "approle" {{
    mount_path = "auth/{approle['path']}"
    config = {{
      role_id_file_path = "{tmp}/role_id"
      secret_id_file_path = "{tmp}/secret_id"
      remove_secret_id_file_after_reading = {"true" if remove else "false"}
      secret_id_response_wrapping_path = "auth/{approle['path']}/role/agent/secret-id"
    }}
  }}
  sink "file" {{ config = {{ path = "{tmp}/token" }} }}
}}
{extra}
'''


def start(tmp, hcl, cmd="agent"):
    p = tmp / f"{cmd}.hcl"; p.write_text(hcl)
    return Agent(cmd, p)


def listening(url):
    try:
        return requests.get(f"{url}/v1/sys/health", timeout=2).status_code == 200
    except requests.ConnectionError:
        return False


def read_when(path, timeout=30):
    wait_for(lambda: path.exists() and path.read_text().strip(), timeout=timeout, what=f"{path.name} 생성")
    return path.read_text().strip()


# ---------------------------------------------------------------- auto-auth + sink

def test_auto_auth_writes_token_to_sink_and_consumes_wrapped_secret_id(vault, approle, tmp_path):
    a = start(tmp_path, base_hcl(tmp_path, approle, vault))
    try:
        tok = read_when(tmp_path / "token")
        me = client(token=tok).auth.token.lookup_self()["data"]
        assert me["meta"]["role_name"] == "agent" and approle["policy"] in me["policies"] and me["path"] == f"auth/{approle['path']}/login"
        assert not (tmp_path / "secret_id").exists()                                     # 읽은 뒤 삭제 (기본 true)
        assert (tmp_path / "role_id").exists()
        # 토큰은 Agent 가 갱신한다(ttl 2m). 앱은 sink 파일만 읽으면 된다
        time.sleep(1)
        assert client(token=tok).auth.token.lookup_self()["data"]["ttl"] > 0
    finally:
        log = a.stop()
    assert "authentication successful" in log and "renewed auth token" in log or "starting renewal process" in log, log[-1500:]


def test_wrapped_secret_id_is_single_use_and_wrong_wrapping_path_is_rejected(vault, approle, tmp_path):
    # 같은 wrapping 토큰을 두 번 못 쓴다: 첫 Agent 가 소비한 뒤 두 번째 Agent 는 실패한다
    hcl = base_hcl(tmp_path, approle, vault, remove=False)
    a = start(tmp_path, hcl)
    try:
        read_when(tmp_path / "token")
    finally:
        a.stop()
    (tmp_path / "token").unlink()
    b = start(tmp_path, hcl)
    try:
        time.sleep(4)
        assert not (tmp_path / "token").exists()
    finally:
        log = b.stop()
    assert "wrapping token is not valid or does not exist" in log or "error unwrapping" in log or "wrapping token" in log, log[-1500:]
    # wrapping 토큰의 creation_path 가 다르면(남이 만든 wrapped 응답을 끼워 넣음) 거부 → 중간자 방지
    (tmp_path / "secret_id").write_text(raw("POST", "sys/wrapping/wrap", json={"secret_id": "fake"}, headers={"X-Vault-Wrap-TTL": "5m"}).json()["wrap_info"]["token"])
    c = start(tmp_path, hcl)
    try:
        time.sleep(4)
        assert not (tmp_path / "token").exists()
    finally:
        log = c.stop()
    assert "SECURITY: unable to validate wrapping token creation path" in log and "found=sys/wrapping/wrap" in log, log[-1500:]


# ---------------------------------------------------------------- template

def test_template_renders_kv_and_rerenders_on_change(vault, approle, kv, tmp_path):
    vault.secrets.kv.v2.create_or_update_secret(path="app", secret={"user": "svc", "password": "pw-v1"}, mount_point=kv)
    tpl = tmp_path / "app.ctmpl"
    tpl.write_text('{{ with secret "' + kv + '/data/app" }}USER={{ .Data.data.user }}\nPASS={{ .Data.data.password }}\nVER={{ .Data.metadata.version }}{{ end }}\n')
    extra = f'''
template_config {{ static_secret_render_interval = "3s" exit_on_retry_failure = true }}
template {{
  source      = "{tpl}"
  destination = "{tmp_path}/app.env"
  perms       = "0600"
  command     = "sh -c 'echo rendered >> {tmp_path}/hook.log'"
}}
'''
    a = start(tmp_path, base_hcl(tmp_path, approle, vault, extra=extra))
    try:
        out = read_when(tmp_path / "app.env")
        assert out == "USER=svc\nPASS=pw-v1\nVER=1" and oct(os.stat(tmp_path / "app.env").st_mode)[-3:] == "600"
        assert read_when(tmp_path / "hook.log") == "rendered"
        # 비밀이 바뀌면 KV(static secret) 는 static_secret_render_interval 마다 다시 읽어 재렌더하고 command 를 다시 실행
        vault.secrets.kv.v2.create_or_update_secret(path="app", secret={"user": "svc", "password": "pw-v2"}, mount_point=kv)
        wait_for(lambda: "pw-v2" in (tmp_path / "app.env").read_text(), timeout=20, what="재렌더")
        assert (tmp_path / "app.env").read_text().strip().endswith("VER=2") and (tmp_path / "hook.log").read_text().count("rendered") == 2
        # 같은 값으로 다시 써도(버전은 오른다) 내용이 같으면 파일을 안 건드린다… 가 아니라 VER 이 바뀌므로 렌더된다. 내용이 완전히 같을 때만 생략
        mtime = os.stat(tmp_path / "app.env").st_mtime
        time.sleep(7)
        assert os.stat(tmp_path / "app.env").st_mtime == mtime                           # 변화 없으면 재작성 안 함
    finally:
        a.stop()


def test_exec_runs_child_with_env_template_and_restarts_on_change(vault, approle, kv, tmp_path):
    vault.secrets.kv.v2.create_or_update_secret(path="envapp", secret={"token": "t-1"}, mount_point=kv)
    script = tmp_path / "child.sh"
    script.write_text(f'#!/bin/sh\necho "start $APP_TOKEN pid=$$" >> {tmp_path}/child.log\ntrap "echo stop $APP_TOKEN >> {tmp_path}/child.log; exit 0" TERM\nwhile true; do sleep 0.2; done\n')
    script.chmod(0o755)
    extra = f'''
template_config {{ static_secret_render_interval = "3s" }}
env_template "APP_TOKEN" {{ contents = "{{{{ with secret \\"{kv}/data/envapp\\" }}}}{{{{ .Data.data.token }}}}{{{{ end }}}}" }}
exec {{
  command = ["{script}"]
  restart_on_secret_changes = "always"
  restart_stop_signal = "SIGTERM"
}}
'''
    a = start(tmp_path, base_hcl(tmp_path, approle, vault, extra=extra))
    try:
        wait_for(lambda: "start t-1" in (tmp_path / "child.log").read_text() if (tmp_path / "child.log").exists() else False, timeout=30, what="자식 시작")
        # 자식 프로세스의 환경에만 비밀이 있고 디스크에 파일은 없다
        assert not list(tmp_path.glob("*.env"))
        vault.secrets.kv.v2.create_or_update_secret(path="envapp", secret={"token": "t-2"}, mount_point=kv)
        wait_for(lambda: "start t-2" in (tmp_path / "child.log").read_text(), timeout=20, what="비밀 변경 → 재시작")
        log = (tmp_path / "child.log").read_text()
        assert log.index("stop t-1") < log.index("start t-2")                            # SIGTERM 으로 끝낸 뒤 새 값으로 다시 띄운다
    finally:
        a.stop()


# ---------------------------------------------------------------- API proxy + cache

def test_api_proxy_with_auto_auth_token_and_lease_cache(vault, approle, kv, db, tmp_path):
    port = free_port()
    extra = f'''
listener "tcp" {{ address = "127.0.0.1:{port}" tls_disable = true }}
api_proxy {{ use_auto_auth_token = true }}
cache {{ }}
'''
    a = start(tmp_path, base_hcl(tmp_path, approle, vault, extra=extra))
    try:
        read_when(tmp_path / "token")
        agent = f"http://127.0.0.1:{port}"
        wait_for(lambda: listening(agent), timeout=20, what="proxy 리스너")
        # 토큰 없이 Agent 에 요청 → Agent 가 자기 토큰을 붙여 Vault 로 보낸다
        r = requests.get(f"{agent}/v1/{kv}/data/app", timeout=5)
        assert r.status_code == 200 and r.json()["data"]["data"]["password"] == "pw-v2"
        # 정책 밖은 그대로 403 (Agent 토큰의 권한)
        assert requests.get(f"{agent}/v1/sys/mounts", timeout=5).status_code == 403
        # 캐시: lease 가 있는 응답(DB creds) 은 같은 요청이면 Vault 에 다시 안 가고 같은 lease 를 돌려준다
        r = requests.get(f"{agent}/v1/{db}/creds/reader", timeout=10); assert r.status_code == 200, r.text
        c1 = r.json()
        c2 = requests.get(f"{agent}/v1/{db}/creds/reader", timeout=10).json()
        assert c1["lease_id"] == c2["lease_id"] and c1["data"]["username"] == c2["data"]["username"]
        # 직접 Vault 에 물으면 lease 는 하나뿐
        leases = raw("LIST", f"sys/leases/lookup/{db}/creds/reader/").json()["data"]["keys"]
        assert len([l for l in leases if c1["lease_id"].endswith(l)]) == 1
        # lease 가 없는 KV 응답은 캐시 안 됨: 바꾸면 바로 보인다
        vault.secrets.kv.v2.create_or_update_secret(path="app", secret={"user": "svc", "password": "pw-v3"}, mount_point=kv)
        assert requests.get(f"{agent}/v1/{kv}/data/app", timeout=5).json()["data"]["data"]["password"] == "pw-v3"
        # Agent 를 통해 revoke 하면 캐시에서도 빠져 다음 요청은 새 계정
        assert requests.put(f"{agent}/v1/sys/leases/revoke", json={"lease_id": c1["lease_id"]}, timeout=10).status_code == 204
        c3 = requests.get(f"{agent}/v1/{db}/creds/reader", timeout=10).json()
        assert c3["lease_id"] != c1["lease_id"]
        # 클라이언트가 자기 토큰을 주면 그 토큰으로 간다 (use_auto_auth_token=true 는 "없을 때만 대신")
        assert requests.get(f"{agent}/v1/sys/mounts", headers={"X-Vault-Token": "hvs.bogus"}, timeout=5).status_code == 403
        assert requests.get(f"{agent}/v1/sys/mounts", headers={"X-Vault-Token": vault.token}, timeout=5).status_code == 200
    finally:
        log = a.stop()
    (tmp_path / "agent.log").write_text(log)
    cache_lines = [l for l in log.splitlines() if "leasecache" in l and "creds/reader" in l]
    assert any("returning cached dynamic secret response" in l for l in cache_lines) and any("evicting index from cache" in l for l in cache_lines), "\n".join(cache_lines)
    assert "Vault Agent will be deprecating API proxy functionality" in log            # 2.x: Agent 의 api_proxy 는 deprecated → vault proxy


def test_exit_after_auth_and_vault_proxy(vault, approle, kv, tmp_path):
    # exit_after_auth: sink 에 토큰을 쓰고 바로 종료 (init 컨테이너 패턴)
    hcl = base_hcl(tmp_path, approle, vault).replace("auto_auth {", "exit_after_auth = true\nauto_auth {")
    a = start(tmp_path, hcl)
    try:
        read_when(tmp_path / "token")
        a.proc.wait(timeout=20)
        assert a.proc.returncode == 0
    finally:
        a.stop()
    # vault proxy: auto-auth + api_proxy/cache 만. template 블록은 오류 없이 **조용히 무시**된다
    port = free_port()
    extra = f'''
listener "tcp" {{ address = "127.0.0.1:{port}" tls_disable = true }}
api_proxy {{ use_auto_auth_token = true }}
'''
    tmp2 = tmp_path / "proxy"; tmp2.mkdir()
    (tmp2 / "x").write_text("static")
    p = start(tmp2, base_hcl(tmp2, approle, vault, extra=extra + f'template {{ source = "{tmp2}/x" destination = "{tmp2}/y" }}'), cmd="proxy")
    try:
        proxy = f"http://127.0.0.1:{port}"
        wait_for(lambda: listening(proxy), timeout=20, what="proxy 리스너")
        read_when(tmp2 / "token")
        assert requests.get(f"{proxy}/v1/{kv}/data/app", timeout=5).json()["data"]["data"]["password"] == "pw-v3"
        time.sleep(2)
        assert not (tmp2 / "y").exists() and p.proc.poll() is None
    finally:
        log = p.stop()
    assert "Vault Proxy started" in log and "template" not in log.lower(), log[-800:]
