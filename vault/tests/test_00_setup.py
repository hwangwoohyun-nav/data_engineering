"""00 환경과 아키텍처: dev vs server 모드, init/unseal 수명 주기, barrier, health 코드, CLI=API=hvac.

메인 서버(learn-vault) 의 봉인은 건드리지 않고, 수명 주기 실험은 호스트 CLI 로 임시 `vault server`(inmem) 를 띄워서 한다.
"""
import json
import re
import socket
import subprocess
import time

import hvac
import pytest
import requests

from conftest import CLI, CONTAINER, ROOT_TOKEN, cli, client, docker_exec, raw, unique, wait_for


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TempServer:
    """호스트 vault 바이너리로 띄운 임시 서버. 끝나면 프로세스를 죽인다 (inmem 이라 데이터도 사라진다)."""

    def __init__(self, port, *args, env=None):
        self.port = port
        self.addr = f"http://127.0.0.1:{port}"
        self.proc = subprocess.Popen(
            [CLI, "server", *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env={"PATH": "/usr/bin:/bin", **(env or {})},
        )
        wait_for(lambda: self.health() is not None, timeout=20, what="임시 vault 기동")

    def health(self, **params):
        try:
            return requests.get(f"{self.addr}/v1/sys/health", params=params, timeout=2)
        except requests.ConnectionError:
            return None

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        return self.proc.stdout.read()


@pytest.fixture
def inmem_server(vault_cli, tmp_path):
    hcl = tmp_path / "vault.hcl"
    port = free_port()
    hcl.write_text(f'''
disable_mlock = true
api_addr = "http://127.0.0.1:{port}"
listener "tcp" {{ address = "127.0.0.1:{port}"  tls_disable = true }}
storage "inmem" {{}}
''')
    s = TempServer(port, f"-config={hcl}")
    yield s
    s.stop()


@pytest.fixture
def dev_server(vault_cli):
    port = free_port()
    s = TempServer(port, "-dev", "-dev-root-token-id=learn-dev-root", f"-dev-listen-address=127.0.0.1:{port}")
    yield s
    s.stop()


# ---------------------------------------------------------------- server 모드 수명 주기 (임시 inmem 서버)

def test_server_mode_lifecycle_uninit_501_sealed_503_active_200(inmem_server):
    s = inmem_server
    c = client(addr=s.addr)

    # 1) 막 뜬 server 모드는 초기화도 안 됐고 봉인 상태다. health 는 501
    assert s.health().status_code == 501
    st = c.sys.read_seal_status()
    assert st["initialized"] is False and st["sealed"] is True and st["storage_type"] == "inmem"
    # 초기화 전엔 루트 토큰이 있을 리 없고 unseal 도 거부된다
    assert c.sys.is_initialized() is False
    r = raw("GET", "sys/mounts", token=None, addr=s.addr)
    assert r.status_code == 503 and "Vault is sealed" in r.text

    # 2) operator init = sys/init. Shamir 조각 수/임계를 정하고 unseal 키와 루트 토큰을 딱 한 번 돌려받는다
    init = c.sys.initialize(secret_shares=3, secret_threshold=2)
    assert len(init["keys_base64"]) == 3 and init["root_token"].startswith("hvs.")
    st = c.sys.read_seal_status()
    assert st["initialized"] is True and st["sealed"] is True and (st["t"], st["n"]) == (2, 3)
    assert s.health().status_code == 503                              # 초기화됐지만 봉인
    assert s.health(sealedcode=200).status_code == 200                # 상태 코드는 쿼리로 바꿀 수 있다 (헬스체크용)
    # 두 번 init 은 안 된다
    with pytest.raises(hvac.exceptions.VaultError, match="already initialized"):
        c.sys.initialize(secret_shares=1, secret_threshold=1)

    # 3) 봉인 중엔 루트 토큰이 있어도 sys/seal-status, sys/health, sys/init, sys/unseal 외엔 전부 503
    r = raw("GET", "sys/mounts", token=init["root_token"], addr=s.addr)
    assert r.status_code == 503 and r.json() == {"errors": ["Vault is sealed"]}
    r = raw("GET", "auth/token/lookup-self", token=init["root_token"], addr=s.addr)
    assert r.status_code == 503

    # 4) 조각을 임계(2) 만큼 넣어야 열린다. 1개 넣으면 progress 만 오른다
    st = c.sys.submit_unseal_key(init["keys_base64"][0])
    assert st["sealed"] is True and st["progress"] == 1
    # 같은 조각을 또 넣어도 오류는 없지만 진행이 안 된다 (중복은 무시)
    st = c.sys.submit_unseal_key(init["keys_base64"][0])
    assert st["sealed"] is True and st["progress"] == 1
    st = c.sys.submit_unseal_key(init["keys_base64"][2])
    assert st["sealed"] is False and st["progress"] == 0
    assert s.health().status_code == 200
    h = s.health().json()
    assert h["initialized"] and not h["sealed"] and not h["standby"]

    # 5) 열리면 루트 토큰으로 쓸 수 있다
    rc = client(token=init["root_token"], addr=s.addr)
    assert rc.is_authenticated()
    rc.sys.enable_secrets_engine("kv", path="kv", options={"version": "2"})
    rc.secrets.kv.v2.create_or_update_secret(path="a", secret={"x": "1"}, mount_point="kv")

    # 6) operator seal 은 sudo 경로. 봉인하면 다시 503 이고 메모리의 barrier 키가 버려진다.
    rc.sys.seal()
    assert s.health().status_code == 503
    assert c.sys.read_seal_status()["sealed"] is True
    # unseal 진행 중 -reset 으로 모은 조각을 버릴 수 있다
    c.sys.submit_unseal_key(init["keys_base64"][1])
    assert c.sys.read_seal_status()["progress"] == 1
    assert c.sys.submit_unseal_key(reset=True)["progress"] == 0
    c.sys.submit_unseal_keys(init["keys_base64"][:2])
    assert c.sys.read_seal_status()["sealed"] is False
    # 다시 열면 데이터는 그대로다 (inmem 이라도 프로세스가 살아 있으면)
    assert rc.secrets.kv.v2.read_secret_version(path="a", mount_point="kv", raise_on_deleted_version=True)["data"]["data"] == {"x": "1"}


def test_inmem_server_restart_loses_everything(inmem_server):
    """inmem 은 저장소가 메모리라 프로세스가 죽으면 init 부터 다시다 (dev 모드가 이걸 쓴다). 메인 서버는 raft 라 봉인만 된다."""
    s = inmem_server
    c = client(addr=s.addr)
    c.sys.initialize(secret_shares=1, secret_threshold=1)
    assert c.sys.is_initialized()
    s.stop()
    # 같은 설정으로 다시 띄우면 uninitialized
    s2 = TempServer(s.port, s.proc.args[2])
    try:
        assert s2.health().status_code == 501
    finally:
        s2.stop()


# ---------------------------------------------------------------- dev 모드

def test_dev_mode_is_preinitialized_inmem_and_prints_unseal_key(dev_server):
    s = dev_server
    c = client(token="learn-dev-root", addr=s.addr)
    st = c.sys.read_seal_status()
    # dev 모드: 뜨자마자 init+unseal, Shamir 1/1, 저장소 inmem, 루트 토큰은 내가 정한 값
    assert st["initialized"] and not st["sealed"]
    assert (st["t"], st["n"]) == (1, 1) and st["storage_type"] == "inmem"
    assert c.is_authenticated() and c.auth.token.lookup_self()["data"]["policies"] == ["root"]
    # kv v2 가 secret/ 에 미리 마운트돼 있다
    mounts = c.sys.list_mounted_secrets_engines()["data"]
    assert mounts["secret/"]["type"] == "kv" and mounts["secret/"]["options"]["version"] == "2"
    # unseal 키는 stdout 에 찍힌다 → 그 키로 seal/unseal 이 된다 (학습용일 뿐, 운영 금지)
    c.sys.seal()
    assert s.health().status_code == 503
    log = s.stop()
    m = re.search(r"Unseal Key: (\S+)", log)
    assert m and "Root Token: learn-dev-root" in log
    assert "development mode should not be used in production" in log.lower() or "WARNING! dev mode is enabled" in log


# ---------------------------------------------------------------- 메인 서버(learn-vault): 설정, 기본 마운트, 인증 오류

def test_main_server_is_raft_shamir_3_of_2(vault):
    st = vault.sys.read_seal_status()
    assert st["type"] == "shamir" and st["storage_type"] == "raft"
    assert (st["t"], st["n"]) == (2, 3) and st["version"] == "2.2.3"
    h = raw("GET", "sys/health")
    assert h.status_code == 200
    body = h.json()
    assert body["initialized"] and not body["sealed"] and not body["standby"] and not body["performance_standby"]
    assert body["replication_performance_mode"] == "disabled" and body["replication_dr_mode"] == "disabled"   # Enterprise 기능
    # 설정 파일 내용은 sys/config/state/sanitized 로 본다 (비밀 값은 가려진다)
    cfg = vault.read("sys/config/state/sanitized")["data"]
    assert cfg["storage"]["type"] == "raft" and cfg["listeners"][0]["config"]["tls_disable"] in (True, "true")
    assert cfg["api_addr"] == "http://vault:8200" and cfg["disable_mlock"] is True
    assert cfg["storage"]["raft"]["node_id"] == "vault-main"


def test_default_mounts(vault):
    secrets = vault.sys.list_mounted_secrets_engines()["data"]
    assert {"sys/", "identity/", "cubbyhole/"} <= set(secrets)
    assert secrets["cubbyhole/"]["type"] == "cubbyhole" and secrets["identity/"]["type"] == "identity" and secrets["sys/"]["type"] == "system"
    # server 모드엔 dev 와 달리 secret/ 이 없다 (KV 는 직접 마운트)
    assert "secret/" not in secrets
    auths = vault.sys.list_auth_methods()["data"]
    assert set(auths) >= {"token/"} and auths["token/"]["type"] == "token"
    # sys/, cubbyhole/, identity/ 는 못 지운다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot unmount"):
        vault.sys.disable_secrets_engine("sys")
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot unmount"):
        vault.sys.disable_secrets_engine("cubbyhole")


def test_missing_or_bad_token_is_403(vault):
    # 토큰이 없어도, 틀려도 403. 어떤 경로가 있는지조차 알려주지 않는다
    r = raw("GET", "sys/mounts", token=None)
    assert r.status_code == 403 and r.json() == {"errors": ["permission denied"]}
    r = raw("GET", "sys/mounts", token="hvs.bogus")
    assert r.status_code == 403 and "invalid token" in r.text
    r = raw("GET", "no/such/path", token=ROOT_TOKEN)
    assert r.status_code == 404                                   # 루트 토큰이면 비로소 "없는 경로" 가 보인다
    # 인증 없이 되는 것: seal-status, health, init 상태
    for path in ("sys/seal-status", "sys/health", "sys/init"):
        assert raw("GET", path, token=None).status_code == 200, path
    # hvac 는 403 을 Forbidden 예외로 바꾼다
    with pytest.raises(hvac.exceptions.Forbidden):
        client(token="hvs.bogus").sys.list_mounted_secrets_engines()


# ---------------------------------------------------------------- CLI = API = hvac

def test_cli_api_hvac_are_the_same_http_calls(vault, vault_cli, reg):
    mount = reg.mount("kv", prefix="00", options={"version": "2"})
    # CLI 로 쓰고
    out = cli("kv", "put", "-format=json", f"-mount={mount}", "db", "user=app", "password=s3cret")
    assert json.loads(out)["data"]["version"] == 1
    # hvac 로 읽고
    got = vault.secrets.kv.v2.read_secret_version(path="db", mount_point=mount, raise_on_deleted_version=True)
    assert got["data"]["data"] == {"user": "app", "password": "s3cret"}
    # 원시 HTTP 로도 같은 경로다: kv v2 는 <mount>/data/<path>
    r = raw("GET", f"{mount}/data/db")
    assert r.status_code == 200 and r.json()["data"]["data"]["password"] == "s3cret"
    assert r.json()["data"]["metadata"]["version"] == 1

    # -output-curl-string: 실행하지 않고 같은 HTTP 요청을 curl 로 보여준다
    curl = cli("kv", "get", "-output-curl-string", f"-mount={mount}", "db").strip()
    assert curl.startswith("curl ") and f"/v1/{mount}/data/db" in curl
    assert 'X-Vault-Token: $(vault print token)' in curl           # 토큰은 평문으로 안 찍는다
    assert "X-Vault-Request: true" in curl
    # -format=json 의 lease/renewable/data 구조는 API 응답 그대로다
    j = json.loads(cli("kv", "get", "-format=json", f"-mount={mount}", "db"))
    assert set(j) >= {"request_id", "lease_id", "renewable", "lease_duration", "data"}
    # CLI 의 kv 명령은 v1/v2 를 알아내려고 먼저 sys/internal/ui/mounts/<path> 를 조회한다
    assert "sys/internal/ui/mounts" not in curl
    # 'vault read' 는 경로 변환이 없다. kv v2 를 <mount>/db 로 읽으면 실패도 아니고(rc 0) 값도 없이 경고만 온다
    p = cli("read", f"{mount}/db", check=False)
    assert p.returncode == 0 and p.stdout == "" and "Invalid path for a versioned K/V secrets engine" in p.stderr
    assert json.loads(cli("read", "-format=json", f"{mount}/data/db"))["data"]["data"]["user"] == "app"


def test_cli_token_helper_and_env(vault_cli, tmp_path):
    # VAULT_TOKEN 이 없으면 CLI 는 토큰 헬퍼(~/.vault-token) 를 본다. HOME 을 비우면 토큰이 없다
    p = cli("token", "lookup", token=None, env={"HOME": str(tmp_path)}, check=False)
    assert p.returncode == 2 and "permission denied" in p.stderr
    # vault login 은 헬퍼 파일에 토큰을 저장한다
    cli("login", "-no-print", ROOT_TOKEN, token=None, env={"HOME": str(tmp_path)})
    assert (tmp_path / ".vault-token").read_text() == ROOT_TOKEN
    assert "root" in cli("token", "lookup", "-format=json", token=None, env={"HOME": str(tmp_path)})


# ---------------------------------------------------------------- barrier: 디스크엔 암호문만

def test_barrier_disk_has_no_plaintext(vault, reg):
    mount = reg.mount("kv", prefix="00bar", options={"version": "2"})
    key, value = unique("key"), f"plain-{unique('val')}"
    vault.secrets.kv.v2.create_or_update_secret(path=key, secret={"v": value}, mount_point=mount)
    # raft 는 /vault/file/vault.db(FSM, bolt) 와 raft/raft.db(로그) 에 쓴다. 둘 다 strings 로 평문 문자열을 뽑아 센다
    # (busybox `grep -a` 는 bolt 파일의 긴 바이너리 "줄" 에서 매치를 놓친다)
    files = "/vault/file/vault.db /vault/file/raft/raft.db"

    def count(needle):
        out = docker_exec(CONTAINER, "sh", "-c", f"strings -n 6 {files} | grep -c -- '{needle}' || true").strip()
        return int(out.splitlines()[-1])

    assert count(value) == 0, "비밀 값이 평문으로 디스크에 있다"
    assert count(key) == 0, "KV 키 이름이 평문으로 디스크에 있다"
    assert count(mount) == 0, "마운트 경로가 평문으로 디스크에 있다 (마운트 테이블도 barrier 안)"
    # 반면 저장소 키(경로) 는 평문이다. barrier 는 값만 암호화한다: logical/<mount uuid>/..., core/mounts, sys/policy/default
    uuid_ = vault.sys.list_mounted_secrets_engines()["data"][f"{mount}/"]["uuid"]
    assert count(f"logical/{uuid_}/") > 0
    assert count("core/mounts") > 0 and count("sys/policy/default") > 0
    # KV v2 는 그 아래 경로마저 salt 해시로 바꿔 둔다 (versions/<hash>, metadata/<hash>) → 키 이름이 경로에도 안 남는다
    paths = docker_exec(CONTAINER, "sh", "-c", f"strings -n 6 {files} | grep -o 'logical/{uuid_}/[^\"]*' | sort -u")
    assert "/versions/" in paths and "/metadata/" in paths and key not in paths
