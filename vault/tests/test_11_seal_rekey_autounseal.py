"""11 Seal: operator seal/unseal, rekey(nonce 절차), rotate(barrier 키 term), generate-root(OTP), transit auto-unseal 노드, Shamir → transit seal 마이그레이션.
rekey/generate-root/마이그레이션은 공용 서버의 키를 바꾸지 않도록 호스트 임시 서버(file 저장소) 에서 한다."""
import base64
import json
import os
import subprocess
import time

import hvac
import pytest
import requests

from conftest import ADDR, CLI, CONTAINER, ROOT, ROOT_TOKEN, UNSEAL_KEYS, client, compose, docker, ensure_unsealed, raw, unique, wait_for
from test_00_setup import TempServer, free_port

AU_ADDR = "http://127.0.0.1:18204"
AU_CONTAINER = "learn-vault-autounseal"
AU_INIT = ROOT / ".vault" / "autounseal-init.json"


XCLI_HOME = ROOT / ".vault" / "cli-home-11"          # ~/.vault-token 토큰 헬퍼가 끼어들지 않도록 빈 HOME


def xcli(addr, *args, token=None, check=True, input=None):
    XCLI_HOME.mkdir(parents=True, exist_ok=True)
    env = {"PATH": "/usr/bin:/bin", "VAULT_ADDR": addr, "HOME": str(XCLI_HOME)}
    if token:
        env["VAULT_TOKEN"] = token
    r = subprocess.run([CLI, *args], capture_output=True, text=True, env=env, input=input, timeout=60)
    if check:
        assert r.returncode == 0, r.stderr
        return r.stdout
    return r


def wait_ready(addr=ADDR, token=ROOT_TOKEN):
    """unseal 직후엔 post-unseal 설정이 끝날 때까지 잠깐 500/503 을 준다."""
    wait_for(lambda: requests.get(f"{addr}/v1/auth/token/lookup-self", headers={"X-Vault-Token": token}, timeout=5).status_code == 200, timeout=30, what="unseal 뒤 준비")


def file_server(tmp_path, port, extra=""):
    data = tmp_path / "data"; data.mkdir(exist_ok=True)
    hcl = tmp_path / "vault.hcl"
    hcl.write_text(f'''
disable_mlock = true
api_addr = "http://127.0.0.1:{port}"
listener "tcp" {{ address = "127.0.0.1:{port}"  tls_disable = true }}
storage "file" {{ path = "{data}" }}
enable_unauthenticated_access = ["rekey", "generate-root"]   # 2.0 부터 rekey/generate-root 가 인증 필요(CVE-2026-5807). 옛 동작은 이 키로
{extra}
''')
    return TempServer(port, f"-config={hcl}")


@pytest.fixture
def temp(vault_cli, tmp_path):
    """file 저장소 임시 서버, Shamir 3/2 로 init 해서 준다. 재시작 실험을 위해 포트/경로를 돌려준다."""
    port = free_port()
    s = file_server(tmp_path, port)
    init = json.loads(xcli(s.addr, "operator", "init", "-key-shares=3", "-key-threshold=2", "-format=json"))
    for k in init["unseal_keys_b64"][:2]:
        xcli(s.addr, "operator", "unseal", k)
    s.init, s.tmp_path = init, tmp_path
    client(token=init["root_token"], addr=s.addr).sys.enable_secrets_engine("kv", path="secret", options={"version": "2"})   # server 모드엔 secret/ 이 없다
    yield s
    s.stop()


def tclient(s, token=None):
    return client(token=token or s.init["root_token"], addr=s.addr)


# ---------------------------------------------------------------- seal / unseal

def test_seal_needs_sudo_and_blocks_everything_until_threshold(vault, reg):
    # sudo 없는 토큰은 못 봉인한다 (sys/seal 은 sudo 경로)
    tok = reg.token(policies=["default"], ttl="5m")["client_token"]
    assert raw("PUT", "sys/seal", token=tok).status_code == 403
    pol = reg.policy('path "sys/seal" { capabilities = ["update", "sudo"] }', prefix="seal-only")
    tok2 = reg.token(policies=[pol], ttl="5m")["client_token"]
    try:
        assert raw("PUT", "sys/seal", token=tok2).status_code == 204
        # 봉인되면 health 503, 모든 인증 API 503 "Vault is sealed", 루트 토큰도 소용없다
        assert raw("GET", "sys/health", token=None).status_code == 503
        r = raw("GET", "auth/token/lookup-self")
        assert r.status_code == 503 and "Vault is sealed" in r.text
        st = raw("GET", "sys/seal-status", token=None).json()
        assert st["sealed"] is True and st["t"] == 2 and st["n"] == 3 and st["progress"] == 0
        # 조각 하나: progress 1, 아직 봉인. -reset 으로 진행을 지운다. 다른 조각 둘이면 열린다 (순서 무관)
        assert raw("PUT", "sys/unseal", json={"key": UNSEAL_KEYS[0]}, token=None).json()["progress"] == 1
        assert raw("PUT", "sys/unseal", json={"reset": True}, token=None).json()["progress"] == 0
        assert raw("PUT", "sys/unseal", json={"key": UNSEAL_KEYS[2]}, token=None).json()["progress"] == 1
        # 틀린 조각: 형식이 맞으면 임계에 도달한 순간 복원이 실패하고 진행이 0 으로 리셋된다 (조각 하나가 틀려도 처음부터)
        r = raw("PUT", "sys/unseal", json={"key": base64.b64encode(b"x" * 33).decode()}, token=None)
        assert r.status_code == 400 and "failed to decrypt" in r.text, r.text
        assert raw("GET", "sys/seal-status", token=None).json()["progress"] == 0
        assert raw("PUT", "sys/unseal", json={"key": UNSEAL_KEYS[1]}, token=None).json()["progress"] == 1
        out = raw("PUT", "sys/unseal", json={"key": UNSEAL_KEYS[0]}, token=None).json()
        assert out["sealed"] is False and out["progress"] == 0
        # 토큰·마운트·데이터는 그대로다 (봉인은 메모리의 마스터 키만 지운다). 직후 잠깐은 500/503
        wait_ready()
    finally:
        ensure_unsealed(); wait_ready()


# ---------------------------------------------------------------- rekey

def test_rekey_is_a_nonce_bound_multi_step_and_invalidates_old_shares(temp):
    c = tclient(temp)
    c.secrets.kv.v2.create_or_update_secret(path="k", secret={"a": "1"}, mount_point="secret")
    old = temp.init["unseal_keys_b64"]
    # init: 새 조각 수/임계 지정 → nonce. 진행 중엔 두 번 init 못 한다
    st = c.sys.start_rekey(secret_shares=5, secret_threshold=3)
    assert st["started"] and st["nonce"] and st["t"] == 3 and st["n"] == 5 and st["progress"] == 0 and st["verification_required"] is False
    with pytest.raises(hvac.exceptions.InvalidRequest, match="rekey already in progress"):
        c.sys.start_rekey(secret_shares=5, secret_threshold=3)
    # 옛 임계(2) 만큼 옛 조각을 nonce 와 함께 넣는다. 틀린 nonce 는 거부
    with pytest.raises(hvac.exceptions.InvalidRequest, match="incorrect nonce"):
        c.sys.rekey(old[0], nonce="bogus")
    r1 = c.sys.rekey(old[0], nonce=st["nonce"])
    assert r1["progress"] == 1 and "keys" not in r1
    r2 = c.sys.rekey(old[1], nonce=st["nonce"])
    assert r2["complete"] is True and len(r2["keys_base64"]) == 5
    new = r2["keys_base64"]
    assert not set(new) & set(old)
    # 봉인 뒤: 옛 조각은 무효, 새 조각 3개가 필요 (2개론 부족)
    c.sys.seal()
    anon = client(addr=temp.addr)
    assert anon.sys.submit_unseal_key(old[0])["progress"] == 1                        # 조각 자체는 형식이 맞아 progress 는 오르지만
    assert anon.sys.submit_unseal_key(old[1])["progress"] == 2                        # 새 임계(3) 전까진 틀린 줄 모른다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="failed to decrypt keys from storage"):   # 임계에 도달하면 복원 실패 (옛 키), 진행 리셋
        anon.sys.submit_unseal_key(old[2])
    assert anon.sys.read_seal_status()["progress"] == 0
    anon.sys.submit_unseal_key(new[0]); anon.sys.submit_unseal_key(new[1])
    assert anon.sys.is_sealed()
    assert anon.sys.submit_unseal_key(new[2])["sealed"] is False
    # 데이터와 루트 토큰은 그대로 (rekey 는 마스터 키를 감싸는 조각만 바꾼다). 마스터 키 자체도 새로 만든다
    assert c.secrets.kv.v2.read_secret_version(path="k", mount_point="secret", raise_on_deleted_version=True)["data"]["data"]["a"] == "1"
    assert c.sys.read_seal_status()["t"] == 3 and c.sys.read_seal_status()["n"] == 5
    # cancel
    st = c.sys.start_rekey(secret_shares=3, secret_threshold=2)
    assert st["started"] is True
    # 2.x: cancel 도 nonce 를 요구한다. nonce 없는 DELETE(hvac cancel_rekey, CLI -cancel 포함) 는 400 "failed to cancel rekey: invalid request"/"EOF"
    r = requests.delete(f"{temp.addr}/v1/sys/rekey/init", headers={"X-Vault-Token": temp.init["root_token"]}, timeout=5)
    assert r.status_code == 400 and ("invalid request" in r.text or "EOF" in r.text), r.text
    r = requests.delete(f"{temp.addr}/v1/sys/rekey/init", json={"nonce": st["nonce"]}, timeout=5)
    assert r.status_code == 204, r.text
    assert c.sys.read_rekey_progress()["started"] is False


# ---------------------------------------------------------------- rotate

def test_rotate_changes_barrier_key_term_not_unseal_keys(vault):
    r = raw("GET", "sys/key-status")
    assert r.status_code == 200, r.text
    before = r.json()["data"]
    assert before["term"] >= 1 and before["encryptions"] > 0
    raw("PUT", "sys/rotate").raise_for_status()
    after = raw("GET", "sys/key-status").json()["data"]
    assert after["term"] == before["term"] + 1 and after["encryptions"] < before["encryptions"]   # 새 term 의 카운터는 0 근처에서 다시
    # unseal 키(마스터 키 조각) 는 그대로 — 봉인했다 열어 본다 (기존 키로 열린다)
    raw("PUT", "sys/seal").raise_for_status()
    try:
        for k in UNSEAL_KEYS[:2]:
            raw("PUT", "sys/unseal", json={"key": k}, token=None)
        assert raw("GET", "sys/seal-status", token=None).json()["sealed"] is False
    finally:
        ensure_unsealed(); wait_ready()
    # 옛 term 으로 암호화된 데이터도 읽힌다 (keyring 이 모든 term 을 보관). 자동 회전 설정
    cfg = raw("GET", "sys/rotate/config").json()["data"]
    assert cfg["max_operations"] == 3865470566 and cfg["interval"] == 0           # 기본: 약 2^32 * 0.9 번 암호화마다, 시간 기준 없음
    assert raw("GET", "sys/key-status").json()["data"]["term"] == after["term"]


# ---------------------------------------------------------------- generate-root

def test_generate_root_needs_threshold_shares_and_otp(vault, temp):
    keys = temp.init["unseal_keys_b64"]
    # 2.x: 공용 서버(기본 설정) 에선 토큰 없이 403. 임시 서버는 enable_unauthenticated_access 로 옛 동작
    assert raw("GET", "sys/generate-root/attempt", token=None).status_code == 403 and raw("GET", "sys/rekey/init", token=None).status_code == 403
    assert raw("GET", "sys/generate-root/attempt").status_code == 200
    assert requests.get(f"{temp.addr}/v1/sys/generate-root/attempt", timeout=5).status_code == 200
    # OTP 를 만들고 시작한다 (nonce). 조각을 임계만큼 넣으면 OTP 로 XOR 된 encoded token 이 나온다
    otp = xcli(temp.addr, "operator", "generate-root", "-generate-otp").strip()
    assert len(otp) == 28
    st = json.loads(xcli(temp.addr, "operator", "generate-root", "-init", f"-otp={otp}", "-format=json"))
    assert st["started"] and st["progress"] == 0 and st["required"] == 2 and st["nonce"]
    # 루트 토큰 없이 (봉인 해제 조각만으로) 진행된다. 틀린 nonce 는 거부
    r = xcli(temp.addr, "operator", "generate-root", "-nonce=bogus", "-format=json", "-", check=False, input=keys[0] + "\n")   # "-" = stdin 에서 조각
    assert r.returncode != 0 and "incorrect nonce" in r.stderr
    s1 = json.loads(xcli(temp.addr, "operator", "generate-root", f"-nonce={st['nonce']}", "-format=json", "-", input=keys[0] + "\n"))
    assert s1["progress"] == 1 and not s1["encoded_token"]
    s2 = json.loads(xcli(temp.addr, "operator", "generate-root", f"-nonce={st['nonce']}", "-format=json", "-", input=keys[1] + "\n"))
    assert s2["complete"] and s2["encoded_token"]
    # encoded token 은 OTP 없이는 쓸모없다. decode 하면 진짜 루트 토큰
    assert client(token=s2["encoded_token"], addr=temp.addr).sys.is_initialized() and requests.get(f"{temp.addr}/v1/auth/token/lookup-self", headers={"X-Vault-Token": s2["encoded_token"]}).status_code == 403
    root2 = xcli(temp.addr, "operator", "generate-root", f"-decode={s2['encoded_token']}", f"-otp={otp}").strip()
    me = tclient(temp, root2).auth.token.lookup_self()["data"]
    assert me["policies"] == ["root"] and me["ttl"] == 0 and root2 != temp.init["root_token"]
    # 루트 토큰이 둘. 원래 것을 폐기해도 새 것으로 운영 가능 → "루트 토큰은 쓰고 바로 폐기, 필요하면 generate-root" 가 가능한 이유
    tclient(temp, root2).auth.token.revoke(temp.init["root_token"])
    assert requests.get(f"{temp.addr}/v1/auth/token/lookup-self", headers={"X-Vault-Token": temp.init["root_token"]}).status_code == 403
    temp.init["root_token"] = root2
    assert tclient(temp).sys.read_root_generation_progress()["started"] is False


# ---------------------------------------------------------------- transit auto-unseal 노드

@pytest.fixture(scope="module")
def seal_token(vault):
    """learn-vault 에 transit-seal/ 마운트 + autounseal 키 + 그 키만 쓰는 정책의 periodic 토큰. 모듈 끝에 토큰은 두고(컨테이너가 쓴다) 마운트는 남긴다."""
    mounts = vault.sys.list_mounted_secrets_engines()["data"]
    if "transit-seal/" not in mounts:
        vault.sys.enable_secrets_engine("transit", path="transit-seal")
    try:
        keys = vault.secrets.transit.list_keys(mount_point="transit-seal")["data"]["keys"]
    except hvac.exceptions.InvalidPath:
        keys = []
    if "autounseal" not in keys:
        vault.secrets.transit.create_key(name="autounseal", mount_point="transit-seal")
    vault.sys.create_or_update_policy("learn-autounseal", '''
path "transit-seal/encrypt/autounseal" { capabilities = ["update"] }
path "transit-seal/decrypt/autounseal" { capabilities = ["update"] }
''')
    tok = vault.auth.token.create(policies=["learn-autounseal"], period="24h", no_parent=True, no_default_policy=True)["auth"]["client_token"]
    return tok


@pytest.fixture(scope="module")
def au(vault, seal_token):
    """auto-unseal 노드 컨테이너를 (LEARN_VAULT_SEAL_TOKEN 으로) 띄우고 recovery 3/2 로 init 한다. 모듈 끝에 컨테이너/볼륨을 지운다."""
    env = {**os.environ, "LEARN_VAULT_SEAL_TOKEN": seal_token}
    subprocess.run(["docker", "compose", "--profile", "autounseal", "rm", "-sf", "vault-autounseal"], cwd=ROOT, capture_output=True)
    subprocess.run(["docker", "volume", "rm", "-f", "vault_vault-au-data"], capture_output=True)
    r = subprocess.run(["docker", "compose", "--profile", "autounseal", "up", "-d", "--no-deps", "vault-autounseal"], cwd=ROOT, env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    wait_for(lambda: requests.get(f"{AU_ADDR}/v1/sys/health", timeout=2).status_code == 501 if _reachable(AU_ADDR) else False, timeout=60, what="autounseal 노드 기동(uninitialized)")
    init = json.loads(xcli(AU_ADDR, "operator", "init", "-recovery-shares=3", "-recovery-threshold=2", "-format=json"))
    AU_INIT.write_text(json.dumps(init, indent=2))
    # init 직후엔 auto-unseal → post-unseal 셋업이 끝날 때까지 "local node not active but active cluster node not found"(500) 가 날 수 있다
    wait_for(lambda: requests.get(f"{AU_ADDR}/v1/sys/health", timeout=2).status_code == 200, timeout=60, what="autounseal 노드 active")
    client(token=init["root_token"], addr=AU_ADDR).sys.enable_secrets_engine("kv", path="secret", options={"version": "2"})
    yield {"token": init["root_token"], "recovery": init["recovery_keys_b64"], "env": env}
    subprocess.run(["docker", "compose", "--profile", "autounseal", "rm", "-sf", "vault-autounseal"], cwd=ROOT, capture_output=True)
    subprocess.run(["docker", "volume", "rm", "-f", "vault_vault-au-data"], capture_output=True)
    AU_INIT.unlink(missing_ok=True)


def _reachable(addr):
    try:
        requests.get(f"{addr}/v1/sys/health", timeout=2); return True
    except requests.ConnectionError:
        return False


def au_health():
    return requests.get(f"{AU_ADDR}/v1/sys/health", timeout=3).json()


def test_autounseal_node_has_recovery_keys_and_unseals_itself(vault, au):
    init = json.loads(AU_INIT.read_text())
    assert "unseal_keys_b64" in init and init["unseal_keys_b64"] == [] and len(init["recovery_keys_b64"]) == 3   # unseal 키가 없다
    st = requests.get(f"{AU_ADDR}/v1/sys/seal-status", timeout=5).json()
    assert st["sealed"] is False and st["type"] == "transit" and st["recovery_seal"] is True and st["t"] == 2 and st["n"] == 3
    # init 직후 이미 unsealed: 마스터 키를 상위 Vault 의 transit 키로 감싸 저장하고 기동 때 decrypt 해서 푼다
    assert au_health()["sealed"] is False
    # recovery 키를 unseal 에 넣어도 아무 일도 없다 (auto-unseal 노드의 sys/unseal 은 상태만 돌려준다)
    r = requests.put(f"{AU_ADDR}/v1/sys/unseal", json={"key": au["recovery"][0]}, timeout=5)
    assert r.status_code == 200 and r.json()["sealed"] is False and r.json()["progress"] == 0
    # 상위 Vault 쪽: 키 사용 흔적 (encrypt/decrypt 카운트는 안 보이지만 키가 있고 삭제 불가)
    k = vault.secrets.transit.read_key(name="autounseal", mount_point="transit-seal")["data"]
    assert k["deletion_allowed"] is False and k["type"] == "aes256-gcm96"


def test_autounseal_restart_unseals_automatically_but_not_while_upstream_is_sealed(vault, au):
    c = client(token=au["token"], addr=AU_ADDR)
    c.secrets.kv.v2.create_or_update_secret(path="x", secret={"v": "1"}, mount_point="secret")
    docker("restart", AU_CONTAINER)
    wait_for(lambda: _reachable(AU_ADDR) and au_health()["sealed"] is False, timeout=60, what="재시작 뒤 자동 unseal")
    assert c.secrets.kv.v2.read_secret_version(path="x", mount_point="secret", raise_on_deleted_version=True)["data"]["data"]["v"] == "1"
    def exited():
        return docker("inspect", "-f", "{{.State.Running}}", AU_CONTAINER).stdout.strip() == "false"
    # 상위 Vault 를 봉인한 채 재시작하면 "봉인된 채 뜨는" 게 아니라 기동 때 seal 설정 검사(encrypt 테스트) 가 503 으로 실패해 프로세스가 죽는다
    raw("PUT", "sys/seal").raise_for_status()
    try:
        docker("restart", AU_CONTAINER)
        wait_for(exited, timeout=60, what="기동 실패로 종료")
        logs = docker("logs", "--since", "30s", AU_CONTAINER).stderr + docker("logs", "--since", "30s", AU_CONTAINER).stdout
        assert "error parsing Seal configuration" in logs and "Vault is sealed" in logs, logs[-800:]
    finally:
        ensure_unsealed(); wait_ready()
    # 상위가 열린 뒤 다시 띄우면 자동으로 열린다 (재시작 정책이 없으면 사람이 올려야 한다)
    docker("start", AU_CONTAINER)
    wait_for(lambda: _reachable(AU_ADDR) and au_health()["sealed"] is False, timeout=90, interval=2, what="상위 unseal 뒤 자동 unseal")
    # seal 토큰 권한을 회수해도 마찬가지로 기동 실패 (403)
    vault.sys.create_or_update_policy("learn-autounseal", 'path "transit-seal/decrypt/autounseal" { capabilities = ["update"] }')
    try:
        docker("restart", AU_CONTAINER)
        wait_for(exited, timeout=60, what="권한 없음으로 종료")
        assert "permission denied" in docker("logs", "--since", "30s", AU_CONTAINER).stderr + docker("logs", "--since", "30s", AU_CONTAINER).stdout
    finally:
        vault.sys.create_or_update_policy("learn-autounseal", '''
path "transit-seal/encrypt/autounseal" { capabilities = ["update"] }
path "transit-seal/decrypt/autounseal" { capabilities = ["update"] }
''')
        docker("start", AU_CONTAINER)
    wait_for(lambda: _reachable(AU_ADDR) and au_health()["sealed"] is False, timeout=90, interval=2, what="정책 복구 뒤 자동 unseal")


def test_recovery_keys_are_for_generate_root_and_rekey_not_unseal(au):
    # generate-root 는 recovery 키로 진행한다
    otp = xcli(AU_ADDR, "operator", "generate-root", "-generate-otp").strip()
    st = json.loads(xcli(AU_ADDR, "operator", "generate-root", "-init", f"-otp={otp}", "-format=json"))
    for k in au["recovery"][:2]:
        s = json.loads(xcli(AU_ADDR, "operator", "generate-root", f"-nonce={st['nonce']}", "-format=json", "-", input=k + "\n"))
    root2 = xcli(AU_ADDR, "operator", "generate-root", f"-decode={s['encoded_token']}", f"-otp={otp}").strip()
    assert client(token=root2, addr=AU_ADDR).auth.token.lookup_self()["data"]["policies"] == ["root"]
    # recovery 키 rekey 는 -target=recovery
    st = json.loads(xcli(AU_ADDR, "operator", "rekey", "-init", "-target=recovery", "-key-shares=5", "-key-threshold=3", "-format=json"))
    for k in au["recovery"][:2]:
        s = json.loads(xcli(AU_ADDR, "operator", "rekey", "-target=recovery", f"-nonce={st['nonce']}", "-format=json", "-", input=k + "\n"))
    assert s["complete"] and len(s["keys_base64"]) == 5
    au["recovery"] = s["keys_base64"]
    assert requests.get(f"{AU_ADDR}/v1/sys/seal-status", timeout=5).json()["n"] == 5
    # 일반(barrier) rekey 도 된다. 단 조각 수는 1/1 로 강제되고(저장되는 키), 승인은 recovery 키로, 결과 조각은 비어 있다 (새 루트 키는 seal 로 감싸 저장)
    st = json.loads(xcli(AU_ADDR, "operator", "rekey", "-init", "-key-shares=3", "-key-threshold=2", "-format=json"))
    assert st["t"] == 1 and st["n"] == 1 and st["required"] == 3                    # required = recovery 임계(방금 5/3 으로 바꿨다)
    for k in au["recovery"][:3]:
        s = json.loads(xcli(AU_ADDR, "operator", "rekey", f"-nonce={st['nonce']}", "-format=json", "-", input=k + "\n"))
    assert s["complete"] and s["keys_base64"] == []
    assert requests.get(f"{AU_ADDR}/v1/sys/seal-status", timeout=5).json()["sealed"] is False


# ---------------------------------------------------------------- seal 마이그레이션 (Shamir → transit → Shamir)

def test_seal_migration_shamir_to_transit_turns_unseal_keys_into_recovery_keys(temp, seal_token):
    c = tclient(temp)
    c.secrets.kv.v2.create_or_update_secret(path="m", secret={"a": "1"}, mount_point="secret")
    keys = temp.init["unseal_keys_b64"]
    temp.stop()
    transit = f'''
seal "transit" {{
  address    = "{ADDR}"
  token      = "{seal_token}"
  key_name   = "autounseal"
  mount_path = "transit-seal/"
}}'''
    s = file_server(temp.tmp_path, temp.port, transit)
    try:
        st = requests.get(f"{s.addr}/v1/sys/seal-status", timeout=5).json()
        assert st["sealed"] is True and st["type"] == "transit" and st["migration"] is True       # type 은 "설정된" seal, migration=true 가 "저장된 건 다르다" 는 표시
        # 일반 unseal 은 거부, -migrate 로 옛 조각을 넣는다
        r = xcli(s.addr, "operator", "unseal", keys[0], check=False)
        assert r.returncode != 0 and "migrat" in r.stderr.lower()
        xcli(s.addr, "operator", "unseal", "-migrate", keys[0])
        out = json.loads(xcli(s.addr, "operator", "unseal", "-migrate", "-format=json", keys[1]))
        assert out["sealed"] is False and out["type"] == "transit" and out["recovery_seal"] is True
        # 데이터·토큰 그대로. 옛 unseal 키는 이제 recovery 키
        assert c.secrets.kv.v2.read_secret_version(path="m", mount_point="secret", raise_on_deleted_version=True)["data"]["data"]["a"] == "1"
        s.stop()
        # 재시작: 자동으로 열린다
        s = file_server(temp.tmp_path, temp.port, transit)
        wait_for(lambda: requests.get(f"{s.addr}/v1/sys/seal-status", timeout=5).json()["sealed"] is False, timeout=30, what="transit 자동 unseal")
        # 되돌리기: seal 스탠자에 disabled = "true" 를 두고 재시작 → recovery 키로 -migrate → 다시 shamir
        s.stop()
        s = file_server(temp.tmp_path, temp.port, transit.replace('key_name', 'disabled = "true"\n  key_name'))
        st = requests.get(f"{s.addr}/v1/sys/seal-status", timeout=5).json()
        assert st["sealed"] is True and st["migration"] is True
        for k in keys[:2]:
            out = json.loads(xcli(s.addr, "operator", "unseal", "-migrate", "-format=json", k))
        assert out["sealed"] is False and out["type"] == "shamir" and out["recovery_seal"] is False
        assert c.secrets.kv.v2.read_secret_version(path="m", mount_point="secret", raise_on_deleted_version=True)["data"]["data"]["a"] == "1"
    finally:
        s.stop()
        temp.proc = s.proc
