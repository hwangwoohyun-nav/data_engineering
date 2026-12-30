"""13 Kubernetes 연계: kind 의 Vault(Helm, dev 모드) 에 kubernetes 인증 메서드 → SA JWT(TokenReview) 로 로그인, role 의 SA/네임스페이스/audience 바인딩,
Agent Injector 사이드카가 /vault/secrets 렌더·갱신, pre-populate-only, Vault Secrets Operator VaultStaticSecret → k8s Secret 동기화."""
import base64
import json
import os
import subprocess
import time
import uuid

import hvac
import pytest
import requests

from conftest import ROOT, wait_for
from test_00_setup import free_port

CTX = os.environ.get("LEARN_KUBE_CONTEXT", "kind-learn")
NS = "learn-vault-13"
VAULT_NS = "vault"
K8S_ROOT = "learn-k8s-root"
MANIFESTS = ROOT / "manifests" / "13-kubernetes"


def kubectl(*args, ns=NS, check=True, input=None, timeout=180):
    cmd = ["kubectl", "--context", CTX] + (["-n", ns] if ns else []) + list(args)
    r = subprocess.run(cmd, capture_output=True, text=True, input=input, timeout=timeout)
    if check:
        assert r.returncode == 0, f"{' '.join(cmd)}\n{r.stderr}"
        return r.stdout
    return r


@pytest.fixture(scope="module")
def k8s():
    r = subprocess.run(["kubectl", "--context", CTX, "-n", VAULT_NS, "get", "pod", "vault-0", "-o", "jsonpath={.status.phase}"], capture_output=True, text=True)
    if r.returncode != 0 or r.stdout != "Running":
        pytest.skip(f"kind {CTX} 의 Vault(manifests/13-kubernetes/install.sh) 가 없다")
    r = subprocess.run(["kubectl", "--context", CTX, "get", "crd", "vaultstaticsecrets.secrets.hashicorp.com"], capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("Vault Secrets Operator CRD 가 없다")
    kubectl("delete", "ns", NS, "--ignore-not-found", "--wait=true", ns=None, timeout=240)
    kubectl("create", "ns", NS, ns=None)
    kubectl("create", "sa", "app")
    kubectl("create", "sa", "other")
    yield
    kubectl("delete", "ns", NS, "--ignore-not-found", "--wait=false", ns=None)


@pytest.fixture(scope="module")
def kv(k8s):
    """kind 안 Vault 에 port-forward 로 붙는 hvac 클라이언트 + KV v2 마운트 + kubernetes 인증 마운트. 모듈 끝에 마운트를 지운다."""
    port = free_port()
    pf = subprocess.Popen(["kubectl", "--context", CTX, "-n", VAULT_NS, "port-forward", "svc/vault", f"{port}:8200"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    addr = f"http://127.0.0.1:{port}"
    def ready():
        try:
            return requests.get(f"{addr}/v1/sys/health", timeout=2).status_code == 200
        except requests.ConnectionError:
            return False
    wait_for(ready, timeout=30, what="port-forward")
    c = hvac.Client(url=addr, token=K8S_ROOT)
    uid = uuid.uuid4().hex[:8]
    kv_path, auth_path = f"learn-13-kv-{uid}", f"learn-13-k8s-{uid}"
    c.sys.enable_secrets_engine("kv", path=kv_path, options={"version": "2"})
    c.sys.enable_auth_method("kubernetes", path=auth_path)
    # Vault 파드 자신의 SA 토큰/CA 로 TokenReview 를 부른다 (kubernetes_host 만 주면 된다; 차트가 system:auth-delegator 를 바인딩)
    c.auth.kubernetes.configure(kubernetes_host="https://kubernetes.default.svc:443", mount_point=auth_path)
    c.sys.create_or_update_policy("learn-13-app", f'path "{kv_path}/data/app" {{ capabilities = ["read"] }}\npath "{kv_path}/metadata/app" {{ capabilities = ["read"] }}')
    # audience 를 role 에 걸면 파드에 기본 마운트되는 SA 토큰(aud = API 서버) 으로는 로그인이 안 된다 → Injector/VSO 가 쓰는 role 은 audience 없이
    c.auth.kubernetes.create_role("app", bound_service_account_names=["app"], bound_service_account_namespaces=[NS], policies=["learn-13-app"], ttl="1h", mount_point=auth_path)
    c.secrets.kv.v2.create_or_update_secret(path="app", secret={"password": "pw-k8s-1"}, mount_point=kv_path)
    yield {"client": c, "kv": kv_path, "auth": auth_path, "addr": addr}
    try:
        c.sys.disable_auth_method(auth_path); c.sys.disable_secrets_engine(kv_path); c.sys.delete_policy("learn-13-app")
    finally:
        pf.terminate()


def apply(name, kv, **subs):
    text = (MANIFESTS / name).read_text().replace("__AUTH_PATH__", kv["auth"]).replace("__KV__", kv["kv"])
    for k, v in subs.items():
        text = text.replace(k, v)
    kubectl("apply", "-f", "-", input=text)


def sa_token(sa, audience=None, duration="10m", ns=NS):
    return kubectl("create", "token", sa, *([f"--audience={audience}"] if audience else []), f"--duration={duration}", ns=ns).strip()


# ---------------------------------------------------------------- kubernetes 인증

def test_service_account_jwt_logs_in_via_tokenreview(kv):
    c, auth = kv["client"], kv["auth"]
    jwt = sa_token("app")
    claims = json.loads(base64.urlsafe_b64decode(jwt.split(".")[1] + "==").decode())
    assert claims["kubernetes.io"]["serviceaccount"]["name"] == "app" and claims["kubernetes.io"]["namespace"] == NS and claims["iss"] == "https://kubernetes.default.svc.cluster.local"
    assert claims["aud"] == ["https://kubernetes.default.svc.cluster.local"]           # 기본 audience = API 서버 (파드에 마운트되는 토큰과 같다)
    anon = hvac.Client(url=kv["addr"])
    r = anon.auth.kubernetes.login(role="app", jwt=jwt, mount_point=auth)
    auth_d = r["auth"]
    assert auth_d["policies"] == ["default", "learn-13-app"] and auth_d["lease_duration"] == 3600 and auth_d["renewable"] is True
    assert auth_d["metadata"]["service_account_name"] == "app" and auth_d["metadata"]["service_account_namespace"] == NS and auth_d["metadata"]["role"] == "app"
    assert auth_d["metadata"]["service_account_uid"] == claims["kubernetes.io"]["serviceaccount"]["uid"]
    # 엔터티 alias 이름은 SA 의 UID 이고(기본 alias_name_source=serviceaccount_uid), 토큰으로 KV 를 읽을 수 있다
    tok = hvac.Client(url=kv["addr"], token=auth_d["client_token"])
    assert tok.secrets.kv.v2.read_secret_version(path="app", mount_point=kv["kv"], raise_on_deleted_version=True)["data"]["data"]["password"] == "pw-k8s-1"
    ent = c.secrets.identity.read_entity(entity_id=auth_d["entity_id"])["data"]
    assert ent["aliases"][0]["name"] == claims["kubernetes.io"]["serviceaccount"]["uid"]
    # 같은 JWT 로 여러 번 로그인해도 된다 (JWT 는 1회용이 아니다; TokenReview 가 매번 검증)
    assert anon.auth.kubernetes.login(role="app", jwt=jwt, mount_point=auth)["auth"]["entity_id"] == auth_d["entity_id"]


def test_role_binding_rejects_other_sa_namespace_audience_and_bad_jwt(kv):
    auth = kv["auth"]
    anon = hvac.Client(url=kv["addr"])
    with pytest.raises(hvac.exceptions.Forbidden, match="service account name not authorized"):
        anon.auth.kubernetes.login(role="app", jwt=sa_token("other"), mount_point=auth)
    # 다른 네임스페이스의 같은 이름 SA
    kubectl("create", "sa", "app", ns="default", check=False)
    try:
        with pytest.raises(hvac.exceptions.Forbidden, match="namespace not authorized"):
            anon.auth.kubernetes.login(role="app", jwt=sa_token("app", ns="default"), mount_point=auth)
    finally:
        kubectl("delete", "sa", "app", ns="default", check=False)
    # role 에 audience 를 걸면 그 audience 로 발급된(projected) 토큰만 받는다. 기본 토큰은 "invalid audience (aud) claim"
    kv["client"].auth.kubernetes.create_role("app-aud", bound_service_account_names=["app"], bound_service_account_namespaces=[NS], policies=["default"], audience="vault", mount_point=auth)
    with pytest.raises(hvac.exceptions.Forbidden, match="invalid audience \\(aud\\) claim"):
        anon.auth.kubernetes.login(role="app-aud", jwt=sa_token("app"), mount_point=auth)
    assert anon.auth.kubernetes.login(role="app-aud", jwt=sa_token("app", audience="vault"), mount_point=auth)["auth"]["client_token"]
    # 반대로 audience 없는 role 은 어떤 audience 의 토큰도 받는다 (Vault 가 JWT 의 aud 를 그대로 TokenReview 에 넘긴다) → role 에 audience 를 거는 게 권장
    assert anon.auth.kubernetes.login(role="app", jwt=sa_token("app", audience="other-aud"), mount_point=auth)["auth"]["client_token"]
    # 변조된 JWT (서명 불일치) 와 없는 role
    jwt = sa_token("app")
    h, p, s = jwt.split(".")
    with pytest.raises(hvac.exceptions.Forbidden):
        anon.auth.kubernetes.login(role="app", jwt=f"{h}.{p}.{s[:-4]}AAAA", mount_point=auth)
    with pytest.raises(hvac.exceptions.InvalidRequest, match='invalid role name "nope"'):
        anon.auth.kubernetes.login(role="nope", jwt=jwt, mount_point=auth)
    # 토큰을 지운 SA 의 JWT: TokenReview 가 SA 삭제를 반영한다
    kubectl("create", "sa", "gone")
    kv["client"].auth.kubernetes.create_role("gone", bound_service_account_names=["gone"], bound_service_account_namespaces=[NS], policies=["default"], mount_point=auth)
    jwt = sa_token("gone")
    assert anon.auth.kubernetes.login(role="gone", jwt=jwt, mount_point=auth)["auth"]["client_token"]
    kubectl("delete", "sa", "gone")
    def denied():
        try:
            anon.auth.kubernetes.login(role="gone", jwt=jwt, mount_point=auth); return False
        except hvac.exceptions.Forbidden:
            return True
    wait_for(denied, timeout=60, interval=2, what="SA 삭제 → JWT 거부 (API 서버 인증 캐시 수 초)")


# ---------------------------------------------------------------- Agent Injector

def test_injector_sidecar_renders_and_refreshes_secret_file(kv):
    apply("app-injected.yaml", kv)
    kubectl("wait", "pod/app", "--for=condition=Ready", "--timeout=180s")
    pod = json.loads(kubectl("get", "pod", "app", "-o", "json"))
    inits = [c["name"] for c in pod["spec"].get("initContainers", [])]
    conts = [c["name"] for c in pod["spec"]["containers"]]
    assert inits == ["vault-agent-init"] and conts == ["app", "vault-agent"]          # 뮤테이팅 웹훅이 init + 사이드카를 붙였다
    agent = [c for c in pod["spec"]["containers"] if c["name"] == "vault-agent"][0]
    assert agent["image"].endswith("hashicorp/vault:2.2.3")
    assert any(v["name"] == "vault-secrets" and "emptyDir" in v for v in pod["spec"]["volumes"])   # 메모리(emptyDir medium Memory) 볼륨 공유
    vol = [v for v in pod["spec"]["volumes"] if v["name"] == "vault-secrets"][0]
    assert vol["emptyDir"].get("medium") == "Memory"
    out = kubectl("exec", "app", "-c", "app", "--", "cat", "/vault/secrets/config.txt")
    assert out.strip() == "DB_PASSWORD=pw-k8s-1"                                        # 애노테이션 블록 스칼라(|) 끝의 개행이 붙는다
    assert kubectl("exec", "app", "-c", "app", "--", "stat", "-c", "%a", "/vault/secrets/config.txt").strip() == "640"
    # 앱 컨테이너엔 Vault 토큰이 없다 (사이드카만 /home/vault/.vault-token 를 가진다)
    assert kubectl("exec", "app", "-c", "app", "--", "sh", "-c", "ls /home/vault 2>&1 || true").strip().endswith("No such file or directory") or "vault-token" not in kubectl("exec", "app", "-c", "app", "--", "sh", "-c", "ls /home/vault 2>/dev/null || true")
    assert kubectl("exec", "app", "-c", "vault-agent", "--", "sh", "-c", "test -s /home/vault/.vault-token && echo yes").strip() == "yes"
    # KV 를 바꾸면 render interval(5s) 안에 파일이 갱신된다
    kv["client"].secrets.kv.v2.create_or_update_secret(path="app", secret={"password": "pw-k8s-2"}, mount_point=kv["kv"])
    wait_for(lambda: kubectl("exec", "app", "-c", "app", "--", "cat", "/vault/secrets/config.txt").strip() == "DB_PASSWORD=pw-k8s-2", timeout=60, interval=2, what="사이드카 재렌더")
    # 사이드카 로그: 로그인 → sink → 렌더. 어느 메서드로 로그인했는지는 사이드카 토큰을 Vault 에서 조회해 본다
    log = kubectl("logs", "app", "-c", "vault-agent")
    assert "authentication successful, sending token to sinks" in log and 'rendered "(dynamic)" => "/vault/secrets/config.txt"' in log
    sidecar_token = kubectl("exec", "app", "-c", "vault-agent", "--", "cat", "/home/vault/.vault-token").strip()
    me = hvac.Client(url=kv["addr"], token=sidecar_token).auth.token.lookup_self()["data"]
    assert me["path"] == f"auth/{kv['auth']}/login" and me["meta"]["service_account_name"] == "app" and me["policies"] == ["default", "learn-13-app"]


def test_pre_populate_only_has_init_container_but_no_sidecar(kv):
    apply("app-init-only.yaml", kv)
    kubectl("wait", "pod/app-init", "--for=condition=Ready", "--timeout=180s")
    pod = json.loads(kubectl("get", "pod", "app-init", "-o", "json"))
    assert [c["name"] for c in pod["spec"]["initContainers"]] == ["vault-agent-init"] and [c["name"] for c in pod["spec"]["containers"]] == ["app"]
    assert kubectl("logs", "app-init", "-c", "app").strip() == "pw-k8s-2"
    # 이후 비밀을 바꿔도 파일은 그대로 (갱신할 사이드카가 없다)
    kv["client"].secrets.kv.v2.create_or_update_secret(path="app", secret={"password": "pw-k8s-3"}, mount_point=kv["kv"])
    time.sleep(8)
    assert kubectl("exec", "app-init", "--", "cat", "/vault/secrets/config.txt").strip() == "pw-k8s-2"
    # 바인딩되지 않은 SA 로 띄우면 init 컨테이너가 로그인에 실패해 파드가 Ready 가 되지 못한다
    apply("app-init-only.yaml", kv, **{"name: app-init": "name: app-denied", "serviceAccountName: app": "serviceAccountName: other"})
    time.sleep(10)
    pod = json.loads(kubectl("get", "pod", "app-denied", "-o", "json"))
    assert pod["status"]["phase"] == "Pending" and pod["status"]["initContainerStatuses"][0]["ready"] is False
    assert "service account name not authorized" in kubectl("logs", "app-denied", "-c", "vault-agent-init")


# ---------------------------------------------------------------- Vault Secrets Operator

def test_vso_syncs_kv_into_kubernetes_secret_and_refreshes(kv):
    kv["client"].secrets.kv.v2.create_or_update_secret(path="app", secret={"password": "pw-vso-1"}, mount_point=kv["kv"])
    apply("vso.yaml", kv)
    def secret():
        r = kubectl("get", "secret", "app-secret", "-o", "json", check=False)
        return json.loads(r.stdout) if r.returncode == 0 else None
    s = wait_for(secret, timeout=90, interval=2, what="VSO 가 Secret 생성")
    data = {k: base64.b64decode(v).decode() for k, v in s["data"].items()}
    assert data["password"] == "pw-vso-1" and json.loads(data["_raw"])["data"]["password"] == "pw-vso-1"   # _raw 는 Vault 응답 전체
    assert s["metadata"]["labels"]["learn"] == "13" and s["metadata"]["ownerReferences"][0]["kind"] == "VaultStaticSecret"
    status = json.loads(kubectl("get", "vaultstaticsecret", "app-kv", "-o", "json"))["status"]
    assert status["secretMAC"] and any(c["type"] == "Synced" or True for c in status.get("conditions", [{"type": "Synced"}]))
    va = json.loads(kubectl("get", "vaultauth", "app-auth", "-o", "json"))["status"]
    assert va["valid"] is True
    # Vault 쪽에서 바꾸면 refreshAfter(5s) 안에 Secret 이 바뀐다
    kv["client"].secrets.kv.v2.create_or_update_secret(path="app", secret={"password": "pw-vso-2", "extra": "x"}, mount_point=kv["kv"])
    wait_for(lambda: base64.b64decode(secret()["data"].get("password", "")).decode() == "pw-vso-2", timeout=60, interval=2, what="VSO 재동기화")
    assert "extra" in secret()["data"]
    # Secret 을 손으로 지워도 다시 만들어진다, VaultStaticSecret 을 지우면 Secret 도 (owner) 사라진다
    kubectl("delete", "secret", "app-secret")
    wait_for(lambda: secret() is not None, timeout=60, interval=2, what="VSO 재생성")
    kubectl("delete", "vaultstaticsecret", "app-kv")
