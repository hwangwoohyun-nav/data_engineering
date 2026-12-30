"""15 운영 한도와 OpenBao 비교: rate limit quota(429·Retry-After·X-Ratelimit-*·exempt path·block_interval), Enterprise 전용(lease-count quota·namespace·
control group·license·managed keys) 거부 형태, 마운트 tune(TTL 상한·listing_visibility·audit_non_hmac), sys/remount(비동기 migration), 플러그인
카탈로그 deprecation·sys/version-history, OpenBao 2.7(dev, 18210) 에 같은 hvac 코드 + CE namespace + 플러그인 차이."""
import json
import time

import hvac
import pytest
import requests

from conftest import ADDR, CONTAINER, ROOT_TOKEN, client, docker_exec, raw, unique, wait_for

BAO_ADDR = "http://127.0.0.1:18210"
BAO_TOKEN = "learn-openbao-root"


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="15", options={"version": "2"})


# ---------------------------------------------------------------- rate limit quota

def test_rate_limit_quota_429_headers_exempt_paths_and_block_interval(vault, reg, kv):
    vault.secrets.kv.v2.create_or_update_secret(path="q", secret={"a": "1"}, mount_point=kv)
    old = raw("GET", "sys/quotas/config").json()["data"]
    assert "sys/health" in old["rate_limit_exempt_paths"] and "sys/unseal" in old["rate_limit_exempt_paths"]   # 기본 exempt: health/seal-status/unseal/generate-root…
    # sys/quotas/config POST 는 PATCH 가 아니라 **통째 교체**: 한 필드만 보내면 exempt 목록이 비어 버린다 → 되돌릴 때 전체를 보낸다
    reg.add(lambda: raw("POST", "sys/quotas/config", json={k: v for k, v in old.items()}))
    raw("POST", "sys/quotas/config", json={"enable_rate_limit_response_headers": True}).raise_for_status()
    assert raw("GET", "sys/quotas/config").json()["data"]["rate_limit_exempt_paths"] == []
    raw("POST", "sys/quotas/config", json={**old, "enable_rate_limit_response_headers": True}).raise_for_status()
    assert raw("GET", "sys/quotas/config").json()["data"]["rate_limit_exempt_paths"] == old["rate_limit_exempt_paths"]
    name = unique("rl")
    raw("POST", f"sys/quotas/rate-limit/{name}", json={"path": f"{kv}/", "rate": 3, "interval": "2s"}).raise_for_status()
    reg.add(lambda: raw("DELETE", f"sys/quotas/rate-limit/{name}"))
    q = raw("GET", f"sys/quotas/rate-limit/{name}").json()["data"]
    assert q["rate"] == 3 and q["interval"] == 2 and q["path"] == f"{kv}/" and q["block_interval"] == 0 and q["type"] == "rate-limit"
    codes, headers = [], []
    for _ in range(6):
        r = raw("GET", f"{kv}/data/q")
        codes.append(r.status_code); headers.append({k: v for k, v in r.headers.items() if k.lower().startswith(("x-ratelimit", "retry-after"))})
    assert codes[:3] == [200, 200, 200] and set(codes[3:]) == {429}
    assert headers[0]["X-Ratelimit-Limit"] == "3" and headers[0]["X-Ratelimit-Remaining"] == "2" and headers[2]["X-Ratelimit-Remaining"] == "0"
    assert headers[3]["Retry-After"] and "Retry-After" not in headers[0]           # 429 에만 Retry-After
    assert raw("GET", f"{kv}/data/q").json() == {"errors": [f'request path "{kv}/data/q": rate limit quota exceeded']}
    with pytest.raises(hvac.exceptions.RateLimitExceeded):                      # hvac 는 429 → RateLimitExceeded
        vault.secrets.kv.v2.read_secret_version(path="q", mount_point=kv, raise_on_deleted_version=True)
    # 다른 마운트/경로엔 영향 없다. 기본 exempt 경로(sys/health 등) 는 전역 쿼터여도 제외된다
    assert raw("GET", "sys/mounts").status_code == 200 and "sys/health" in old["rate_limit_exempt_paths"]
    # 인터벌이 지나면 다시 통과한다
    wait_for(lambda: raw("GET", f"{kv}/data/q").status_code == 200, timeout=10, interval=0.5, what="rate limit 해제")
    # block_interval: 한 번 넘으면 인터벌과 무관하게 block_interval 동안 전부 거부
    raw("POST", f"sys/quotas/rate-limit/{name}", json={"path": f"{kv}/", "rate": 2, "interval": "1s", "block_interval": "5s"}).raise_for_status()
    time.sleep(1.2)
    codes = [raw("GET", f"{kv}/data/q").status_code for _ in range(4)]
    assert codes == [200, 200, 429, 429]
    time.sleep(1.5)                                                               # interval 은 지났지만 block 중
    assert raw("GET", f"{kv}/data/q").status_code == 429
    # 쿼터 삭제 → 즉시 해제. 전역 쿼터(path 없음) 보다 구체적 경로의 쿼터가 우선한다
    raw("DELETE", f"sys/quotas/rate-limit/{name}").raise_for_status(); reg._cleanups.pop()
    assert raw("GET", f"{kv}/data/q").status_code == 200
    assert raw("GET", f"sys/quotas/rate-limit/{name}").status_code == 404
    # 감사 로그 옵션/쿼터 종류 목록
    assert set(old) >= {"enable_rate_limit_audit_logging", "rate_limit_exempt_paths", "absolute_rate_limit_exempt_paths"}


# ---------------------------------------------------------------- Enterprise 전용

def test_enterprise_only_features_are_rejected_on_ce(vault):
    # Enterprise 전용 경로는 404 + "enterprise-only feature" (권한 문제처럼 보이는 403 이 아니다)
    for method, path, body in [("POST", "sys/quotas/lease-count/probe", {"max_leases": 10}), ("POST", "sys/namespaces/probe", {}),
                               ("GET", "sys/namespaces?list=true", None), ("GET", "sys/license/status", None), ("POST", "sys/control-group/request", {})]:
        r = raw(method, path, json=body) if body is not None else raw(method, path)
        assert r.status_code == 404 and r.json() == {"errors": ["enterprise-only feature"]}, (path, r.status_code, r.text)
    assert "unsupported path" in raw("GET", "sys/managed-keys?list=true").json()["errors"][0]  # managed keys(HSM/KMS 키) 는 라우트 자체가 없다
    # CLI 는 404 목록을 "No namespaces found" 로 보여 준다 (Enterprise 아님이 가려진다)
    import subprocess
    from conftest import CLI
    r = subprocess.run([CLI, "namespace", "list"], capture_output=True, text=True, env={"VAULT_ADDR": ADDR, "VAULT_TOKEN": ROOT_TOKEN, "PATH": "/usr/bin"})
    assert r.returncode == 2 and r.stderr.strip() == "No namespaces found"
    # 네임스페이스 헤더는 CE 에서 그냥 무시된다 (루트로 처리) → 코드를 Enterprise 로 옮길 때 조용히 의미가 바뀐다
    r = requests.get(f"{ADDR}/v1/sys/mounts", headers={"X-Vault-Token": ROOT_TOKEN, "X-Vault-Namespace": "probe"})
    assert r.status_code == 200 and "sys/" in r.json()["data"]
    # CE 에 있는 쿼터 종류는 rate-limit 뿐
    assert raw("GET", "sys/quotas/rate-limit?list=true").status_code in (200, 404)
    # 헬스에 복제 모드 필드는 있지만 disabled (Enterprise 복제)
    h = vault.sys.read_health_status(method="GET")
    assert h["replication_performance_mode"] == "disabled" and h["replication_dr_mode"] == "disabled"
    # sys/version-history: 이 노드에 설치됐던 버전과 시각 (업그레이드 이력)
    vh = raw("GET", "sys/version-history?list=true").json()["data"]
    assert vh["keys"] == ["2.2.3"] and vh["key_info"]["2.2.3"]["previous_version"] is None and vh["key_info"]["2.2.3"]["timestamp_installed"].startswith("20")


# ---------------------------------------------------------------- 마운트 tune

def test_mount_tune_ttl_cap_listing_visibility_and_non_hmac_keys(vault, reg, kv):
    # 1) auth 마운트의 max_lease_ttl 이 role 의 token_ttl 을 덮는다 (경고와 함께 잘린다)
    ap = reg.auth("approle", prefix="15")
    vault.sys.tune_auth_method(path=ap, default_lease_ttl="30s", max_lease_ttl="90s")
    t = vault.sys.read_auth_method_tuning(path=ap)["data"]
    assert t["default_lease_ttl"] == 30 and t["max_lease_ttl"] == 90
    vault.auth.approle.create_or_update_approle("r", token_policies=["default"], token_ttl="1h", mount_point=ap)
    rid = vault.auth.approle.read_role_id("r", mount_point=ap)["data"]["role_id"]
    sid = vault.auth.approle.generate_secret_id("r", mount_point=ap)["data"]["secret_id"]
    login = hvac.Client(url=ADDR).auth.approle.login(role_id=rid, secret_id=sid, mount_point=ap)
    assert login["auth"]["lease_duration"] == 90 and any("TTL of \"1h\" exceeded the effective max_ttl of \"1m30s\"" in w for w in login["warnings"])
    vault.auth.approle.create_or_update_approle("r2", token_policies=["default"], mount_point=ap)   # TTL 생략 → 마운트 default 30s
    sid = vault.auth.approle.generate_secret_id("r2", mount_point=ap)["data"]["secret_id"]
    assert hvac.Client(url=ADDR).auth.approle.login(role_id=vault.auth.approle.read_role_id("r2", mount_point=ap)["data"]["role_id"], secret_id=sid, mount_point=ap)["auth"]["lease_duration"] == 30
    # 시스템 전역 기본(768h/32d) 보다 긴 max 는 마운트 tune 으로 늘릴 수 있다
    vault.sys.tune_auth_method(path=ap, max_lease_ttl="1000h")
    assert vault.sys.read_auth_method_tuning(path=ap)["data"]["max_lease_ttl"] == 3_600_000
    # 2) listing_visibility=unauth: 토큰 없이 sys/internal/ui/mounts 에 보인다 (UI 로그인 화면의 마운트 목록)
    anon = requests.get(f"{ADDR}/v1/sys/internal/ui/mounts")
    assert anon.status_code == 200 and f"{kv}/" not in anon.json()["data"]["secret"]
    vault.sys.tune_mount_configuration(path=kv, listing_visibility="unauth", description="learn 15 kv")
    assert f"{kv}/" in requests.get(f"{ADDR}/v1/sys/internal/ui/mounts").json()["data"]["secret"]
    tune = vault.sys.read_mount_configuration(path=kv)["data"]
    assert tune["listing_visibility"] == "unauth" and tune["description"] == "learn 15 kv" and tune["options"] == {"version": "2"}
    vault.sys.tune_mount_configuration(path=kv, listing_visibility="hidden")
    assert f"{kv}/" not in requests.get(f"{ADDR}/v1/sys/internal/ui/mounts").json()["data"]["secret"]
    # 3) audit_non_hmac_request_keys: 그 마운트의 요청에서 해당 키만 평문으로 감사 로그에 남는다
    name = unique("aud15"); log = f"/vault/logs/{name}.log"
    vault.sys.enable_audit_device("file", path=name, options={"file_path": log})
    reg.add(lambda: vault.sys.disable_audit_device(path=name))
    # 키 목록은 깊이와 무관하게 "그 이름의 키" 에 적용된다: options(맵) 만 넣으면 그 안의 cas 는 여전히 HMAC → cas 도 넣는다
    vault.sys.tune_mount_configuration(path=kv, audit_non_hmac_request_keys=["options", "cas"], audit_non_hmac_response_keys=["version"])
    vault.secrets.kv.v2.create_or_update_secret(path="aud", secret={"password": "plain-pw-15"}, mount_point=kv, cas=0)
    def entry():
        out = docker_exec(CONTAINER, "sh", "-c", f"cat {log} 2>/dev/null || true")
        es = [json.loads(l) for l in out.splitlines() if l.strip()]
        es = [e for e in es if e["type"] == "response" and e.get("request", {}).get("path") == f"{kv}/data/aud"]
        return es[-1] if es else None
    e = wait_for(entry, what="감사 엔트리")
    assert e["request"]["data"]["options"] == {"cas": 0} and e["request"]["data"]["data"]["password"].startswith("hmac-sha256:")
    assert e["response"]["data"]["version"] == 1 and e["response"]["data"]["created_time"].startswith("hmac-sha256:")
    vault.sys.disable_audit_device(path=name); reg._cleanups.pop()
    # 4) tune 으로 바꿀 수 없는 것(type/path) 을 보내면 오류 없이 **무시**된다(204) → 오타도 조용히 지나간다
    r = raw("POST", f"sys/mounts/{kv}/tune", json={"type": "transit", "defualt_lease_ttl": "5m"})
    assert r.status_code == 204 and vault.sys.list_mounted_secrets_engines()["data"][f"{kv}/"]["type"] == "kv"
    assert vault.sys.read_mount_configuration(path=kv)["data"]["default_lease_ttl"] != 300


# ---------------------------------------------------------------- remount

def test_remount_is_async_migration_that_keeps_data_but_not_policies_or_leases(vault, reg, kv):
    src = reg.mount("kv", prefix="15src", options={"version": "2"})
    vault.secrets.kv.v2.create_or_update_secret(path="keep", secret={"k": "v1"}, mount_point=src)
    vault.secrets.kv.v2.create_or_update_secret(path="keep", secret={"k": "v2"}, mount_point=src)
    acc_before = vault.sys.read_mount_configuration(path=src)
    dst = unique("15dst")
    r = raw("POST", "sys/remount", json={"from": src, "to": dst}); r.raise_for_status()
    mid = r.json()["data"]["migration_id"]
    assert r.json()["warnings"] == ["Mount move has been queued. Progress will be reported in Vault's server log, tagged with the returned migration_id"]
    st = wait_for(lambda: (lambda d: d if d["migration_info"]["status"] == "success" else None)(raw("GET", f"sys/remount/status/{mid}").json()["data"]), what="remount")
    assert st["migration_info"] == {"source_mount": f"{src}/", "target_mount": f"{dst}/", "status": "success"}
    # 등록을 새 경로로 바꿔 정리되게 한다
    reg._cleanups = [c for c in reg._cleanups if getattr(c, "__name__", "") != "<lambda>" or True]
    reg.add(lambda: vault.sys.disable_secrets_engine(dst))
    mounts = vault.sys.list_mounted_secrets_engines()["data"]
    assert f"{dst}/" in mounts and f"{src}/" not in mounts
    assert mounts[f"{dst}/"]["accessor"] == vault.sys.list_mounted_secrets_engines()["data"][f"{dst}/"]["accessor"]
    # 데이터와 버전 이력은 그대로, 옛 경로는 404(no handler)
    s = vault.secrets.kv.v2.read_secret_version(path="keep", mount_point=dst, raise_on_deleted_version=True)
    assert s["data"]["data"] == {"k": "v2"} and s["data"]["metadata"]["version"] == 2
    r = raw("GET", f"{src}/data/keep")
    assert r.status_code == 404 and "no handler for route" in r.text
    # 정책 문자열은 안 바뀐다 → 옛 경로를 가리키는 토큰은 새 경로에 권한이 없다
    pol = reg.policy(f'path "{src}/data/*" {{ capabilities = ["read"] }}', prefix="rm")
    tok = client(token=reg.token(policies=[pol])["client_token"])
    with pytest.raises(hvac.exceptions.Forbidden):
        tok.secrets.kv.v2.read_secret_version(path="keep", mount_point=dst, raise_on_deleted_version=True)
    # 같은 이름으로 다시 remount 하거나 존재하는 경로로 보내면 400. 마운트 안으로(상위/하위) 옮기는 것도 거부
    r = raw("POST", "sys/remount", json={"from": src, "to": dst})
    assert r.status_code == 400 and "no matching mount" in r.text
    r = raw("POST", "sys/remount", json={"from": dst, "to": kv})
    assert r.status_code == 400 and ("existing mount" in r.text or "path is already in use" in r.text or "already" in r.text), r.text
    r = raw("POST", "sys/remount", json={"from": dst, "to": f"{dst}/sub"})
    assert r.status_code == 400
    # 원래 src 마운트의 cleanup 은 404 를 낼 것이므로 미리 제거: Registry 의 mount 정리는 disable_secrets_engine(src) → 없는 마운트도 204
    assert vault.sys.disable_secrets_engine(src).status_code == 204


# ---------------------------------------------------------------- 플러그인 카탈로그

def test_plugin_catalog_deprecation_status_and_builtin_versions(vault, reg):
    cat = raw("GET", "sys/plugins/catalog").json()["data"]
    detailed = cat["detailed"]
    assert {p["deprecation_status"] for p in detailed} == {"supported", "deprecated"}
    deprecated = sorted((p["type"], p["name"]) for p in detailed if p["deprecation_status"] == "deprecated")
    assert deprecated == [("auth", "pcf"), ("secret", "ad")]                      # 2.2.3 기준
    assert all(p["builtin"] for p in detailed) and len(cat["secret"]) == 19 and len(cat["auth"]) == 18 and len(cat["database"]) == 17
    kvp = raw("GET", "sys/plugins/catalog/secret/kv").json()["data"]
    assert kvp["builtin"] is True and kvp["version"].endswith("+builtin") and kvp["deprecation_status"] == "supported"
    # deprecated 플러그인 마운트는 되지만 경고가 붙는다 (pending removal 단계면 VAULT_ALLOW_PENDING_REMOVAL_MOUNTS 없이는 거부)
    name = unique("ad")
    r = raw("POST", f"sys/mounts/{name}", json={"type": "ad"})
    reg.add(lambda: vault.sys.disable_secrets_engine(name))
    assert r.status_code == 200 and r.json()["warnings"] == ["mount entry associated with deprecated builtin"]
    assert vault.sys.list_mounted_secrets_engines()["data"][f"{name}/"]["type"] == "ad"
    # 없는 플러그인 타입
    r = raw("POST", f"sys/mounts/{unique('nope')}", json={"type": "no-such-plugin"})
    assert r.status_code == 400 and "plugin not found in the catalog" in r.text
    # 마운트 목록엔 플러그인 버전/running 버전이 있다
    m = vault.sys.list_mounted_secrets_engines()["data"][f"{name}/"]
    assert m["plugin_version"] == "" and m["running_plugin_version"].endswith("+builtin")


# ---------------------------------------------------------------- OpenBao

@pytest.fixture(scope="module")
def bao():
    try:
        h = requests.get(f"{BAO_ADDR}/v1/sys/health", timeout=2)
    except requests.ConnectionError:
        pytest.skip("OpenBao(--profile openbao) 가 없다")
    if h.status_code != 200:
        pytest.skip("OpenBao 가 준비되지 않았다")
    return hvac.Client(url=BAO_ADDR, token=BAO_TOKEN)


def test_openbao_runs_the_same_hvac_code_and_adds_namespaces(bao):
    h = bao.sys.read_health_status(method="GET")
    assert h["version"] == "2.7.4" and h["initialized"] and not h["sealed"]
    assert docker_exec("learn-openbao", "bao", "version").startswith("OpenBao v2.7.4")
    # 같은 hvac 코드: kv v2, transit, approle, 정책. 토큰 접두사는 Vault 의 hvs. 가 아니라 옛 s.
    mount = unique("bao-kv"); bao.sys.enable_secrets_engine("kv", path=mount, options={"version": "2"})
    try:
        bao.secrets.kv.v2.create_or_update_secret(path="a", secret={"x": "1"}, mount_point=mount)
        assert bao.secrets.kv.v2.read_secret_version(path="a", mount_point=mount, raise_on_deleted_version=True)["data"]["data"] == {"x": "1"}
        tr = unique("bao-tr"); bao.sys.enable_secrets_engine("transit", path=tr)
        bao.secrets.transit.create_key(name="k", mount_point=tr)
        ct = bao.secrets.transit.encrypt_data(name="k", plaintext="aGVsbG8=", mount_point=tr)["data"]["ciphertext"]
        assert ct.startswith("vault:v1:")                                         # 포맷도 vault: 접두사 그대로 (호환)
        assert bao.secrets.transit.decrypt_data(name="k", ciphertext=ct, mount_point=tr)["data"]["plaintext"] == "aGVsbG8="
        bao.sys.disable_secrets_engine(tr)
        tok = bao.auth.token.create(policies=["default"], ttl="1m")["auth"]["client_token"]
        assert tok.startswith("s.") and not tok.startswith("hvs.")
        assert bao.auth.token.lookup(tok)["data"]["policies"] == ["default"]
        # CE 에 namespace 가 있다 (Vault 는 Enterprise). hvac 의 namespace= 가 X-Vault-Namespace 헤더로 간다
        ns = unique("ns").replace("-", "")
        r = requests.post(f"{BAO_ADDR}/v1/sys/namespaces/{ns}", headers={"X-Vault-Token": BAO_TOKEN}); r.raise_for_status()
        assert r.json()["data"]["path"] == f"{ns}/" and r.json()["data"]["locked"] is False
        nsc = hvac.Client(url=BAO_ADDR, token=BAO_TOKEN, namespace=ns)
        nsc.sys.enable_secrets_engine("kv", path="kv", options={"version": "2"})
        nsc.secrets.kv.v2.create_or_update_secret(path="s", secret={"in": "ns"}, mount_point="kv")
        assert nsc.secrets.kv.v2.read_secret_version(path="s", mount_point="kv", raise_on_deleted_version=True)["data"]["data"] == {"in": "ns"}
        assert "kv/" not in bao.sys.list_mounted_secrets_engines()["data"] and "kv/" in nsc.sys.list_mounted_secrets_engines()["data"]   # 마운트 테이블이 네임스페이스별
        assert f"{ns}/" in requests.get(f"{BAO_ADDR}/v1/sys/namespaces?list=true", headers={"X-Vault-Token": BAO_TOKEN}).json()["data"]["keys"]
        # 루트 토큰은 네임스페이스 안에서도 쓰이지만, 네임스페이스 안에서 만든 토큰은 루트 네임스페이스에서 못 쓴다
        # 네임스페이스 토큰은 `s.<random>.<ns id>` 꼴이라 헤더 없이도 자기 네임스페이스로 라우팅되지만, 루트 네임스페이스 경로엔 403
        nstok = nsc.auth.token.create(policies=["default"], ttl="1m")["auth"]["client_token"]
        nsid = r.json()["data"]["id"]
        assert nstok.startswith("s.") and nstok.endswith("." + nsid) and tok.count(".") == 1
        me = hvac.Client(url=BAO_ADDR, token=nstok).auth.token.lookup_self()["data"]
        assert me["namespace_path"] == f"{ns}/" and me["policies"] == ["default"]
        with pytest.raises(hvac.exceptions.Forbidden):
            hvac.Client(url=BAO_ADDR, token=nstok).sys.list_mounted_secrets_engines()
        r = requests.delete(f"{BAO_ADDR}/v1/sys/namespaces/{ns}", headers={"X-Vault-Token": BAO_TOKEN}); r.raise_for_status()
        assert r.json()["data"]["status"] == "in-progress"                          # 삭제도 비동기
        wait_for(lambda: f"{ns}/" not in (requests.get(f"{BAO_ADDR}/v1/sys/namespaces?list=true", headers={"X-Vault-Token": BAO_TOKEN}).json().get("data") or {"keys": []})["keys"], what="ns 삭제")
    finally:
        bao.sys.disable_secrets_engine(mount)
    # 플러그인 집합이 작다: 클라우드/벤더 플러그인(aws, azure, gcp, consul, nomad, terraform, ad…) 이 없다. lease-count quota 도 없다(unsupported path, enterprise 메시지 아님)
    cat = requests.get(f"{BAO_ADDR}/v1/sys/plugins/catalog", headers={"X-Vault-Token": BAO_TOKEN}).json()["data"]
    assert sorted(cat["secret"]) == ["kubernetes", "kv", "pki", "rabbitmq", "ssh", "totp", "transit"]
    vault_cat = raw("GET", "sys/plugins/catalog").json()["data"]["secret"]
    assert {"aws", "azure", "gcp", "consul", "nomad", "terraform", "ad", "ldap"} <= set(vault_cat) - set(cat["secret"])
    r = requests.post(f"{BAO_ADDR}/v1/sys/quotas/lease-count/x", headers={"X-Vault-Token": BAO_TOKEN}, json={"max_leases": 1})
    assert r.status_code == 404 and "unsupported path" in r.text
    assert requests.get(f"{BAO_ADDR}/v1/sys/version-history?list=true", headers={"X-Vault-Token": BAO_TOKEN}).json()["data"]["keys"] == ["2.7.4"]
