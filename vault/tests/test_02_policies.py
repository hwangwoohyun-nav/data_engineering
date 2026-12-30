"""02 ACL 정책: capability, glob(*/+), 최장 접두사·deny 우선, default/root, capabilities-self, 파라미터 제약, sudo."""
import hvac
import pytest

from conftest import client, raw, unique


@pytest.fixture(scope="module")
def kv(reg):
    return reg.mount("kv", prefix="02", options={"version": "2"})


@pytest.fixture(scope="module")
def kv1(reg):
    return reg.mount("kv", prefix="02v1", options={"version": "1"})


def token_client(reg, *policies, **kw):
    return client(token=reg.token(policies=list(policies), ttl="30m", **kw)["client_token"])


def caps(c, path):
    return c.sys.get_capabilities(paths=[path])["data"]["capabilities"]


# ---------------------------------------------------------------- capability 와 HTTP 동사

def test_capabilities_map_to_http_verbs(vault, reg, kv):
    pol = reg.policy(f'''
path "{kv}/data/ro"   {{ capabilities = ["read"] }}
path "{kv}/data/co"   {{ capabilities = ["create"] }}
path "{kv}/data/rw"   {{ capabilities = ["create", "update", "read", "patch"] }}
path "{kv}/data/del"  {{ capabilities = ["delete"] }}
path "{kv}/metadata/" {{ capabilities = ["list"] }}
''', prefix="02caps")
    for p in ("ro", "co", "rw", "del"):
        vault.secrets.kv.v2.create_or_update_secret(path=p, secret={"v": "0"}, mount_point=kv) if p != "co" else None
    c = token_client(reg, pol)
    # read 만: GET 은 되고 POST 는 403
    assert c.secrets.kv.v2.read_secret_version(path="ro", mount_point=kv, raise_on_deleted_version=True)["data"]["data"] == {"v": "0"}
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.create_or_update_secret(path="ro", secret={"v": "1"}, mount_point=kv)
    # create 만: 없는 키엔 쓰고, 있는 키(= update) 엔 403
    c.secrets.kv.v2.create_or_update_secret(path="co", secret={"v": "1"}, mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.create_or_update_secret(path="co", secret={"v": "2"}, mount_point=kv)
    # patch: HTTP PATCH (KV v2 JSON merge patch). update 만으론 안 된다
    c.secrets.kv.v2.patch(path="rw", secret={"extra": "x"}, mount_point=kv)
    assert c.secrets.kv.v2.read_secret_version(path="rw", mount_point=kv, raise_on_deleted_version=True)["data"]["data"] == {"v": "0", "extra": "x"}
    # delete 만: DELETE 는 되고 GET 은 403
    c.secrets.kv.v2.delete_latest_version_of_secret(path="del", mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.read_secret_version(path="del", mount_point=kv, raise_on_deleted_version=True)
    # list: LIST 동사(= GET ?list=true). read 만으론 목록을 못 본다
    keys = c.secrets.kv.v2.list_secrets(path="", mount_point=kv)["data"]["keys"]
    assert {"ro", "co", "rw", "del"} <= set(keys)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.read_secret_metadata(path="ro", mount_point=kv)       # metadata/ro 는 read 가 없다
    # 정책에 없는 경로는 403
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.read_secret_version(path="other", mount_point=kv, raise_on_deleted_version=True)


def test_update_only_cannot_patch_but_can_overwrite(vault, reg, kv):
    pol = reg.policy(f'path "{kv}/data/up" {{ capabilities = ["update"] }}', prefix="02up")
    vault.secrets.kv.v2.create_or_update_secret(path="up", secret={"v": "0"}, mount_point=kv)
    c = token_client(reg, pol)
    c.secrets.kv.v2.create_or_update_secret(path="up", secret={"v": "1"}, mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.patch(path="up", secret={"w": "1"}, mount_point=kv)


# ---------------------------------------------------------------- glob: * 와 +

def test_glob_star_is_prefix_only_at_end_and_plus_is_one_segment(vault, reg, kv):
    pol = reg.policy(f'''
path "{kv}/data/apps/*"        {{ capabilities = ["read"] }}
path "{kv}/data/teams/+/config" {{ capabilities = ["read"] }}
''', prefix="02glob")
    for p in ("apps/a", "apps/a/b/c", "apps", "teams/x/config", "teams/x/y/config", "teams/config"):
        vault.secrets.kv.v2.create_or_update_secret(path=p, secret={"p": p}, mount_point=kv)
    c = token_client(reg, pol)

    def can_read(p):
        try:
            c.secrets.kv.v2.read_secret_version(path=p, mount_point=kv, raise_on_deleted_version=True)
            return True
        except hvac.exceptions.Forbidden:
            return False

    assert can_read("apps/a") and can_read("apps/a/b/c")     # * 는 깊이 무관 접두사
    assert not can_read("apps")                               # "apps/*" 는 "apps" 자체는 아니다
    assert can_read("teams/x/config")                         # + 는 정확히 한 세그먼트
    assert not can_read("teams/x/y/config") and not can_read("teams/config")
    # 가운데 * 는 거부되지 않지만 glob 이 아니라 글자 그대로의 '*' 다
    mid = reg.policy(f'path "{kv}/data/mid/*/config" {{ capabilities = ["read"] }}', prefix="02mid")
    cm = token_client(reg, mid)
    assert caps(cm, f"{kv}/data/mid/x/config") == ["deny"]
    assert caps(cm, f"{kv}/data/mid/*/config") == ["read"]
    # capabilities-self 도 같은 답을 준다
    assert caps(c, f"{kv}/data/apps/a/b/c") == ["read"]
    assert caps(c, f"{kv}/data/apps") == ["deny"]
    assert caps(c, f"{kv}/data/teams/x/y/config") == ["deny"]


# ---------------------------------------------------------------- 우선순위: 최장 접두사 하나, deny 승리

def test_longest_prefix_wins_within_a_policy_not_merged(vault, reg, kv):
    pol = reg.policy(f'''
path "{kv}/data/*"        {{ capabilities = ["create", "read", "update", "delete", "list"] }}
path "{kv}/data/prod/*"   {{ capabilities = ["read"] }}
path "{kv}/data/prod/key" {{ capabilities = ["deny"] }}
''', prefix="02prio")
    c = token_client(reg, pol)
    assert caps(c, f"{kv}/data/dev/x") == ["create", "delete", "list", "read", "update"]
    assert caps(c, f"{kv}/data/prod/x") == ["read"]          # 더 긴 접두사 하나만 적용, 상위의 create 와 합쳐지지 않는다
    assert caps(c, f"{kv}/data/prod/key") == ["deny"]
    vault.secrets.kv.v2.create_or_update_secret(path="prod/x", secret={"v": "0"}, mount_point=kv)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v2.create_or_update_secret(path="prod/x", secret={"v": "1"}, mount_point=kv)


def test_policies_of_one_token_are_unioned_but_deny_wins(vault, reg, kv):
    p_read = reg.policy(f'path "{kv}/data/shared" {{ capabilities = ["read"] }}', prefix="02r")
    p_write = reg.policy(f'path "{kv}/data/shared" {{ capabilities = ["create", "update"] }}', prefix="02w")
    p_deny = reg.policy(f'path "{kv}/data/shared" {{ capabilities = ["deny"] }}', prefix="02d")
    vault.secrets.kv.v2.create_or_update_secret(path="shared", secret={"v": "0"}, mount_point=kv)
    # 두 정책이 같은 경로를 말하면 합집합
    c = token_client(reg, p_read, p_write)
    assert caps(c, f"{kv}/data/shared") == ["create", "read", "update"]
    c.secrets.kv.v2.create_or_update_secret(path="shared", secret={"v": "1"}, mount_point=kv)
    # deny 가 섞이면 deny
    c2 = token_client(reg, p_read, p_write, p_deny)
    assert caps(c2, f"{kv}/data/shared") == ["deny"]
    with pytest.raises(hvac.exceptions.Forbidden):
        c2.secrets.kv.v2.read_secret_version(path="shared", mount_point=kv, raise_on_deleted_version=True)
    # 정책 하나가 넓은 glob 으로 허용하고 다른 정책이 좁게 deny 하면: 경로마다 "가장 구체적인 규칙" 을 고른 뒤 합친다 → deny
    p_all = reg.policy(f'path "{kv}/data/*" {{ capabilities = ["read"] }}', prefix="02all")
    c3 = token_client(reg, p_all, p_deny)
    assert caps(c3, f"{kv}/data/shared") == ["deny"] and caps(c3, f"{kv}/data/else") == ["read"]


def test_no_policy_means_deny_and_root_is_root(vault, reg):
    c = token_client(reg, "default")
    assert caps(c, "sys/mounts") == ["deny"]
    assert caps(c, "auth/token/lookup-self") == ["read"]           # default 정책이 준 것
    assert caps(c, "cubbyhole/anything") == ["create", "delete", "list", "read", "update"]
    assert caps(vault, "sys/mounts") == ["root"]
    # 루트는 어떤 정책 질문에도 root. 실제로 존재하지 않는 경로도
    assert caps(vault, "no/such/path") == ["root"]
    # sys/capabilities (self 가 아닌 것) 로 다른 토큰의 capability 를 본다
    other = reg.token(policies=["default"], ttl="5m")
    r = vault.sys.get_capabilities(paths=["sys/mounts", "cubbyhole/x"], token=other["client_token"])["data"]
    assert r["sys/mounts"] == ["deny"] and "read" in r["cubbyhole/x"]
    r = vault.sys.get_capabilities(paths=["sys/mounts"], accessor=other["accessor"])["data"]
    assert r["capabilities"] == ["deny"]


# ---------------------------------------------------------------- 파라미터 제약

def test_allowed_denied_required_parameters(vault, reg, kv1):
    pol = reg.policy(f'''
path "{kv1}/strict" {{
  capabilities = ["create", "update", "read"]
  allowed_parameters  = {{ "user" = [], "env" = ["dev", "stage"] }}
  required_parameters = ["user"]
}}
path "{kv1}/loose" {{
  capabilities = ["create", "update", "read"]
  denied_parameters = {{ "password" = [] }}
}}
path "{kv1}/both" {{
  capabilities = ["create", "update"]
  allowed_parameters = {{ "*" = [] }}
  denied_parameters  = {{ "token" = [] }}
}}
''', prefix="02params")
    c = token_client(reg, pol)
    ok = lambda path, **data: raw("POST", f"{kv1}/{path}", token=c.token, json=data).status_code  # noqa: E731
    assert ok("strict", user="app") == 204                       # 허용 키, 값 제한 없음([])
    assert ok("strict", user="app", env="dev") == 204
    assert ok("strict", user="app", env="prod") == 403            # 값이 목록 밖
    assert ok("strict", user="app", color="red") == 403           # allowed 에 없는 키
    assert ok("strict", env="dev") == 403                         # required 빠짐
    assert ok("loose", user="x", note="y") == 204
    assert ok("loose", user="x", password="p") == 403             # denied
    assert ok("both", anything="x") == 204 and ok("both", token="t") == 403    # denied 가 allowed(*) 보다 우선
    # required_parameters 는 읽기(GET, 파라미터 없음) 에도 적용된다 → strict 는 read capability 가 있어도 403 (!)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.kv.v1.read_secret(path="strict", mount_point=kv1)
    assert c.secrets.kv.v1.read_secret(path="loose", mount_point=kv1)["data"]["user"] == "x"   # allowed/denied 만 있으면 읽기는 그대로


# ---------------------------------------------------------------- sudo

def test_sudo_paths_need_sudo_capability(vault, reg):
    plain = reg.policy('''
path "sys/audit"        { capabilities = ["read"] }
path "sys/audit/*"      { capabilities = ["create", "update", "delete"] }
path "auth/token/create-orphan" { capabilities = ["update"] }
path "sys/seal"         { capabilities = ["update"] }
''', prefix="02nosudo")
    c = token_client(reg, plain)
    for method, path in (("GET", "sys/audit"), ("PUT", "sys/audit/learn-x"), ("PUT", "sys/seal")):
        r = raw(method, path, token=c.token, json={"type": "file", "options": {"file_path": "/dev/null"}} if "audit/" in path else None)
        assert r.status_code == 403, (path, r.status_code, r.text)
    # auth/token/create-orphan 은 (문서의 sudo 목록과 달리) 경로에 update 만 있으면 된다. create 의 no_parent 는 sudo 가 필요했다(01장)
    r = raw("POST", "auth/token/create-orphan", token=c.token, json={"ttl": "1m"})
    assert r.status_code == 200 and r.json()["auth"]["orphan"] is True
    vault.auth.token.revoke_accessor(r.json()["auth"]["accessor"])
    # sudo 를 주면 통과 (sys/audit 읽기)
    sudo = reg.policy('path "sys/audit" { capabilities = ["read", "sudo"] }', prefix="02sudo")
    c2 = token_client(reg, sudo)
    assert raw("GET", "sys/audit", token=c2.token).status_code == 200
    assert caps(c2, "sys/audit") == ["read", "sudo"]


# ---------------------------------------------------------------- root/default 정책, 문법, 저장 API

def test_root_and_default_policies_are_special(vault):
    names = vault.sys.list_policies()["data"]["policies"]
    assert {"root", "default"} <= set(names)
    # root 정책은 읽으면 내용이 없고 수정/삭제 불가
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot update \"root\" policy|cannot update root"):
        vault.sys.create_or_update_policy(name="root", policy='path "x" { capabilities = ["read"] }')
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot delete \"root\" policy|cannot delete root"):
        vault.sys.delete_policy(name="root")
    # default 는 삭제 불가 (수정은 가능하지만 여기선 건드리지 않는다)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot delete default policy"):
        vault.sys.delete_policy(name="default")
    assert 'path "auth/token/lookup-self"' in vault.sys.read_policy("default")["data"]["rules"]


def test_policy_syntax_errors_and_storage_api(vault, reg):
    with pytest.raises(hvac.exceptions.InvalidRequest, match="failed to parse policy"):
        vault.sys.create_or_update_policy(name=unique("bad"), policy='path "x" { capabilities = ["read"] ')
    with pytest.raises(hvac.exceptions.InvalidRequest, match="invalid capability"):
        vault.sys.create_or_update_policy(name=unique("bad"), policy='path "x" { capabilities = ["write"] }')
    # 이름은 소문자로 저장된다. sys/policies/acl 과 옛 sys/policy 는 같은 것을 본다
    name = unique("Case")
    vault.sys.create_or_update_acl_policy(name=name, policy='path "x" { capabilities = ["read"] }')
    reg.add(lambda: vault.sys.delete_acl_policy(name=name.lower()))
    assert name.lower() in vault.sys.list_acl_policies()["data"]["keys"] and name not in vault.sys.list_acl_policies()["data"]["keys"]
    assert vault.sys.read_policy(name.lower())["data"]["rules"] == vault.sys.read_acl_policy(name.lower())["data"]["policy"]
    # JSON 으로도 쓸 수 있다
    jname = unique("json")
    vault.sys.create_or_update_acl_policy(name=jname, policy={"path": {"x/*": {"capabilities": ["read", "list"]}}})
    reg.add(lambda: vault.sys.delete_acl_policy(name=jname))
    c = token_client(reg, jname)
    assert caps(c, "x/y") == ["list", "read"]
