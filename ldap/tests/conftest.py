"""docker-compose.yml 로 띄운 로컬 OpenLDAP(127.0.0.1:13890) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`docker compose up -d --build --wait` 안내).
- 다른 서버는 LEARN_LDAP_HOST/PORT 로 지정한다 (실제 운영 디렉터리에 절대 돌리지 않는다: 테스트가 cn=config 를 바꾸고 엔트리를 지운다).
- 비밀번호는 `.env`(없으면 .env.example 의 기본값) 에서 읽는다.
- 쓰기 실험은 모듈마다 `ou=learn-NN-<uuid8>,dc=learn,dc=local` 아래에서만 하고 끝나면 서브트리를 지운다 (`ou` 픽스처).
  시드 엔트리(ou=people/groups/services) 는 읽기와 bind 에만 쓴다. 한 모듈 안의 테스트는 상태를 공유한다.
- `admin` 은 디렉터리 rootdn, `config` 는 cn=config rootdn 으로 bind 한 세션 Connection. 사용자로 bind 하려면 `bind(dn, pw)`.
- ldap3 는 raise_exceptions=False 가 기본이라 실패가 반환값 False + `conn.result` 로 온다. 결과 코드를 보는 테스트는 그 dict 를 쓴다.
"""
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import pytest
from ldap3 import ALL, LEVEL, RESTARTABLE, SUBTREE, Connection, Server
from ldap3 import BASE as BASE_SCOPE
from ldap3.core.exceptions import LDAPException

ROOT = Path(__file__).resolve().parent.parent


def _load_env():
    env = {}
    for name in (".env", ".env.example"):
        p = ROOT / name
        if not p.exists():
            continue
        for line in p.read_text().splitlines():
            line = line.split(" #")[0].strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env.setdefault(k.strip(), v.strip())
    return env


ENV = _load_env()
HOST = os.environ.get("LEARN_LDAP_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_LDAP_PORT", "13890"))
LDAPS_PORT = int(os.environ.get("LEARN_LDAPS_PORT", "13896"))
CONTAINER = os.environ.get("LEARN_LDAP_CONTAINER", "learn-ldap")
BASE = "dc=learn,dc=local"
PEOPLE = f"ou=people,{BASE}"
GROUPS = f"ou=groups,{BASE}"
SERVICES = f"ou=services,{BASE}"
ADMIN_DN = f"cn=admin,{BASE}"
CONFIG_DN = "cn=admin,cn=config"
ADMIN_PW = os.environ.get("LEARN_LDAP_ADMIN_PASSWORD", ENV.get("LEARN_LDAP_ADMIN_PASSWORD", "learn-ldap-pw0"))
USER_PW = os.environ.get("LEARN_LDAP_USER_PASSWORD", ENV.get("LEARN_LDAP_USER_PASSWORD", "learn-user-pw0"))


def user_dn(uid):
    return f"uid={uid},{PEOPLE}"


def unique(prefix="x"):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def server(host=HOST, port=PORT, **kw):
    return Server(host, port=port, get_info=ALL, connect_timeout=5, **kw)


def bind(user=None, password=None, host=HOST, port=PORT, srv=None, **kw):
    """bind 한 Connection. user=None 이면 anonymous. 실패하면 LDAPBindError 대신 result 를 담은 AssertionError."""
    conn = Connection(srv or server(host, port), user=user, password=password, auto_bind=False, **kw)
    if not conn.bind():
        raise AssertionError(f"bind 실패 {user}: {conn.result}")
    return conn


def try_bind(user, password, host=HOST, port=PORT, **kw):
    """bind 결과 (성공 여부, result dict). 실패해도 예외를 내지 않는다."""
    conn = Connection(server(host, port), user=user, password=password, auto_bind=False, **kw)
    ok = conn.bind()
    result = dict(conn.result)
    if ok:
        result["whoami"] = conn.extend.standard.who_am_i()
    conn.unbind()
    return ok, result


def attrs(entry_or_conn, index=0):
    """Entry(또는 conn.entries[index]) 의 속성을 {이름: [값...]} 으로."""
    entry = entry_or_conn.entries[index] if isinstance(entry_or_conn, Connection) else entry_or_conn
    return {k: list(v) for k, v in entry.entry_attributes_as_dict.items()}


def search(conn, base, flt="(objectClass=*)", scope=SUBTREE, attributes=("*",), **kw):
    """검색해서 [(dn, {attr: [values]}), ...] 로 돌려준다. 실패하면 AssertionError."""
    # ldap3 의 search() 반환값은 "엔트리가 하나라도 왔는가" 다 (0건이면 success 여도 False, sizeLimitExceeded 여도 True). 결과 코드로 판단한다
    conn.search(base, flt, search_scope=scope, attributes=list(attributes), **kw)
    if conn.result["description"] not in ("success", "sizeLimitExceeded"):
        raise AssertionError(f"search 실패 {base} {flt}: {conn.result}")
    return [(e.entry_dn, attrs(e)) for e in conn.entries]


def monitor(conn, dn):
    """cn=Monitor 엔트리의 속성. monitor 스키마는 cn=Subschema 에 없어 ldap3 가 속성 이름 지정을 거부하고,
    monitorCounter 같은 값은 운영 속성이라 "*" 만으론 안 온다 → "*" 와 "+" 로 읽는다."""
    rows = search(conn, dn, scope=BASE_SCOPE, attributes=["*", "+"])
    return rows[0][1]


def delete_subtree(conn, base):
    """base 아래 엔트리를 깊은 것부터 지우고 base 도 지운다 (있을 때만)."""
    if not conn.search(base, "(objectClass=*)", search_scope=SUBTREE, attributes=[]):
        return
    # parse_dn 은 서버가 돌려준 DN 의 가운데 '#' 을 거부하므로 이스케이프되지 않은 쉼표 수로 깊이를 잰다
    dns = sorted((e.entry_dn for e in conn.entries), key=lambda d: -len(re.split(r"(?<!\\),", d)))
    for dn in dns:
        conn.delete(dn)


def wait_for(pred, timeout=30, interval=0.2, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = pred()
        except Exception as e:  # noqa: BLE001 - 서버를 죽였다 살리는 동안
            last = e
        else:
            if last:
                return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def docker_exec(*cmd, container=CONTAINER, check=True, input=None):
    """컨테이너 안에서 명령을 돌리고 stdout 을 돌려준다 (ldapsearch/slapcat 같은 CLI 용)."""
    r = subprocess.run(["docker", "exec", "-i", container, *cmd], capture_output=True, text=True, input=input)
    if check and r.returncode != 0:
        raise AssertionError(f"docker exec {cmd} 실패 rc={r.returncode}\n{r.stdout}\n{r.stderr}")
    return r.stdout


def docker_logs(since="30s", container=CONTAINER):
    r = subprocess.run(["docker", "logs", "--since", since, container], capture_output=True, text=True)
    return r.stdout + r.stderr


def _skip_unless_server(host, port, hint):
    try:
        conn = Connection(Server(host, port=port, connect_timeout=2), auto_bind=True)
        conn.unbind()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"OpenLDAP {host}:{port} 에 접근할 수 없음 ({type(e).__name__}: {e}). ldap/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def ldap_server():
    _skip_unless_server(HOST, PORT, "docker compose up -d --build --wait")
    return server()


@pytest.fixture(scope="session")
def admin(ldap_server):
    conn = bind(ADMIN_DN, ADMIN_PW, srv=ldap_server, client_strategy=RESTARTABLE)  # 08장 등이 서버를 재시작해도 다시 붙는다
    yield conn
    conn.unbind()


@pytest.fixture(scope="session")
def config(ldap_server):
    conn = bind(CONFIG_DN, ADMIN_PW, srv=ldap_server, client_strategy=RESTARTABLE)
    yield conn
    conn.unbind()


def restart_server(container=CONTAINER):
    """컨테이너를 재시작하고 rootDSE 가 다시 응답할 때까지 기다린다."""
    subprocess.run(["docker", "restart", container], check=True, capture_output=True)

    def up():
        c = Connection(Server(HOST, port=PORT, connect_timeout=2), auto_bind=True)
        c.unbind()
        return True
    wait_for(up, timeout=60, interval=1, what="slapd 재시작")


@pytest.fixture(scope="module")
def ou(admin, request):
    """모듈 전용 실험 OU. 끝나면 서브트리를 지운다."""
    nn = request.module.__name__.split("_")[1]
    dn = f"ou={unique(nn)},{BASE}"
    assert admin.add(dn, ["organizationalUnit"]), admin.result
    yield dn
    delete_subtree(admin, dn)


MODULE_LIST = "cn=module{0},cn=config"
MDB = "olcDatabase={1}mdb,cn=config"


def ensure_module(config, name):
    """동적 모듈(예 'memberof.la') 이 로드되어 있지 않으면 로드한다 (재시작 없음)."""
    from ldap3 import MODIFY_ADD
    loaded = search(config, MODULE_LIST, scope=BASE_SCOPE, attributes=["olcModuleLoad"])[0][1]["olcModuleLoad"]
    if name not in [m.split("}", 1)[-1] for m in loaded]:
        assert config.modify(MODULE_LIST, {"olcModuleLoad": [(MODIFY_ADD, [name])]}), config.result
        config.server.get_info_from_server(config)  # 모듈이 등록한 objectClass/속성(olcMemberOf, memberOf…) 을 ldap3 스키마에 반영


def ensure_overlay(config, name, object_class, attributes=None, db=MDB):
    """DB 에 오버레이가 없으면 추가하고 그 DN 을 돌려준다. 오버레이는 cn=config 에서 지울 수 없으므로 환경에 남는다."""
    rows = search(config, db, f"(olcOverlay={name})", scope=LEVEL, attributes=["olcOverlay"])
    if rows:
        return rows[0][0]
    dn = f"olcOverlay={name},{db}"
    assert config.add(dn, ["olcOverlayConfig", object_class], {"olcOverlay": name, **(attributes or {})}), config.result
    return search(config, db, f"(olcOverlay={name})", scope=LEVEL, attributes=["olcOverlay"])[0][0]


def ensure_schema(config, name):
    """/etc/ldap/schema/<name>.ldif 가 cn=schema,cn=config 에 없으면 ldapi(root peercred) 로 추가한다."""
    rows = search(config, "cn=schema,cn=config", f"(cn={{*}}{name})", scope=LEVEL, attributes=["cn"])
    if not rows:
        docker_exec("ldapadd", "-Y", "EXTERNAL", "-Q", "-H", "ldapi:///", "-f", f"/etc/ldap/schema/{name}.ldif")
        config.server.get_info_from_server(config)


# ---- 복제 서버 (ldap2/ldap3, `--profile repl`, 10~11장) ----
REPL = {2: ("learn-ldap-2", 13891, "ldap2"), 3: ("learn-ldap-3", 13892, "ldap3")}
REPLICATOR_DN = f"cn=replicator,{SERVICES}"


def repl_port(n):
    return int(os.environ.get(f"LEARN_LDAP{n}_PORT", REPL[n][1]))


def repl_container(n):
    return REPL[n][0]


def repl_bind(n, user=ADMIN_DN, password=ADMIN_PW, **kw):
    kw.setdefault("auto_referrals", False)  # consumer 의 referral(compose 호스트명) 을 호스트에서 따라가면 실패한다
    return bind(user, password, srv=Server(HOST, port=repl_port(n), get_info=ALL, connect_timeout=5), client_strategy=RESTARTABLE, **kw)


@pytest.fixture(scope="session")
def repl(ldap_server):
    for n in REPL:
        try:
            c = Connection(Server(HOST, port=repl_port(n), connect_timeout=2), auto_bind=True)
            c.unbind()
        except LDAPException as e:
            pytest.skip(f"복제 서버 ldap{n}(:{repl_port(n)}) 없음 (docker compose --profile repl up -d): {e}")
    return REPL
