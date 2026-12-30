"""notes/14-linux-nss-pam.md 의 증거: nslcd(libnss-ldapd/libpam-ldapd) 클라이언트 컨테이너에서 getent/id, PAM ssh 로그인, pam_mkhomedir, sshPublicKey, 즉시 반영."""
import subprocess

import pytest
from ldap3 import LEVEL, MODIFY_ADD, MODIFY_DELETE, MODIFY_REPLACE

from conftest import CONTAINER, GROUPS, PEOPLE, ROOT, USER_PW, docker_exec, docker_logs, search, unique, user_dn, wait_for

CLIENT = "learn-ldap-client"
SSH_OPTS = "-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5"


def client(cmd, check=True):
    return docker_exec("sh", "-c", cmd, container=CLIENT, check=check)


def ssh(user, password, cmd="id", key=None):
    auth = f"-i {key} -o PasswordAuthentication=no -o BatchMode=yes" if key else ""
    r = subprocess.run(["docker", "exec", CLIENT, "sh", "-c", f"sshpass -p '{password}' ssh {SSH_OPTS} {auth} {user}@localhost '{cmd}'"],
                       capture_output=True, text=True, timeout=30)
    return r.returncode, (r.stdout.strip() or r.stderr.strip())


@pytest.fixture(scope="module")
def nss(ldap_server):
    try:
        client("getent passwd alice")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"nss 프로필(client) 없음 (docker compose --profile nss up -d --build): {e}")


def test_getent_and_id_come_from_ldap(nss):
    assert client("getent passwd alice").strip() == "alice:*:10001:10001:Alice Kim:/home/alice:/bin/bash"  # 예측 1 맞음: 비밀번호 자리는 *
    assert client("getent passwd 10001").split(":")[0] == "alice"
    assert client("id alice").strip() == "uid=10001(alice) gid=10001(engineers) groups=10001(engineers)"
    assert client("getent group engineers").strip() == "engineers:*:10001:bob,alice"  # posixGroup memberUid
    assert len([l for l in client("getent passwd").splitlines() if "learn.local" not in l and int(l.split(":")[2]) >= 10000]) >= 4  # 열거도 된다
    assert client("getent passwd nobody-here; echo rc=$?", check=False).strip().endswith("rc=2")
    log = docker_logs("30s")
    assert 'filter="(&(objectClass=posixAccount)(uid=alice))"' in log and 'base="ou=people,dc=learn,dc=local"' in log  # nslcd.conf 의 base/filter 그대로


def test_duplicate_uidnumber_is_blocked_by_unique_overlay_and_duplicate_uid_returns_first(nss, admin):
    dup = f"uid={unique('dup')},{PEOPLE}"
    assert not admin.add(dup, ["inetOrgPerson", "posixAccount"], {"cn": "d", "sn": "d", "uidNumber": 10001, "gidNumber": 10001, "homeDirectory": "/home/d"})
    assert admin.result["result"] == 19 and "non-unique attributes found" in admin.result["message"]  # 예측 2 맞음: 6장 unique 오버레이
    twin = f"cn=twin,{PEOPLE}"  # uid 는 unique 목록에 없다 → 같은 로그인 이름이 둘
    assert admin.add(twin, ["inetOrgPerson", "posixAccount"], {"uid": "alice", "sn": "t", "uidNumber": 10099, "gidNumber": 10001, "homeDirectory": "/home/twin"}), admin.result
    try:
        assert client("getent passwd alice").split(":")[2] == "10001"  # 먼저 만든(검색 순서 앞) 엔트리
        assert client("getent passwd 10099").split(":")[0] == "alice"  # uid 로 찾으면 둘 다 'alice'
    finally:
        assert admin.delete(twin)


def test_ssh_login_uses_pam_ldap_and_makes_home(nss):
    client("rm -rf /home/bob")
    rc, out = ssh("bob", USER_PW, "id; echo $HOME; ls -ld $HOME")
    assert rc == 0 and out.splitlines()[0].startswith("uid=10002(bob) gid=10001(engineers)")  # 예측 3 맞음
    assert "drwx------" in out.splitlines()[2] and out.splitlines()[2].endswith("/home/bob")  # pam_mkhomedir umask 0077
    assert ssh("bob", "wrong")[0] != 0 and ssh("nobody-here", USER_PW)[0] != 0
    log = docker_logs("30s")
    assert f'BIND dn="{user_dn("bob")}"' in log  # pam_ldap → nslcd 가 사용자 DN 으로 bind 해 비밀번호 검증
    assert 'filter="(&(objectClass=shadowAccount)(uid=bob))"' in log  # shadow 정보도 LDAP 에서 찾는다 (없으면 기본값)


def test_ssh_public_key_from_ldap(nss, admin, config):
    rows = search(config, "cn=schema,cn=config", "(cn={*}openssh-lpk)", scope=LEVEL, attributes=["cn"])
    if not rows:
        subprocess.run(["docker", "cp", str(ROOT / "config" / "openssh-lpk.ldif"), f"{CONTAINER}:/tmp/openssh-lpk.ldif"], check=True, capture_output=True)
        docker_exec("ldapadd", "-Y", "EXTERNAL", "-Q", "-H", "ldapi:///", "-f", "/tmp/openssh-lpk.ldif")
        admin.server.get_info_from_server(admin)
    client("rm -f /tmp/k /tmp/k.pub; ssh-keygen -q -t ed25519 -N '' -f /tmp/k")
    pub = client("cat /tmp/k.pub").strip()
    assert ssh("carol", "", key="/tmp/k")[0] != 0  # 키가 LDAP 에 없으면 거부
    assert admin.modify(user_dn("carol"), {"objectClass": [(MODIFY_ADD, ["ldapPublicKey"])], "sshPublicKey": [(MODIFY_ADD, [pub])]}), admin.result
    try:
        assert client("/usr/local/bin/ldap-keys carol").strip() == pub  # AuthorizedKeysCommand 가 돌려주는 키
        rc, out = ssh("carol", "", "id -un", key="/tmp/k")
        assert rc == 0 and out == "carol"  # 예측 4 맞음: 비밀번호 없이 키로
    finally:
        assert admin.modify(user_dn("carol"), {"sshPublicKey": [(MODIFY_DELETE, [])], "objectClass": [(MODIFY_DELETE, ["ldapPublicKey"])]}), admin.result
    assert ssh("carol", "", key="/tmp/k")[0] != 0


def test_changes_in_ldap_apply_immediately_without_cache(nss, admin):
    uid = unique("nss")
    dn = f"uid={uid},{PEOPLE}"
    assert admin.add(dn, ["inetOrgPerson", "posixAccount"], {"cn": "N S", "sn": "S", "uidNumber": 10500, "gidNumber": 10002, "homeDirectory": f"/home/{uid}",
                                                           "loginShell": "/bin/sh", "userPassword": USER_PW}), admin.result
    try:
        assert client(f"getent passwd {uid}").strip().endswith(f"/home/{uid}:/bin/sh")  # 예측 5 맞음: 재시작/캐시 없이 바로
        assert client(f"id -Gn {uid}").strip() == "analysts-posix"
        assert admin.modify(f"cn=engineers,{GROUPS}", {"memberUid": [(MODIFY_ADD, [uid])]}), admin.result
        assert sorted(client(f"id -Gn {uid}").split()) == ["analysts-posix", "engineers"]
        rc, out = ssh(uid, USER_PW, "echo $SHELL; id -gn")
        assert rc == 0 and out.splitlines() == ["/bin/sh", "analysts-posix"]
        assert admin.modify(dn, {"loginShell": [(MODIFY_REPLACE, ["/usr/sbin/nologin"])]}), admin.result
        assert ssh(uid, USER_PW)[0] != 0  # nologin 쉘 → 세션 거부 (인증은 통과)
    finally:
        admin.modify(f"cn=engineers,{GROUPS}", {"memberUid": [(MODIFY_DELETE, [uid])]})
        assert admin.delete(dn)
        client(f"rm -rf /home/{uid}")
    assert client(f"getent passwd {uid}; echo rc=$?", check=False).strip().endswith("rc=2")
