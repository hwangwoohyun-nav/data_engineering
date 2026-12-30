"""12. Hadoop/HDFS Kerberos: hadoop.security.authentication=kerberos 의 NN/DN keytab 로그인, auth_to_local 규칙, 티켓 없을 때 "Client cannot authenticate via:[TOKEN, KERBEROS]",
DataNode SASL 데이터 전송 보호(QOP 불일치는 deadbeef 매직 넘버 오류), WebHDFS SPNEGO(HTTPS_ONLY, DN 리다이렉트에 내부 위임 토큰), 위임 토큰(발급/토큰만으로 사용/갱신자/취소/만료, fetchdt + HADOOP_TOKEN_FILE_LOCATION)."""
import re
import time
import uuid

import pytest
import requests
from requests_gssapi import OPTIONAL, REQUIRED, HTTPSPNEGOAuth

from conftest import ADMIN, ADMIN_PASSWORD, HOST, LOCAL_DIR, REALM, USER_PASSWORD, _tcp_open, cli, docker_exec, docker_logs

HDFS_CONTAINER, RPC_PORT, HTTPS_PORT, DN_HTTPS_PORT = "learn-kdc-hdfs", 19820, 19871, 9865
CERT = LOCAL_DIR / "hdfs" / "cert.pem"
NN = f"https://localhost:{HTTPS_PORT}/webhdfs/v1"


@pytest.fixture(scope="module")
def hdfs(kdc, tgt):
    if not _tcp_open(HOST, HTTPS_PORT) or not CERT.exists():
        pytest.skip(f"Kerberos HDFS 가 없다: scripts/hdfs-keytab.sh && docker compose --profile hdfs up -d --wait hdfs (127.0.0.1:{HTTPS_PORT})")
    # 컨테이너 안에 사용자별 캐시(/tmp/cc-<user>) 를 만든다 (이미지에 MIT kinit 이 있다)
    for user, principal, pw in (("admin", ADMIN, ADMIN_PASSWORD), ("alice", "alice", USER_PASSWORD), ("bob", "bob", USER_PASSWORD)):
        docker_exec(HDFS_CONTAINER, "sh", "-c", f"echo '{pw}' | kinit -c /tmp/cc-{user} {principal}")
    hdfs_cli("admin", "dfs", "-mkdir", "-p", "/user/alice", "/user/robert")
    hdfs_cli("admin", "dfs", "-chown", "alice", "/user/alice")
    hdfs_cli("admin", "dfs", "-chown", "robert", "/user/robert")
    yield HDFS_CONTAINER
    hdfs_cli("admin", "dfs", "-rm", "-r", "-f", "-skipTrash", "/user/alice", "/user/robert", check=False)


def hdfs_cli(user, *args, check=True, env=None):
    """컨테이너 안에서 hdfs 명령을 user 의 캐시로 실행한다. check=False 면 CompletedProcess."""
    cmd = ["docker", "exec", "-e", f"KRB5CCNAME={'/nonexistent' if user is None else '/tmp/cc-' + user}"]
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    import subprocess

    p = subprocess.run(cmd + [HDFS_CONTAINER, "hdfs", *args], capture_output=True, text=True)
    if check:
        assert p.returncode == 0, p.stdout + p.stderr
    return p


def spnego(cc=None):
    return HTTPSPNEGOAuth(mutual_authentication=OPTIONAL)


def audit(since="30s"):
    """NameNode 감사 로그(stdout) 를 (ugi, auth, cmd, src, proto) 로 뽑는다."""
    return re.findall(r"ugi=(\S+) \((auth:\w+)\).*?cmd=(\w+)\s+src=(\S+).*?proto=(\w+)", docker_logs(HDFS_CONTAINER, since=since))


def test_secure_daemons(hdfs):
    log = docker_logs(HDFS_CONTAINER)
    # NN/DN 은 사람 없이 keytab 으로 로그인한다 (_HOST 대신 고정 프린시펄 nn/hdfs, dn/hdfs)
    assert f"Login successful for user nn/hdfs@{REALM} using keytab file hdfs.keytab" in log
    assert f"Login successful for user dn/hdfs@{REALM} using keytab file hdfs.keytab" in log
    keytab = docker_exec(HDFS_CONTAINER, "klist", "-kt", "/krb/hdfs.keytab").stdout
    assert {m for m in re.findall(r"(\S+)@" + REALM, keytab)} == {"nn/hdfs", "dn/hdfs", "HTTP/hdfs", "HTTP/localhost"}
    conf = {k: hdfs_cli("alice", "getconf", "-confKey", k).stdout.strip() for k in ("hadoop.security.authentication", "dfs.block.access.token.enable", "dfs.data.transfer.protection", "dfs.http.policy")}
    assert conf == {"hadoop.security.authentication": "kerberos", "dfs.block.access.token.enable": "true", "dfs.data.transfer.protection": "privacy", "dfs.http.policy": "HTTPS_ONLY"}
    # JMX 도 SPNEGO 뒤에 있다: keytab 으로 kinit 한 curl --negotiate
    jmx = docker_exec(HDFS_CONTAINER, "sh", "-c", "kinit -kt /krb/hdfs.keytab -c /tmp/hc nn/hdfs && KRB5CCNAME=/tmp/hc curl -sk --negotiate -u : 'https://localhost:9871/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo'").stdout
    assert "localhost:9866" in jmx  # LiveNodes 에 DataNode
    assert docker_exec(HDFS_CONTAINER, "sh", "-c", "curl -sk -o /dev/null -w '%{http_code}' https://localhost:9871/jmx").stdout == "401"


def test_cli_kerberos_and_no_ticket(hdfs):
    name = f"cli-{uuid.uuid4().hex[:6]}.txt"
    hdfs_cli("alice", "dfs", "-put", "/etc/hostname", f"/user/alice/{name}")
    assert hdfs_cli("alice", "dfs", "-cat", f"/user/alice/{name}").stdout.strip() == "hdfs"
    assert hdfs_cli("alice", "dfs", "-stat", "%u", f"/user/alice/{name}").stdout.strip() == "alice"
    assert ("alice@" + REALM, "auth:KERBEROS", "create", f"/user/alice/{name}._COPYING_", "rpc") in audit()  # RPC 는 전체 프린시펄
    # 티켓이 없으면 RPC 의 SASL 협상에서 끝난다 (NN 은 TOKEN 이나 KERBEROS 만 받는다)
    p = hdfs_cli(None, "dfs", "-ls", "/", check=False)
    assert p.returncode != 0 and "Client cannot authenticate via:[TOKEN, KERBEROS]" in p.stderr


def test_auth_to_local(hdfs):
    # 규칙은 NN 설정(core-site) 에 있고 HadoopKerberosName 으로 미리 확인할 수 있다
    out = docker_exec(HDFS_CONTAINER, "hadoop", "org.apache.hadoop.security.HadoopKerberosName", f"nn/hdfs@{REALM}", f"admin/admin@{REALM}", f"bob@{REALM}", f"alice@{REALM}").stdout
    assert re.findall(r"Name: (\S+) to (\S+)", out) == [(f"nn/hdfs@{REALM}", "hdfs"), (f"admin/admin@{REALM}", "hdfs"), (f"bob@{REALM}", "robert"), (f"alice@{REALM}", "alice")]
    p = docker_exec(HDFS_CONTAINER, "hadoop", "org.apache.hadoop.security.HadoopKerberosName", "alice@OTHER.LOCAL", check=False)
    assert "NoMatchingRule: No rules applied to alice@OTHER.LOCAL" in p.stdout + p.stderr  # DEFAULT 는 기본 realm 만
    # bob 은 HDFS 안에서 robert 다: 소유자, 권한 검사 모두
    hdfs_cli("bob", "dfs", "-touchz", "/user/robert/b.txt")
    assert hdfs_cli("bob", "dfs", "-stat", "%u", "/user/robert/b.txt").stdout.strip() == "robert"
    p = hdfs_cli("bob", "dfs", "-touchz", "/user/alice/x.txt", check=False)
    assert 'Permission denied: user=robert, access=WRITE, inode="/user/alice":alice:supergroup' in p.stderr
    # admin/admin 은 슈퍼유저(hdfs = NN 을 띄운 프린시펄의 매핑 이름) 라 어디든 쓴다
    hdfs_cli("admin", "dfs", "-touchz", "/user/alice/by-admin.txt")
    assert hdfs_cli("admin", "dfs", "-stat", "%u", "/user/alice/by-admin.txt").stdout.strip() == "hdfs"


def test_data_transfer_protection(hdfs):
    # 비특권 포트 DataNode 는 dfs.data.transfer.protection(SASL) 으로 클라이언트를 확인한다. 클라이언트 설정이 없으면 DN 이 SASL 핸드셰이크 대신 블록 프로토콜 바이트를 받는다
    p = hdfs_cli("alice", "dfs", "-Ddfs.data.transfer.protection=", "-put", "-f", "/etc/hostname", "/user/alice/noprot.txt", check=False)
    assert p.returncode != 0 and "could only be written to 0 of the 1 minReplication nodes" in p.stderr
    log = docker_logs(HDFS_CONTAINER, since="30s")
    assert "Failed to read expected SASL data transfer protection handshake from client" in log
    assert re.search(r"InvalidMagicNumberException: Received [0-9a-f]+ instead of deadbeef from client", log)
    # QOP 가 낮아도(authentication < privacy) 협상이 안 된다
    p = hdfs_cli("alice", "dfs", "-Ddfs.data.transfer.protection=authentication", "-put", "-f", "/etc/hostname", "/user/alice/auth.txt", check=False)
    assert p.returncode != 0 and "could only be written to 0 of the 1 minReplication nodes" in p.stderr
    assert "DIGEST-MD5: No common protection layer between client and server" in docker_logs(HDFS_CONTAINER, since="30s")
    # 같은 QOP(privacy) 면 된다
    hdfs_cli("alice", "dfs", "-Ddfs.data.transfer.protection=privacy", "-put", "-f", "/etc/hostname", "/user/alice/priv.txt")


def test_webhdfs_spnego(hdfs, tmp_path):
    # HTTP 쪽은 SPNEGO: 401 Negotiate → 티켓(HTTP/localhost) → 200 + hadoop.auth 쿠키. HTTPS_ONLY 라 자체 서명 cert 로 verify
    r = requests.get(f"{NN}/user?op=LISTSTATUS", auth=spnego(), verify=CERT)
    assert r.status_code == 200 and {f["pathSuffix"] for f in r.json()["FileStatuses"]["FileStatus"]} >= {"alice", "robert"}
    assert [h.status_code for h in r.history] == [401] and r.history[0].headers["WWW-Authenticate"] == "Negotiate"
    assert r.cookies.get("hadoop.auth", "").startswith('"u=alice&p=alice@') or 'u=alice&p=alice@' in r.cookies.get("hadoop.auth", "")
    assert ("alice", "auth:KERBEROS", "listStatus", "/user", "webhdfs") in audit()  # WebHDFS 는 감사 로그에 짧은 이름 + proto=webhdfs
    requests.get(f"{NN}/?op=GETHOMEDIRECTORY", auth=HTTPSPNEGOAuth(mutual_authentication=REQUIRED), verify=CERT).raise_for_status()
    # 인증 없음 / simple(user.name) 은 401 (simple.anonymous.allowed=false, type=kerberos)
    assert requests.get(f"{NN}/?op=GETHOMEDIRECTORY", verify=CERT).status_code == 401
    assert requests.get(f"{NN}/?op=GETHOMEDIRECTORY&user.name=alice", verify=CERT).status_code == 401
    # bob 의 홈은 auth_to_local 뒤 이름으로
    bob = f"FILE:{tmp_path / 'bob'}"
    cli("kinit", "bob", env={"KRB5CCNAME": bob}, input=USER_PASSWORD + "\n")
    import os
    saved, os.environ["KRB5CCNAME"] = os.environ["KRB5CCNAME"], bob
    try:
        assert requests.get(f"{NN}/?op=GETHOMEDIRECTORY", auth=spnego(), verify=CERT).json() == {"Path": "/user/robert"}
    finally:
        os.environ["KRB5CCNAME"] = saved
    # 읽기/쓰기는 DataNode(https://localhost:9865) 로 307 리다이렉트되고, NN 이 URL 에 위임 토큰을 넣어 준다 (DN 쪽 요청엔 SPNEGO 가 없다)
    r = requests.put(f"{NN}/user/alice/w.txt?op=CREATE&overwrite=true", auth=spnego(), verify=CERT, allow_redirects=False)
    assert r.status_code == 307 and r.headers["Location"].startswith(f"https://localhost:{DN_HTTPS_PORT}/webhdfs/v1/user/alice/w.txt?op=CREATE&delegation=")
    assert requests.put(r.headers["Location"], data=b"from host\n", verify=CERT).status_code == 201
    r = requests.get(f"{NN}/user/alice/w.txt?op=OPEN", auth=spnego(), verify=CERT, allow_redirects=False)
    assert r.status_code == 307 and "&delegation=" in r.headers["Location"]
    assert requests.get(r.headers["Location"], verify=CERT).text == "from host\n"
    assert requests.get(f"{NN}/user/alice/w.txt?op=GETFILESTATUS", auth=spnego(), verify=CERT).json()["FileStatus"]["owner"] == "alice"


def test_delegation_tokens(hdfs, tmp_path):
    import os

    # 위임 토큰: Kerberos 로 한 번 받아 두면 티켓 없는 프로세스(executor 등) 가 NN 에 나로 인증한다
    tok = requests.get(f"{NN}/?op=GETDELEGATIONTOKEN&renewer=alice", auth=spnego(), verify=CERT).json()["Token"]["urlString"]
    assert requests.get(f"{NN}/user/alice?op=GETFILESTATUS&delegation={tok}", verify=CERT).json()["FileStatus"]["owner"] == "alice"
    assert [a for a in audit() if a[1:] == ("auth:TOKEN", "getfileinfo", "/user/alice", "webhdfs")]
    # 갱신은 renewer 만: bob(=robert) 은 403
    bob = f"FILE:{tmp_path / 'bob'}"
    cli("kinit", "bob", env={"KRB5CCNAME": bob}, input=USER_PASSWORD + "\n")
    saved, os.environ["KRB5CCNAME"] = os.environ["KRB5CCNAME"], bob
    try:
        r = requests.put(f"{NN}/?op=RENEWDELEGATIONTOKEN&token={tok}", auth=spnego(), verify=CERT)
    finally:
        os.environ["KRB5CCNAME"] = saved
    assert r.status_code == 403 and "robert tries to renew a token (token for alice: HDFS_DELEGATION_TOKEN owner=alice, renewer=alice" in r.json()["RemoteException"]["message"]
    r = requests.put(f"{NN}/?op=RENEWDELEGATIONTOKEN&token={tok}", auth=spnego(), verify=CERT)
    assert r.status_code == 200 and 25 <= r.json()["long"] / 1000 - time.time() <= 31  # renew-interval 30초
    # 취소하면 바로 못 쓴다
    assert requests.put(f"{NN}/?op=CANCELDELEGATIONTOKEN&token={tok}", auth=spnego(), verify=CERT).status_code == 200
    r = requests.get(f"{NN}/?op=GETHOMEDIRECTORY&delegation={tok}", verify=CERT)
    assert r.status_code == 403 and "InvalidToken: Token for real user: , can't be found in cache" in r.json()["RemoteException"]["message"]
    # CLI: fetchdt 로 파일에 받고 HADOOP_TOKEN_FILE_LOCATION 으로 티켓 없이 쓴다
    hdfs_cli("alice", "fetchdt", "--renewer", "alice", "/tmp/alice.token")
    printed = docker_exec(HDFS_CONTAINER, "hadoop", "dtutil", "print", "/tmp/alice.token").stdout
    assert re.search(r"HDFS_DELEGATION_TOKEN\s+127\.0\.0\.1:8020\s+alice", printed)
    assert "/user/alice" in hdfs_cli(None, "dfs", "-ls", "/user", env={"HADOOP_TOKEN_FILE_LOCATION": "/tmp/alice.token"}).stdout
    assert ("alice@" + REALM, "auth:TOKEN", "listStatus", "/user", "rpc") in audit()
    # 갱신하지 않으면 renew-interval(30초) 뒤 만료된다 (max-lifetime 2분까지 갱신 가능)
    tok2 = requests.get(f"{NN}/?op=GETDELEGATIONTOKEN&renewer=alice", auth=spnego(), verify=CERT).json()["Token"]["urlString"]
    time.sleep(32)
    r = requests.get(f"{NN}/?op=GETHOMEDIRECTORY&delegation={tok2}", verify=CERT)
    assert r.status_code == 403 and "has expired" in r.json()["RemoteException"]["message"]
    p = hdfs_cli(None, "dfs", "-ls", "/user", env={"HADOOP_TOKEN_FILE_LOCATION": "/tmp/alice.token"}, check=False)
    assert p.returncode != 0 and re.search(r"ls: Token  has expired, current time: .* expected renewal time: ", p.stderr)
