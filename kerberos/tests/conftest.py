"""docker-compose.yml 로 띄운 학습용 KDC(learn-kdc, realm LEARN.LOCAL, 127.0.0.1:18800) 에 붙는 공용 픽스처.

- KDC 가 없으면 세션 전체를 skip 한다 (`docker compose up -d --build --wait` 안내). 다른 KDC 는 LEARN_KDC_HOST/PORT 로 지정한다
  (실제 운영 realm 에 절대 돌리지 않는다: 테스트가 kadmin 으로 프린시펄/정책을 만들고 지운다).
- 호스트 클라이언트 설정은 config/krb5.conf 다. conftest 가 import 시점에 KRB5_CONFIG 를 그 파일로 고정하므로 /etc/krb5.conf 는 안 본다.
  pykrb5/python-gssapi 는 anaconda 의 libkrb5 1.19 에 링크돼 있고(RPATH), CLI(kinit/klist/kvno/ktutil/kadmin) 도 anaconda3/bin 것이다 (`KRB5_BIN`).
- 자격 증명 캐시는 테스트마다 `ccache` 픽스처(tmp_path 의 FILE: 캐시, KRB5CCNAME 도 그리로) 로 격리한다. keytab 도 tmp_path.
- 프린시펄은 `principal(prefix)` 픽스처(`learn-<prefix>-<uuid8>@LEARN.LOCAL`, 모듈 끝에 삭제) 로 만든다. 한 모듈 안의 테스트는 상태를 공유한다.
- kadmin.local 은 컨테이너 안에서 `docker exec` 로 돈다 (`kadmin_local("getprinc alice")`). 네트워크 kadmin(01장) 은 호스트 CLI.
"""
import os
import pathlib
import re
import shutil
import socket
import subprocess
import uuid

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
HOST = os.environ.get("LEARN_KDC_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_KDC_PORT", "18800"))
KADMIN_PORT = int(os.environ.get("LEARN_KADMIN_PORT", "18749"))
CONTAINER = os.environ.get("LEARN_KDC_CONTAINER", "learn-kdc")
REALM = "LEARN.LOCAL"
OTHER_REALM = "OTHER.LOCAL"
OTHER_CONTAINER = "learn-kdc2"  # docker compose --profile other (08장)
OTHER_PORT, OTHER_KADMIN_PORT = 18801, 18750
ADMIN = f"admin/admin@{REALM}"
ADMIN_PASSWORD = os.environ.get("LEARN_KRB_ADMIN_PASSWORD", "learn-admin-pw0")
USER_PASSWORD = os.environ.get("LEARN_KRB_USER_PASSWORD", "learn-user-pw0")
MASTER_PASSWORD = os.environ.get("LEARN_KRB_MASTER_PASSWORD", "learn-master-pw0")
KRB5_CONFIG = str(ROOT / "config" / "krb5.conf")
LOCAL_DIR = ROOT / ".kerberos"

# 클라이언트 라이브러리(pykrb5/gssapi) 가 컨텍스트를 만들 때 읽으므로 import 시점에 고정한다.
os.environ["KRB5_CONFIG"] = KRB5_CONFIG
os.environ.pop("KRB5CCNAME", None)
os.environ.pop("KRB5_KTNAME", None)
# acceptor 의 replay cache(krb5_<uid>.rcache2) 위치. 프로세스 시작 뒤 os.environ 으로 바꾸면 libkrb5 가 못 본다 (04장)
LOCAL_DIR.mkdir(exist_ok=True)
os.environ["KRB5RCACHEDIR"] = str(LOCAL_DIR)

_conda_bin = pathlib.Path.home() / "anaconda3" / "bin"
KRB5_BIN = pathlib.Path(os.environ.get("KRB5_BIN", _conda_bin if (_conda_bin / "kinit").exists() else "/usr/bin"))


def unique(prefix="p"):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def cli(*args, env=None, input=None, check=True, timeout=30):
    """호스트 krb5 CLI(kinit/klist/kvno/ktutil/kadmin/kdestroy) 실행. env 에 KRB5CCNAME 등을 준다."""
    exe = KRB5_BIN / args[0]
    if not exe.exists():
        exe = shutil.which(args[0]) or exe
    full_env = os.environ | {"KRB5_CONFIG": KRB5_CONFIG, "LANG": "C"} | (env or {})
    p = subprocess.run([str(exe), *args[1:]], env=full_env, input=input, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise AssertionError(f"{' '.join(map(str, args))} rc={p.returncode}\nstdout: {p.stdout}\nstderr: {p.stderr}")
    return p


def docker_exec(container, *cmd, check=True, input=None, timeout=60):
    p = subprocess.run(["docker", "exec", "-i", container, *cmd], capture_output=True, text=True, input=input, timeout=timeout)
    if check and p.returncode != 0:
        raise AssertionError(f"docker exec {container} {' '.join(cmd)} rc={p.returncode}\nstdout: {p.stdout}\nstderr: {p.stderr}")
    return p


def kadmin_local(query, container=CONTAINER, realm=None, check=True):
    """컨테이너 안 kadmin.local -q. 출력(stdout+stderr) 을 돌려준다 (kadmin.local 은 오류도 stderr 로만 내고 rc 0 인 경우가 있다)."""
    args = ["kadmin.local"]
    if realm:
        args += ["-r", realm]
    p = docker_exec(container, *args, "-q", query, check=False)
    out = p.stdout + p.stderr
    if check and (p.returncode != 0 or "kadmin.local: " in out and "Authenticating" not in out.split("kadmin.local: ", 1)[1][:0]):
        pass
    if check and p.returncode != 0:
        raise AssertionError(f"kadmin.local -q {query!r} rc={p.returncode}\n{out}")
    return out


def getprinc(name, **kw):
    """kadmin.local getprinc 출력을 dict 로. 없는 프린시펄이면 None."""
    out = kadmin_local(f"getprinc {name}", **kw)
    if "does not exist" in out:
        return None
    info = {"keys": []}
    for line in out.splitlines():
        if line.startswith("Key: "):
            info["keys"].append(line[5:].strip())  # "vno N, enctype[:salt]"
        elif ": " in line:
            k, v = line.split(": ", 1)
            info[k.strip()] = v.strip()
    info["kvno"] = int(info["keys"][0].split()[1].rstrip(",")) if info["keys"] else 0  # 첫 줄이 현재 kvno
    return info


def docker_logs(container, since=None):
    args = ["docker", "logs", container]
    if since:
        args += ["--since", since]
    p = subprocess.run(args, capture_output=True, text=True)
    return p.stdout + p.stderr


def _tcp_open(host, port, timeout=1.0):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def require_tcp(host, port, hint):
    if not _tcp_open(host, port):
        pytest.skip(f"{host}:{port} 에 접근할 수 없음. kerberos/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def kdc():
    """KDC(88) 와 kadmind(749) 가 떠 있는지. 없으면 세션 skip."""
    require_tcp(HOST, PORT, "docker compose up -d --build --wait")
    require_tcp(HOST, KADMIN_PORT, "docker compose up -d --build --wait")
    LOCAL_DIR.mkdir(exist_ok=True)
    return {"host": HOST, "port": PORT, "realm": REALM}


@pytest.fixture
def ccache(kdc, tmp_path, monkeypatch):
    """테스트 전용 FILE 자격 증명 캐시 경로 (KRB5CCNAME 도 가리킨다)."""
    path = f"FILE:{tmp_path / 'krb5cc'}"
    monkeypatch.setenv("KRB5CCNAME", path)
    return path


@pytest.fixture(scope="module")
def principal(kdc):
    """모듈 안에서 프린시펄을 만들고 끝나면 전부 지운다. principal("u", password=...) 또는 principal("svc/localhost", randkey=True)."""
    made = []

    def make(prefix, password=None, randkey=False, realm=REALM, container=CONTAINER, opts="", exact=False):
        """exact=True 면 이름을 그대로 쓴다 (HTTP/localhost 처럼 프로토콜이 이름을 정하는 경우)."""
        if exact:
            name = prefix if "@" in prefix else f"{prefix}@{realm}"
        elif "/" in prefix:
            svc, host = prefix.split("/", 1)
            name = f"{unique(svc)}/{host}@{realm}"
        else:
            name = f"{unique(prefix)}@{realm}"
        if randkey:
            how = "-randkey"
        else:
            password = password or USER_PASSWORD
            how = f"-pw {password}"
        out = kadmin_local(f"addprinc {opts} {how} {name}", container=container, realm=realm if realm != REALM else None)
        assert "created" in out, out
        made.append((name, container, realm))
        return name

    yield make
    for name, container, realm in made:
        kadmin_local(f"delprinc -force {name}", container=container, realm=realm if realm != REALM else None, check=False)


def kinit(name, password, ccache_name, *, lifetime=None, renew_life=None, forwardable=None, proxiable=None, etypes=None):
    """pykrb5 로 kinit: AS 교환 → 캐시 초기화 → TGT 저장. creds 를 돌려준다."""
    import krb5

    ctx = krb5.init_context()
    princ = krb5.parse_name_flags(ctx, name.encode())
    opt = krb5.get_init_creds_opt_alloc(ctx)
    if lifetime is not None:
        krb5.get_init_creds_opt_set_tkt_life(opt, lifetime)
    if renew_life is not None:
        krb5.get_init_creds_opt_set_renew_life(opt, renew_life)
    if forwardable is not None:
        krb5.get_init_creds_opt_set_forwardable(opt, forwardable)
    if proxiable is not None:
        krb5.get_init_creds_opt_set_proxiable(opt, proxiable)
    if etypes is not None:
        krb5.get_init_creds_opt_set_etype_list(opt, [krb5.string_to_enctype(ctx, e) for e in etypes])
    creds = krb5.get_init_creds_password(ctx, princ, opt, password.encode())
    cc = krb5.cc_resolve(ctx, ccache_name.encode())
    krb5.cc_initialize(ctx, cc, princ)
    krb5.cc_store_cred(ctx, cc, creds)
    return creds


def klist(ccache_name, *flags):
    return cli("klist", *flags, env={"KRB5CCNAME": ccache_name}).stdout


def kadmin(query, principal=ADMIN, password=ADMIN_PASSWORD, check=True):
    """호스트에서 네트워크 kadmin(18749) 으로 -q 실행. 출력(stdout+stderr) 을 돌려준다. check=True 면 kadmin 오류 문구에 실패."""
    p = cli("kadmin", "-p", principal, "-w", password, "-q", query, check=False)
    out = p.stdout + p.stderr
    if check and (p.returncode != 0 or re.search(r"^(\w+): .*(while|requires|failed|denied|incorrect)|^(Invalid|usage:)", out, re.M)):
        raise AssertionError(f"kadmin -q {query!r} rc={p.returncode}\n{out}")
    return out


@pytest.fixture(scope="module")
def policy(kdc):
    """비밀번호 정책을 만들고 모듈 끝에 지운다 (정책을 쓰는 프린시펄이 먼저 지워져야 하므로 principal 픽스처보다 나중에 정리된다)."""
    made = []

    def make(options):
        name = unique("pol")
        out = kadmin(f"addpol {options} {name}")
        made.append(name)
        return name

    yield make
    for name in made:
        kadmin(f"delpol -force {name}", check=False)


def wait_for(pred, timeout=30, interval=0.3, what="condition"):
    """pred() 가 참을 돌려줄 때까지 기다렸다가 그 값을 돌려준다 (예외는 삼키지 않는다)."""
    import time

    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def restart_kdc(container=CONTAINER, host=HOST, port=PORT, admin_port=KADMIN_PORT):
    subprocess.run(["docker", "restart", container], check=True, capture_output=True)
    wait_for(lambda: _tcp_open(host, port) and _tcp_open(host, admin_port), what=f"{container} 재시작")


class kdc_conf_d:
    """컨테이너 /etc/krb5.conf.d/<name>.conf 에 설정 조각을 넣고 KDC 를 재시작한다. with 블록을 나가면 지우고 다시 재시작한다."""

    def __init__(self, name, content, container=CONTAINER):
        self.path = f"/etc/krb5.conf.d/{name}.conf"
        self.content = content
        self.container = container

    def __enter__(self):
        docker_exec(self.container, "sh", "-c", f"cat > {self.path}", input=self.content)
        restart_kdc(self.container)
        return self

    def __exit__(self, *exc):
        docker_exec(self.container, "rm", "-f", self.path)
        restart_kdc(self.container)


def klist_entries(ccache_name, *flags):
    """klist(LANG=C) 출력을 [(start_epoch, end_epoch, service, 나머지 줄)] 로 파싱한다."""
    import time

    out = klist(ccache_name, *flags)
    entries = []
    lines = out.splitlines()
    for i, line in enumerate(lines):
        m = re.match(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d)\s+(\d\d/\d\d/\d\d \d\d:\d\d:\d\d)\s+(\S+)$", line)
        if m:
            to_epoch = lambda s: time.mktime(time.strptime(s, "%m/%d/%y %H:%M:%S"))  # noqa: E731
            extra = lines[i + 1].strip() if i + 1 < len(lines) and lines[i + 1].startswith("\t") else ""
            entries.append((to_epoch(m.group(1)), to_epoch(m.group(2)), m.group(3), extra))
    return entries


@pytest.fixture(scope="module")
def tgt(kdc, tmp_path_factory):
    """모듈 공용 alice 의 TGT(FILE 캐시, 1시간, forwardable) 를 기본 캐시(KRB5CCNAME) 로 둔다. 끝나면 되돌린다."""
    cc = f"FILE:{tmp_path_factory.mktemp('tgt') / 'cc'}"
    cli("kinit", "-f", "-l", "1h", "alice", env={"KRB5CCNAME": cc}, input=USER_PASSWORD + "\n")
    old = os.environ.get("KRB5CCNAME")
    os.environ["KRB5CCNAME"] = cc
    yield cc
    os.environ.pop("KRB5CCNAME", None) if old is None else os.environ.__setitem__("KRB5CCNAME", old)


@pytest.fixture(scope="session")
def kdc2(kdc):
    """OTHER.LOCAL KDC (profile other). 없으면 그 장만 skip."""
    if not (_tcp_open(HOST, OTHER_PORT) and _tcp_open(HOST, OTHER_KADMIN_PORT)):
        pytest.skip(f"OTHER.LOCAL KDC 가 없다: docker compose --profile other up -d (127.0.0.1:{OTHER_PORT}/{OTHER_KADMIN_PORT})")
    return {"container": OTHER_CONTAINER, "realm": OTHER_REALM}
