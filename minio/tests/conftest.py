"""docker-compose.yml 로 띄운 로컬 MinIO(S3 127.0.0.1:19600, 콘솔 :19601) 에 붙는 공용 픽스처.

- 서버가 없으면 세션 전체를 skip 한다 (`scripts/up.sh` 안내). 프로필 서비스(ec/cluster/site2/rustfs) 가 없으면 그 장만 skip.
- 다른 서버는 LEARN_MINIO_HOST/PORT/ROOT_USER/ROOT_PASSWORD 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 버킷은 `make_bucket("prefix")`(모듈 스코프) 로 `learn-<prefix>-<uuid>` 이름을 만들고 모듈이 끝나면 버전까지 전부 지운다.
  한 모듈 안의 테스트는 상태를 공유한다.
- 클라이언트 둘: `s3`(minio-py `Minio`, 고수준 SDK) 와 `b3`(boto3, S3 API 표면 전체). `mc()` 는 컨테이너 안의 mc 를
  `docker exec` 로 돌리고 `--json` 출력을 파싱한다 (alias `local` = 자기 자신). `admin()` = `mc admin`.
- 디스크 레이아웃은 바인드 마운트 `.minio/data/<bucket>/<key>/xl.meta` 를 호스트에서 바로 읽고, `xl_meta()` 가 컨테이너 안의
  xl-meta 로 JSON 디코딩한다.
"""
import io
import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import boto3
import pytest
import requests
from botocore.config import Config
from minio import Minio
from minio.deleteobjects import DeleteObject

HOST = os.environ.get("LEARN_MINIO_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_MINIO_PORT", "19600"))
CONSOLE_PORT = int(os.environ.get("LEARN_MINIO_CONSOLE_PORT", "19601"))
ROOT_USER = os.environ.get("LEARN_MINIO_ROOT_USER", "learn")
ROOT_PASSWORD = os.environ.get("LEARN_MINIO_ROOT_PASSWORD", "learn-minio-pw0")
CONTAINER = os.environ.get("LEARN_MINIO_CONTAINER", "learn-minio")
REGION = "us-east-1"
MINIO_RELEASE = "RELEASE.2025-10-15T17-29-55Z"
MC_RELEASE = "RELEASE.2025-08-13T08-35-41Z"

TOPIC_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = TOPIC_DIR / ".minio" / "data"          # learn-minio 의 /data

# 프로필 서비스 (해당 장에서 쓴다)
EC_PORT, EC_CONTAINER = 19605, "learn-minio-ec"
CLUSTER_PORTS, CLUSTER_CONTAINERS = [19610, 19611, 19612, 19613], ["learn-minio1", "learn-minio2", "learn-minio3", "learn-minio4"]
SITE2_PORT, SITE2_CONTAINER = 19620, "learn-minio-site2"
RUSTFS_PORT, RUSTFS_CONTAINER = 19630, "learn-minio-rustfs"
EVENT_HOOK_PORT = 19698              # 09장 webhook 수신기 (호스트의 docker bridge 게이트웨이에 바인딩)
AUDIT_HOOK_PORT = 19697              # 13장 audit webhook 수신기
KAFKA_BOOTSTRAP = os.environ.get("LEARN_KAFKA_BOOTSTRAP", "127.0.0.1:19092")   # 09장 Kafka 타깃 (kafka 주제의 브로커)
TLS_PORT, TLS_CONTAINER = 19640, "learn-minio-tls"            # 08장 HTTPS 노드 (profile tls)
TLS_DATA_DIR = TOPIC_DIR / ".minio" / "tls-data"
TLS_CA = TOPIC_DIR / ".minio" / "certs" / "public.crt"
RUSTFS_USER = os.environ.get("LEARN_RUSTFS_ACCESS_KEY", "learn")
RUSTFS_PASSWORD = os.environ.get("LEARN_RUSTFS_SECRET_KEY", "learn-rustfs-pw0")


def unique(prefix="b"):
    return f"learn-{prefix}-{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=30, interval=0.3, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def endpoint(port=PORT, host=HOST, scheme="http"):
    return f"{scheme}://{host}:{port}"


def minio_client(access=ROOT_USER, secret=ROOT_PASSWORD, port=PORT, host=HOST, session_token=None, region=REGION):
    return Minio(f"{host}:{port}", access_key=access, secret_key=secret, session_token=session_token, secure=False, region=region)


def boto_client(service="s3", access=ROOT_USER, secret=ROOT_PASSWORD, port=PORT, host=HOST, session_token=None, tls=False, **cfg):
    """tls=True 면 HTTPS 노드(08장) 에 자체 서명 CA 로 붙는다."""
    config = Config(signature_version="s3v4", s3={"addressing_style": "path"}, retries=cfg.pop("retries", {"max_attempts": 2}),
                    connect_timeout=10, read_timeout=cfg.pop("read_timeout", 60), **cfg)
    return boto3.client(service, endpoint_url=endpoint(port, host, "https" if tls else "http"), aws_access_key_id=access,
                        aws_secret_access_key=secret, aws_session_token=session_token, region_name=REGION, config=config,
                        verify=str(TLS_CA) if tls else None)


def health(port=PORT, path="live", host=HOST, timeout=3, scheme="http", verify=True):
    return requests.get(f"{endpoint(port, host, scheme)}/minio/health/{path}", timeout=timeout, verify=verify)


def _skip_unless_server(port, hint, host=HOST):
    try:
        r = health(port, host=host)
        assert r.status_code == 200, r.status_code
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"MinIO {host}:{port} 에 접근할 수 없음 ({type(e).__name__}: {e}). minio/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def server():
    _skip_unless_server(PORT, "scripts/up.sh")


@pytest.fixture(scope="session")
def s3(server):
    return minio_client()


@pytest.fixture(scope="session")
def b3(server):
    return boto_client()


# ---- 버킷 ----
def purge_bucket(name, client=None, port=PORT):
    """버전/삭제 마커/미완료 업로드까지 전부 지우고 버킷을 삭제한다. 없으면 조용히 넘어간다."""
    c = client or boto_client(port=port)
    try:
        c.head_bucket(Bucket=name)
    except Exception:  # noqa: BLE001
        return
    try:
        for up in c.list_multipart_uploads(Bucket=name).get("Uploads", []):
            c.abort_multipart_upload(Bucket=name, Key=up["Key"], UploadId=up["UploadId"])
    except Exception:  # noqa: BLE001
        pass
    paginator = c.get_paginator("list_object_versions")
    for _round in range(10):     # 객체 "a" 가 "a/..." 를 목록에서 가리므로(01장) 비어 보일 때까지 반복한다
        deleted = 0
        for page in paginator.paginate(Bucket=name):
            objs = [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
            for i in range(0, len(objs), 1000):
                c.delete_objects(Bucket=name, Delete={"Objects": objs[i:i + 1000], "Quiet": True}, BypassGovernanceRetention=True)
            deleted += len(objs)
        if deleted == 0:
            break
    c.delete_bucket(Bucket=name)


@pytest.fixture(scope="module")
def make_bucket(server):
    """make_bucket(prefix="b", versioning=False, object_lock=False, port=PORT) -> 버킷 이름. 모듈이 끝나면 전부 지운다."""
    made = []

    def make(prefix="b", versioning=False, object_lock=False, port=PORT, client=None):
        name = unique(prefix)
        c = client or boto_client(port=port)
        kw = {"ObjectLockEnabledForBucket": True} if object_lock else {}
        c.create_bucket(Bucket=name, **kw)
        if versioning and not object_lock:
            c.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        made.append((name, c))
        return name

    yield make
    for name, c in reversed(made):
        try:
            purge_bucket(name, client=c)
        except Exception as e:  # noqa: BLE001
            print(f"[cleanup] {name}: {e}")


@pytest.fixture(scope="module")
def bucket(make_bucket):
    return make_bucket()


# ---- 객체 헬퍼 ----
def put(client, bucket, key, data=b"", **kw):
    """str/bytes 를 put_object 한다 (minio-py). kw 는 content_type/metadata/tags/sse 등."""
    if isinstance(data, str):
        data = data.encode()
    return client.put_object(bucket, key, io.BytesIO(data), len(data), **kw)


def get(client, bucket, key, **kw) -> bytes:
    resp = client.get_object(bucket, key, **kw)
    try:
        return resp.read()
    finally:
        resp.close()
        resp.release_conn()


def keys(client, bucket, prefix="", recursive=True, **kw):
    return [o.object_name for o in client.list_objects(bucket, prefix=prefix, recursive=recursive, **kw)]


def remove_all(client, bucket, prefix=""):
    objs = [DeleteObject(o.object_name, o.version_id) for o in client.list_objects(bucket, prefix=prefix, recursive=True, include_version=True)]
    return [e for e in client.remove_objects(bucket, objs)]


# ---- docker / mc ----
def docker(*args, check=True, timeout=120, input=None) -> str:
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 컨테이너를 다룰 수 없음")
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout, input=input)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stdout}\n{r.stderr.strip()}")
    return r.stdout


_aliased = set()


def ensure_alias(container=CONTAINER, alias="local", url=None, user=ROOT_USER, password=ROOT_PASSWORD):
    """컨테이너 안 mc 에 alias 를 한 번만 등록한다. TLS 노드는 자체 서명 CA 를 mc 의 certs/CAs 에 넣고 https 로 붙는다."""
    if (container, alias) not in _aliased:
        if container == TLS_CONTAINER:
            docker("exec", container, "sh", "-c", "mkdir -p /tmp/.mc/certs/CAs && cp /certs/public.crt /tmp/.mc/certs/CAs/learn.crt")
            url = url or "https://127.0.0.1:9000"
        docker("exec", container, "mc", "alias", "set", alias, url or "http://127.0.0.1:9000", user, password)
        _aliased.add((container, alias))


class McError(RuntimeError):
    def __init__(self, args, out, err, code):
        super().__init__(f"$ mc {' '.join(args)} (exit {code})\n{out}\n{err}".strip())
        self.args_, self.out, self.err, self.code = args, out, err, code


def mc(*args, container=CONTAINER, json_out=True, check=True, timeout=120, input=None):
    """컨테이너 안의 mc. `--json` 이면 JSON 라인을 파싱해 목록(한 줄이면 dict) 으로 돌려주고, 아니면 stdout 문자열."""
    ensure_alias(container)
    cmd = ["exec", "-i", container, "mc"] + (["--json"] if json_out else []) + list(args)
    r = subprocess.run(["docker", *cmd], capture_output=True, text=True, timeout=timeout, input=input)
    if json_out:
        lines = [json.loads(l) for l in r.stdout.splitlines() if l.strip()]
        if check and (r.returncode != 0 or any(l.get("status") == "error" for l in lines)):
            raise McError(args, r.stdout, r.stderr, r.returncode)
        return lines[0] if len(lines) == 1 else lines
    if check and r.returncode != 0:
        raise McError(args, r.stdout, r.stderr, r.returncode)
    return r.stdout


def admin(*args, **kw):
    return mc("admin", *args, **kw)


def container_file(path, content, container=CONTAINER):
    """컨테이너 안에 파일을 쓴다 (mc 가 읽을 정책 JSON 등)."""
    docker("exec", "-i", container, "sh", "-c", f"cat > {path}", input=content if isinstance(content, str) else json.dumps(content))
    return path


def policy_create(name, document, container=CONTAINER):
    """IAM 정책을 만든다. document 는 dict."""
    container_file(f"/tmp/{name}.json", document, container=container)
    return admin("policy", "create", "local", name, f"/tmp/{name}.json", container=container)


def config_get(subsystem, container=CONTAINER, target=""):
    """`mc admin config get <subsystem>[:target]` 를 {key: value} 로 돌려준다."""
    r = admin("config", "get", "local", f"{subsystem}:{target}" if target else subsystem, container=container)
    entries = r["config"] if isinstance(r, dict) else r[0]["config"]
    return {kv["key"]: kv["value"] for kv in entries[0]["kv"]}


def xl_meta(bucket, key, container=CONTAINER, data_root="/data"):
    """객체의 xl.meta 를 xl-meta 로 JSON 디코딩한다 (단일 드라이브 기준 경로 /data/<bucket>/<key>/xl.meta)."""
    out = docker("exec", container, "xl-meta", f"{data_root}/{bucket}/{key}/xl.meta")
    # 출력 형식: "<path>\n{...json...}" 또는 json 만
    start = out.index("{")
    return json.loads(out[start:])


def object_dir(bucket, key, data_dir=DATA_DIR) -> Path:
    return data_dir / bucket / key


def restart(container=CONTAINER, port=PORT, host=HOST):
    """컨테이너를 재시작하고 ready 까지 기다린다 (설정 변경 반영용)."""
    docker("restart", container)
    _aliased.discard((container, "local"))
    wait_for(lambda: _ready(port, host), timeout=60, what=f"{container} ready")


def _ready(port=PORT, host=HOST):
    try:
        return health(port, "ready", host=host).status_code == 200
    except Exception:  # noqa: BLE001
        return False


def service_restart(container=CONTAINER, port=PORT):
    """`mc admin service restart` 뒤 ready 까지 기다린다."""
    admin("service", "restart", "local", container=container, check=False)
    time.sleep(1)
    wait_for(lambda: _ready(port), timeout=60, what="service restart 뒤 ready")


# ---- 프로필 서비스 ----
@pytest.fixture(scope="session")
def ec_server():
    _skip_unless_server(EC_PORT, "scripts/up.sh --profile ec")
    return {"port": EC_PORT, "container": EC_CONTAINER}


@pytest.fixture(scope="session")
def cluster():
    for p in CLUSTER_PORTS:
        _skip_unless_server(p, "scripts/up.sh --profile cluster")
    return {"ports": CLUSTER_PORTS, "containers": CLUSTER_CONTAINERS}


@pytest.fixture(scope="session")
def site2():
    _skip_unless_server(SITE2_PORT, "scripts/up.sh --profile site2")
    return {"port": SITE2_PORT, "container": SITE2_CONTAINER}


@pytest.fixture(scope="session")
def rustfs():
    _skip_unless_server(RUSTFS_PORT, "scripts/up.sh --profile rustfs")
    return {"port": RUSTFS_PORT, "container": RUSTFS_CONTAINER}


@pytest.fixture(scope="session")
def tls(server):
    """08장: HTTPS 노드. `scripts/up.sh --profile tls` 로 띄운다 (자체 서명 인증서 `.minio/certs/public.crt`)."""
    try:
        assert TLS_CA.is_file() and health(TLS_PORT, scheme="https", verify=str(TLS_CA)).status_code == 200
    except Exception:  # noqa: BLE001
        pytest.skip(f"TLS 노드 없음 (https://{HOST}:{TLS_PORT}): scripts/up.sh --profile tls")
    return TLS_PORT


# ---------------------------------------------------------------- 09장: 이벤트 알림

def _bridge_gateway():
    """컨테이너가 host.docker.internal(host-gateway) 로 닿는 호스트 IP. 수신기는 이 IP 에만 바인딩한다."""
    if os.environ.get("LEARN_HOST_BIND"):
        return os.environ["LEARN_HOST_BIND"]
    try:
        out = subprocess.run(["docker", "network", "inspect", "bridge", "-f", "{{(index .IPAM.Config 0).Gateway}}"],
                             capture_output=True, text=True, timeout=10)
        if out.returncode == 0 and out.stdout.strip():
            return out.stdout.strip()
    except Exception:  # noqa: BLE001
        pass
    return "0.0.0.0"


HOST_BIND = _bridge_gateway()


class Receiver:
    """webhook 수신기. POST 본문(JSON) 과 헤더를 큐에 모은다. stop()/start() 로 타깃 장애를 흉내 낸다."""

    def __init__(self, port=EVENT_HOOK_PORT, raw_body=False):
        import queue
        self.port, self.events, self.server, self.raw_body = port, queue.Queue(), None, raw_body
        self.start()

    def start(self):
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer
        events = self.events

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                events.put((dict(self.headers), json.loads(body)))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass

        if self.raw_body:
            Handler.do_POST = lambda h: (events.put((dict(h.headers), h.rfile.read(int(h.headers.get("Content-Length", 0))))), h.send_response(200), h.end_headers())
        self.server = HTTPServer((HOST_BIND, self.port), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.server = None

    def raw(self, timeout=1):
        """(헤더, 본문 bytes) 하나. 없으면 None."""
        import queue
        try:
            return self.events.get(timeout=timeout)
        except queue.Empty:
            return None

    def drain(self, bucket, n, timeout=40):
        """bucket 의 이벤트를 n 개 모을 때까지 기다린다 (다른 버킷/옛 큐의 이벤트는 버린다)."""
        import queue
        out, deadline = [], time.monotonic() + timeout
        while time.monotonic() < deadline and len(out) < n:
            try:
                h, e = self.events.get(timeout=1)
            except queue.Empty:
                continue
            if e["Records"][0]["s3"]["bucket"]["name"] == bucket:
                out.append((h, e))
        return out


def _target_config(subsystem, target):
    try:
        return config_get(subsystem, target=target)
    except McError:
        return {}


def ensure_notify_target(subsystem, target, **kv):
    """notify_* 타깃이 원하는 값이 아니면 설정하고 서버를 재시작한다 (타깃은 재시작해야 ARN 이 생긴다). 바꿨으면 True."""
    cur = _target_config(subsystem, target)
    visible = {k: v for k, v in kv.items() if k != "auth_token"}          # 민감 키는 config get 에 안 나온다
    if all(cur.get(k) == v for k, v in visible.items()):
        return False
    admin("config", "set", "local", f"{subsystem}:{target}", *[f"{k}={v}" for k, v in kv.items()])
    service_restart()
    return True


@pytest.fixture(scope="session")
def webhook(server):
    """09장: webhook 타깃 `arn:minio:sqs::learn:webhook` 과 수신기. 설정은 서버에 남겨 둔다 (다음 실행은 재시작 없이 바로 쓴다)."""
    rcv = Receiver()
    ensure_notify_target("notify_webhook", "learn", endpoint=f"http://host.docker.internal:{EVENT_HOOK_PORT}/hook",
                         auth_token="learn-token", queue_dir="/tmp/events", queue_limit="1000")
    yield rcv
    if rcv.server:
        rcv.stop()


@pytest.fixture(scope="session")
def kafka_topic(server):
    """09장: Kafka 타깃 `arn:minio:sqs::learn:kafka`. kafka 주제의 브로커(`kafka/docker-compose.yml`, 네트워크 kafka_default) 가 없으면 skip."""
    from confluent_kafka.admin import AdminClient, NewTopic
    topic = "learn-minio-events"
    try:
        admin_client = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        md = admin_client.list_topics(timeout=5)
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Kafka 브로커 없음 ({KAFKA_BOOTSTRAP}): {e}")
    if topic not in md.topics:
        for f in admin_client.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)]).values():
            f.result(timeout=20)
    r = subprocess.run(["docker", "network", "connect", "kafka_default", CONTAINER], capture_output=True, text=True)
    if r.returncode != 0 and "already exists" not in r.stderr:
        pytest.skip(f"kafka_default 네트워크에 못 붙음: {r.stderr.strip()}")
    ensure_notify_target("notify_kafka", "learn", brokers="kafka:9092", topic=topic, queue_dir="/tmp/events-kafka", queue_limit="1000")
    return topic


def json_stream(text):
    """여러 JSON 객체가 (줄바꿈/들여쓰기 포함으로) 이어진 텍스트를 객체 리스트로 (mc admin trace, audit 배치)."""
    if isinstance(text, bytes):
        text = text.decode()
    dec, i, out = json.JSONDecoder(), 0, []
    while True:
        j = text.find("{", i)
        if j < 0:
            return out
        try:
            obj, end = dec.raw_decode(text, j)
            out.append(obj)
            i = end
        except json.JSONDecodeError:
            i = j + 1


@pytest.fixture(scope="session")
def audit(server):
    """13장: audit webhook 타깃과 수신기(본문 그대로). 설정은 서버에 남겨 둔다."""
    rcv = Receiver(AUDIT_HOOK_PORT, raw_body=True)
    ensure_notify_target("audit_webhook", "learn", endpoint=f"http://host.docker.internal:{AUDIT_HOOK_PORT}/audit",
                         auth_token="audit-token", queue_dir="/tmp/audit", batch_size="1")
    yield rcv
    if rcv.server:
        rcv.stop()
