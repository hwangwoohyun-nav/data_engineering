"""docker-compose.yml 로 띄운 로컬 RabbitMQ(127.0.0.1:19672, 관리 API :19680) 에 붙는 공용 픽스처.

- 브로커가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 브로커는 LEARN_RABBITMQ_HOST/PORT/MGMT_PORT/USER/PASSWORD 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 큐/익스체인지는 `unique("prefix")` 로 `learn-<prefix>-<uuid>` 이름을 만들고, `declare_queue`/`declare_exchange`(모듈 스코프) 가
  만든 것은 모듈이 끝나면 지운다. 한 모듈 안의 테스트는 상태를 공유한다.
- `conn`/`ch` 는 테스트마다 새 연결/채널이다 (채널 오류는 채널을 닫으므로 테스트끼리 섞이지 않게).
- pika 1.5 의 `pika.Connection`(스레드 안전, IOLoop 가 백그라운드 스레드) 을 쓴다. `BlockingConnection` 은 deprecated.
  consumer 콜백은 채널별 워커 스레드에서 돌므로 `consume_n` 은 threading.Event 로 기다린다.
- RabbitMQ 4.4 는 non-durable·non-exclusive(transient) 큐 선언을 기본으로 거부한다(541). `declare_queue` 의 기본은 durable=True.
- 11장은 docker-compose.cluster.yml 의 3 노드(127.0.0.1:29672~29674) 를 `cluster_*` 픽스처로 쓴다.
"""
import os
import shutil
import subprocess
import threading
import time
import uuid

import pika
import pytest
import requests

HOST = os.environ.get("LEARN_RABBITMQ_HOST", "127.0.0.1")
PORT = int(os.environ.get("LEARN_RABBITMQ_PORT", "19672"))
MGMT_PORT = int(os.environ.get("LEARN_RABBITMQ_MGMT_PORT", "19680"))
STREAM_PORT = int(os.environ.get("LEARN_RABBITMQ_STREAM_PORT", "19552"))
MQTT_PORT = int(os.environ.get("LEARN_RABBITMQ_MQTT_PORT", "19883"))
USER = os.environ.get("LEARN_RABBITMQ_USER", "learn")
PASSWORD = os.environ.get("LEARN_RABBITMQ_PASSWORD", "learn-rabbit-pw0")
CONTAINER = os.environ.get("LEARN_RABBITMQ_CONTAINER", "learn-rabbitmq")
VHOST = "/"

CLUSTER_PORTS = [29672, 29673, 29674]
CLUSTER_MGMT_PORTS = [29680, 29681, 29682]
CLUSTER_CONTAINERS = ["learn-rmq1", "learn-rmq2", "learn-rmq3"]


def unique(prefix="q"):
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


def params(port=PORT, vhost=VHOST, user=USER, password=PASSWORD, host=HOST, **kw):
    # 테스트가 멈추지 않게 heartbeat/타임아웃을 짧게. blocked_connection_timeout 은 12장(알람) 에서 다시 본다
    opts = {"heartbeat": 30, "socket_timeout": 10, "connection_attempts": 1} | kw
    return pika.ConnectionParameters(host=host, port=port, virtual_host=vhost,
                                     credentials=pika.PlainCredentials(user, password), **opts)


def connect(timeout=10, **kw):
    return pika.Connection(params(**kw), timeout=timeout)


class Mgmt:
    """management HTTP API 얇은 래퍼. mgmt.get("queues/%2F/name") 처럼 쓴다."""

    def __init__(self, port=MGMT_PORT, user=USER, password=PASSWORD, host=HOST):
        self.base = f"http://{host}:{port}/api/"
        self.s = requests.Session()
        self.s.auth = (user, password)

    def _req(self, method, path, **kw):
        r = self.s.request(method, self.base + path, timeout=30, **kw)
        return r

    def get(self, path, ok=True, **kw):
        r = self._req("GET", path, **kw)
        if ok:
            r.raise_for_status()
            return r.json()
        return r

    def put(self, path, json=None, ok=True):
        r = self._req("PUT", path, json=json or {})
        if ok:
            r.raise_for_status()
        return r

    def post(self, path, json=None, ok=True):
        r = self._req("POST", path, json=json or {})
        if ok:
            r.raise_for_status()
        return r

    def delete(self, path, ok=True, **kw):
        r = self._req("DELETE", path, **kw)
        if ok and r.status_code != 404:
            r.raise_for_status()
        return r

    def queue(self, name, vhost=VHOST):
        return self.get(f"queues/{requests.utils.quote(vhost, safe='')}/{name}")


def _skip_unless_broker(port, mgmt_port, hint):
    try:
        connect(port=port).close()
        Mgmt(port=mgmt_port).get("overview")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"RabbitMQ {HOST}:{port} 에 접근할 수 없음 ({type(e).__name__}: {e}). rabbitmq/ 에서 `{hint}`")


@pytest.fixture(scope="session")
def broker():
    _skip_unless_broker(PORT, MGMT_PORT, "docker compose up -d --wait")


@pytest.fixture(scope="session")
def mgmt(broker):
    return Mgmt()


@pytest.fixture
def conn(broker):
    c = connect()
    yield c
    if c.is_open:
        c.close()


@pytest.fixture
def ch(conn):
    return conn.channel()


@pytest.fixture(scope="module")
def module_conn(broker):
    c = connect()
    yield c
    if c.is_open:
        c.close()


@pytest.fixture(scope="module")
def cleanup(broker, mgmt):
    """모듈이 끝나면 등록된 큐/익스체인지를 관리 API 로 지운다 (채널이 닫혀 있어도 동작하도록)."""
    queues, exchanges = [], []
    yield queues, exchanges
    for vhost, name in queues:
        mgmt.delete(f"queues/{requests.utils.quote(vhost, safe='')}/{name}")
    for vhost, name in exchanges:
        mgmt.delete(f"exchanges/{requests.utils.quote(vhost, safe='')}/{name}")


@pytest.fixture(scope="module")
def declare_queue(module_conn, cleanup):
    """declare_queue(prefix="q", **queue_declare_kwargs) -> 큐 이름. 모듈이 끝나면 지운다."""
    def make(prefix="q", vhost=VHOST, channel=None, durable=True, **kw):
        name = unique(prefix)
        c = channel or module_conn.channel()
        c.queue_declare(queue=name, durable=durable, **kw)
        if channel is None:
            c.close()
        cleanup[0].append((vhost, name))
        return name
    return make


@pytest.fixture(scope="module")
def declare_exchange(module_conn, cleanup):
    """declare_exchange(prefix="x", exchange_type="direct", **kw) -> 익스체인지 이름. 모듈이 끝나면 지운다."""
    def make(prefix="x", exchange_type="direct", vhost=VHOST, channel=None, durable=True, **kw):
        name = unique(prefix)
        c = channel or module_conn.channel()
        c.exchange_declare(exchange=name, exchange_type=exchange_type, durable=durable, **kw)
        if channel is None:
            c.close()
        cleanup[1].append((vhost, name))
        return name
    return make


def publish(ch, routing_key, body, exchange="", **props):
    """bytes/str 본문을 publish. props 는 BasicProperties 인자(delivery_mode, headers, expiration ...)."""
    if isinstance(body, str):
        body = body.encode()
    ch.basic_publish(exchange=exchange, routing_key=routing_key, body=body,
                     properties=pika.BasicProperties(**props) if props else None)


def drain(ch, queue, limit=1000, ack=True):
    """basic_get 으로 큐를 비우고 본문(bytes) 목록을 돌려준다."""
    out = []
    for _ in range(limit):
        method, props, body = ch.basic_get(queue=queue, auto_ack=ack)
        if method is None:
            break
        out.append(body)
    return out


def consume_n(ch, queue, n, timeout=10, auto_ack=True, cancel=True, **kw):
    """basic_consume 으로 n 개를 받아 (method, props, body) 목록을 돌려준다. 콜백은 워커 스레드에서 돈다."""
    got = []
    done = threading.Event()

    def on_msg(c, method, props, body):
        got.append((method, props, body))
        if len(got) >= n:
            done.set()

    tag = ch.basic_consume(queue=queue, on_message_callback=on_msg, auto_ack=auto_ack, **kw)
    done.wait(timeout)
    if cancel and ch.is_open:
        try:
            ch.basic_cancel(tag)
        except Exception:  # noqa: BLE001
            pass
    return got


# ---- 브로커 컨테이너를 다룰 때 ----
def docker(*args, check=True, timeout=120) -> str:
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 브로커 컨테이너를 다룰 수 없음")
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stdout}\n{r.stderr.strip()}")
    return r.stdout


def rabbitmqctl(*args, container=CONTAINER, check=True) -> str:
    return docker("exec", container, "rabbitmqctl", "-q", *args, check=check)


def diagnostics(*args, container=CONTAINER, check=True) -> str:
    return docker("exec", container, "rabbitmq-diagnostics", "-q", *args, check=check)


# ---- 11장 클러스터 ----
@pytest.fixture(scope="session")
def cluster():
    for p, m in zip(CLUSTER_PORTS, CLUSTER_MGMT_PORTS):
        _skip_unless_broker(p, m, "docker compose -f docker-compose.cluster.yml up -d --wait")
    return {"ports": CLUSTER_PORTS, "mgmt_ports": CLUSTER_MGMT_PORTS, "containers": CLUSTER_CONTAINERS}


@pytest.fixture(scope="session")
def cluster_mgmt(cluster):
    return Mgmt(port=CLUSTER_MGMT_PORTS[0])
