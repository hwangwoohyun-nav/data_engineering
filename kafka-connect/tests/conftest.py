"""docker-compose.yml 로 띄운 Kafka Connect(Debezium) 스택에 붙는 공용 픽스처.

- Connect REST(127.0.0.1:18083) 가 없으면 세션 전체를 skip 한다 (`cp .env.example .env && docker compose up -d --wait` 안내).
- 다른 스택은 LEARN_KC_CONNECT_URL / LEARN_KC_BOOTSTRAP / LEARN_KC_PG_* 로 지정한다 (실제 운영 시스템에 절대 돌리지 않는다).
- 모듈마다 `pg` 픽스처가 원천 PostgreSQL(inventory DB) 에 스키마 `learn_NN_<uuid>` 를 만들고 끝나면 CASCADE 로 지운다.
  `connectors` 픽스처로 만든 커넥터는 모듈이 끝나면 지우고, 그 모듈이 남긴 replication slot/publication 도 지운다.
  한 모듈 안의 테스트는 파일 순서대로 실행되며 스키마/커넥터 상태를 공유한다.
- Debezium 이 낸 레코드는 `consume(topic, n)` 으로 처음부터 n 개 읽어 (key, value) JSON 으로 돌려준다 (매번 새 consumer group).
"""
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import psycopg
import pytest
import requests
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parent.parent


def _load_env():
    """`.env` 의 KEY=VALUE 를 환경 변수에 넣는다 (이미 있는 값은 그대로)."""
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


_load_env()

CONNECT_URL = os.environ.get("LEARN_KC_CONNECT_URL", "http://127.0.0.1:18083")
CONNECT2_URL = os.environ.get("LEARN_KC_CONNECT2_URL", "http://127.0.0.1:18084")
CONNECT_EOS_URL = os.environ.get("LEARN_KC_CONNECT_EOS_URL", "http://127.0.0.1:18086")
JOLOKIA_URL = os.environ.get("LEARN_KC_JOLOKIA_URL", "http://127.0.0.1:18778/jolokia")
BOOTSTRAP = os.environ.get("LEARN_KC_BOOTSTRAP", "127.0.0.1:19480")
APICURIO = os.environ.get("LEARN_KC_APICURIO", "http://127.0.0.1:18085")       # Apicurio Registry (03장). Confluent 호환 API 는 APICURIO + "/apis/ccompat/v7"
APICURIO_INTERNAL = "http://apicurio:8080"                                       # Connect 워커가 보는 주소
PG_HOST = os.environ.get("LEARN_KC_PG_HOST", "127.0.0.1")
PG_PORT = int(os.environ.get("LEARN_KC_PG_PORT", "15450"))
SINK_PORT = int(os.environ.get("LEARN_KC_SINK_PORT", "15451"))
PG_PASSWORD = os.environ.get("LEARN_KC_PG_PASSWORD", "")
MYSQL_PORT = int(os.environ.get("LEARN_KC_MYSQL_PORT", "13306"))
MYSQL_ROOT_PASSWORD = os.environ.get("LEARN_KC_MYSQL_ROOT_PASSWORD", "")
MYSQL_DBZ_PASSWORD = os.environ.get("LEARN_KC_MYSQL_DBZ_PASSWORD", "")
# 컨테이너 안에서 Connect 워커가 보는 주소 (커넥터 설정에 들어간다)
PG_INTERNAL = {"hostname": "postgres", "port": "5432"}
SINK_INTERNAL = {"hostname": "sink", "port": "5432"}
MYSQL_INTERNAL = {"hostname": "mysql", "port": "3306"}


def unique(prefix):
    """learn_<prefix>_<uuid8> — 스키마/슬롯/publication 이름에 쓸 수 있게 소문자+밑줄만."""
    return f"learn_{prefix}_{uuid.uuid4().hex[:8]}"


def wait_for(pred, timeout=60, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


# ---------------------------------------------------------------- Kafka Connect REST
class Connect:
    """Kafka Connect REST API 의 얇은 래퍼. 오류 응답은 ConnectError(status, message) 로 던진다."""

    def __init__(self, url):
        self.url = url.rstrip("/")

    def _req(self, method, path, **kw):
        r = requests.request(method, self.url + path, timeout=kw.pop("timeout", 60), **kw)
        if r.status_code >= 400:
            try:
                msg = r.json().get("message", r.text)
            except ValueError:
                msg = r.text
            raise ConnectError(r.status_code, msg)
        if r.status_code == 204 or not r.content:
            return None
        return r.json()

    def get(self, path, **kw):
        return self._req("GET", path, **kw)

    def post(self, path, body=None, **kw):
        return self._req("POST", path, json=body, **kw)

    def put(self, path, body=None, **kw):
        return self._req("PUT", path, json=body, **kw)

    def patch(self, path, body=None, **kw):
        return self._req("PATCH", path, json=body, **kw)

    def delete(self, path, **kw):
        return self._req("DELETE", path, **kw)

    # 커넥터 단위 편의 메서드
    def connectors(self):
        return self.get("/connectors")

    def create(self, name, config):
        return self.post("/connectors", {"name": name, "config": config})

    def config(self, name):
        return self.get(f"/connectors/{name}/config")

    def update(self, name, config):
        return self.put(f"/connectors/{name}/config", config)

    def status(self, name):
        return self.get(f"/connectors/{name}/status")

    def tasks(self, name):
        return self.get(f"/connectors/{name}/tasks")

    def pause(self, name):
        return self.put(f"/connectors/{name}/pause")

    def resume(self, name):
        return self.put(f"/connectors/{name}/resume")

    def stop(self, name):
        return self.put(f"/connectors/{name}/stop")

    def restart(self, name, include_tasks=True, only_failed=False):
        return self.post(f"/connectors/{name}/restart?includeTasks={str(include_tasks).lower()}&onlyFailed={str(only_failed).lower()}")

    def offsets(self, name):
        return self.get(f"/connectors/{name}/offsets")

    def remove(self, name):
        try:
            self.delete(f"/connectors/{name}")
        except ConnectError as e:
            if e.status != 404:
                raise

    def wait_state(self, name, connector="RUNNING", task="RUNNING", tasks=1, timeout=90):
        """커넥터와 태스크가 원하는 상태가 될 때까지 기다리고 status 를 돌려준다."""
        def check():
            try:
                s = self.status(name)
            except ConnectError:
                return None
            ok = s["connector"]["state"] == connector
            if tasks is not None:
                ok = ok and len(s["tasks"]) == tasks
            if task is not None:
                ok = ok and all(t["state"] == task for t in s["tasks"])
            return s if ok else None
        return wait_for(check, timeout=timeout, what=f"{name} connector={connector} tasks={task}")

    def wait_running(self, name, tasks=1, timeout=90):
        return self.wait_state(name, "RUNNING", "RUNNING", tasks, timeout)


class ConnectError(Exception):
    def __init__(self, status, message):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


def connect_available(url=CONNECT_URL):
    try:
        return requests.get(url + "/connectors", timeout=5).status_code == 200
    except requests.RequestException:
        return False


@pytest.fixture(scope="session")
def connect():
    if not connect_available():
        pytest.skip(f"Kafka Connect 가 {CONNECT_URL} 에 없다: cd kafka-connect && cp .env.example .env && docker compose up -d --wait")
    return Connect(CONNECT_URL)


def module_num(request):
    m = re.match(r"test_(\d+)_", request.module.__name__)
    return m.group(1) if m else "xx"


@pytest.fixture(scope="module")
def connectors(connect, request):
    """connectors.create(config, name=None) -> 커넥터 이름. 모듈이 끝나면 전부 지운다 (`connectors.names` 로 목록)."""
    reg = _ConnectorRegistry(connect, module_num(request))
    yield reg
    reg.cleanup()


class _ConnectorRegistry:
    def __init__(self, connect, num):
        self.connect = connect
        self.num = num
        self.names = []

    def create(self, config, name=None, wait=True, tasks=1, timeout=90):
        name = name or f"learn-{self.num}-{uuid.uuid4().hex[:8]}"
        self.connect.create(name, config)
        self.names.append(name)
        if wait:
            self.connect.wait_running(name, tasks=tasks, timeout=timeout)
        return name

    def track(self, name):
        self.names.append(name)
        return name

    def cleanup(self):
        for n in self.names:
            try:
                self.connect.remove(n)
            except Exception:
                pass
        # 삭제가 비동기라 태스크가 슬롯을 놓을 때까지 잠깐 기다린다
        wait_for(lambda: not any(n in self.connect.connectors() for n in self.names), timeout=60, what="커넥터 삭제")


# ---------------------------------------------------------------- 원천 PostgreSQL
def pg_dsn(dbname="inventory", port=PG_PORT, user="postgres", password=None, host=PG_HOST):
    return f"host={host} port={port} dbname={dbname} user={user} password={password or PG_PASSWORD} connect_timeout=5"


def pg_connect(dbname="inventory", port=PG_PORT, autocommit=True, **kw):
    return psycopg.connect(pg_dsn(dbname, port=port, **kw), autocommit=autocommit)


def q(conn, sql, params=None):
    """한 문장을 실행하고 행 리스트(tuple) 를 돌려준다. 결과 집합이 없으면 []."""
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else []


def q1(conn, sql, params=None):
    r = q(conn, sql, params)
    return r[0][0] if r else None


def pg_available(port=PG_PORT, dbname="inventory"):
    try:
        with pg_connect(dbname, port=port) as c:
            return q1(c, "SELECT 1") == 1
    except Exception:
        return False


class PgSchema:
    """모듈 전용 스키마. `pg.schema` 이름, `pg.conn` autocommit 연결, `pg.q()`/`pg.q1()`, `pg.table("t")` -> 'schema.t'."""

    def __init__(self, conn, schema):
        self.conn = conn
        self.schema = schema

    def q(self, sql, params=None):
        return q(self.conn, sql, params)

    def q1(self, sql, params=None):
        return q1(self.conn, sql, params)

    def table(self, name):
        return f"{self.schema}.{name}"

    def slots(self):
        return [r[0] for r in self.q("SELECT slot_name FROM pg_replication_slots")]

    def publications(self):
        return [r[0] for r in self.q("SELECT pubname FROM pg_publication")]


@pytest.fixture(scope="module")
def pg(connect, connectors, request):
    """connectors 에 의존해 두어 커넥터 삭제(슬롯 해제) 가 스키마/슬롯 정리보다 먼저 돌게 한다."""
    if not pg_available():
        pytest.skip(f"원천 PostgreSQL 이 {PG_HOST}:{PG_PORT} 에 없다")
    schema = unique(module_num(request))
    conn = pg_connect()
    q(conn, f"CREATE SCHEMA {schema}")
    s = PgSchema(conn, schema)
    yield s
    tag = schema.split("_", 2)[2]           # uuid 부분. 이 모듈이 만든 슬롯/publication/토픽/스키마 아티팩트는 이름에 uuid 를 품는다
    conn = s.conn                           # 테스트가 DB 를 재시작하고 s.conn 을 갈아 끼웠을 수 있다 (11장)
    if conn.closed or conn.broken:
        conn = pg_connect()
    try:
        _drop_slots_and_pubs(conn, tag)
        q(conn, f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    finally:
        conn.close()
    delete_topics(tag)
    delete_artifacts(tag)


def delete_groups(prefix):
    """이름이 prefix 로 시작하는 소비자 그룹(비어 있는 것) 을 지운다."""
    a = admin()
    names = [g.group_id for g in a.list_consumer_groups().result(timeout=10).valid if g.group_id.startswith(prefix)]
    if names:
        for f in a.delete_consumer_groups(names, request_timeout=20).values():
            try:
                f.result(timeout=30)
            except Exception:
                pass


@pytest.fixture(scope="session", autouse=True)
def _cleanup_reader_groups():
    yield
    try:
        delete_groups("learn-reader-")
    except Exception:
        pass


def delete_topics(tag):
    """이름에 tag 가 든 토픽을 지운다 (커넥터가 만든 데이터/heartbeat/트랜잭션 토픽)."""
    a = admin()
    names = [t for t in a.list_topics(timeout=10).topics if tag in t]
    if names:
        for f in a.delete_topics(names, operation_timeout=10, request_timeout=20).values():
            try:
                f.result(timeout=30)
            except Exception:
                pass


def delete_artifacts(tag):
    """Apicurio Registry 에서 이름에 tag 가 든 아티팩트를 지운다 (03장)."""
    try:
        r = requests.get(APICURIO + "/apis/registry/v3/search/artifacts", params={"limit": 500}, timeout=10)
        for a in r.json().get("artifacts", []):
            if tag in a["artifactId"]:
                requests.delete(APICURIO + f"/apis/registry/v3/groups/{a.get('groupId') or 'default'}/artifacts/{a['artifactId']}", timeout=10)
    except requests.RequestException:
        pass


def _drop_slots_and_pubs(conn, tag):
    """tag 가 든 슬롯/publication 을 지운다. 커넥터를 지운 직후엔 태스크가 아직 걸려 있거나(재시도 대기 중이면 stop 이 느리다) 바로 재접속할 수 있어
    active 백엔드를 끊고 drop 을 성공할 때까지 반복한다."""
    deadline = time.monotonic() + 120
    while True:
        rows = q(conn, "SELECT slot_name, active, active_pid FROM pg_replication_slots WHERE slot_name LIKE %s", (f"%{tag}%",))
        if not rows:
            break
        for (slot, active, pid) in rows:
            if active and pid:
                q(conn, "SELECT pg_terminate_backend(%s)", (pid,))
            try:
                q(conn, "SELECT pg_drop_replication_slot(%s)", (slot,))
            except psycopg.Error:
                pass
        if time.monotonic() > deadline:
            raise AssertionError(f"슬롯을 지우지 못했다: {rows}")
        time.sleep(1)
    for (pub,) in q(conn, "SELECT pubname FROM pg_publication WHERE pubname LIKE %s", (f"%{tag}%",)):
        q(conn, f"DROP PUBLICATION IF EXISTS {pub}")


def pg_connector(pg, tables=None, prefix=None, slot=None, publication=None, **extra):
    """Debezium PostgreSQL 커넥터 설정. 모듈 스키마만 캡처하고 토픽/슬롯/publication 이름에 모듈 uuid 를 넣는다.

    tables: 테이블 이름 목록 (None 이면 스키마 전체 = schema.include.list). 토픽은 <prefix>.<schema>.<table>.
    """
    tag = pg.schema
    conf = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": PG_INTERNAL["hostname"],
        "database.port": PG_INTERNAL["port"],
        "database.user": "postgres",
        "database.password": PG_PASSWORD,
        "database.dbname": "inventory",
        "topic.prefix": prefix or tag,
        "plugin.name": "pgoutput",
        "slot.name": slot or tag,
        "publication.name": publication or f"pub_{tag}",
        "publication.autocreate.mode": "filtered",
        # 브로커가 auto.create 를 껐으므로 커넥터가 토픽을 만든다 (Connect topic.creation, KIP-158)
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": "1",
    }
    if tables is None:
        conf["schema.include.list"] = tag
    else:
        conf["table.include.list"] = ",".join(f"{tag}.{t}" for t in tables)
    conf.update({k.replace("__", "."): v for k, v in extra.items()})
    return conf


# ---------------------------------------------------------------- Kafka 소비
def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 10000})


def topics():
    return set(admin().list_topics(timeout=10).topics)


def wait_topic(name, timeout=60):
    return wait_for(lambda: name in topics(), timeout=timeout, what=f"토픽 {name}")


def _decode(b, raw):
    if b is None:
        return None
    if raw:
        return b
    return json.loads(b)


def consume(topic, n, timeout=60, raw=False, group=None, messages=False, partition=None):
    """토픽 처음부터 n 개를 읽어 [(key, value), ...] 로 돌려준다 (JSON 파싱, tombstone 은 value None).

    n 개가 timeout 안에 안 오면 AssertionError. messages=True 면 Message 객체 그대로 (헤더/파티션/오프셋 확인용).
    """
    wait_topic(topic, timeout=timeout)
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group or f"learn-reader-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    if partition is None:
        c.subscribe([topic])
    else:
        c.assign([TopicPartition(topic, partition, 0)])
    out = []
    deadline = time.monotonic() + timeout
    try:
        while len(out) < n and time.monotonic() < deadline:
            m = c.poll(1.0)
            if m is None:
                continue
            if m.error():
                raise KafkaException(m.error())
            out.append(m if messages else (_decode(m.key(), raw), _decode(m.value(), raw)))
    finally:
        c.close()
    assert len(out) >= n, f"{topic} 에서 {timeout}s 안에 {n}개를 못 읽음 (읽은 것 {len(out)}개)"
    return out


def consume_all(topic, quiet=5, timeout=60, raw=False, messages=False):
    """토픽 처음부터 '더 이상 안 올 때까지'(quiet 초 동안 새 메시지 없음) 읽는다. 개수를 모를 때."""
    wait_topic(topic, timeout=timeout)
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"learn-reader-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    c.subscribe([topic])
    out, last = [], time.monotonic()
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and time.monotonic() - last < quiet:
            m = c.poll(0.5)
            if m is None:
                continue
            if m.error():
                raise KafkaException(m.error())
            out.append(m if messages else (_decode(m.key(), raw), _decode(m.value(), raw)))
            last = time.monotonic()
    finally:
        c.close()
    return out


def payload(value):
    """JsonConverter(schemas.enable=true) 의 {"schema":..., "payload":...} 에서 payload 만. 스키마 없는 JSON 이면 그대로."""
    if isinstance(value, dict) and set(value) == {"schema", "payload"}:
        return value["payload"]
    return value


def events(topic, n, timeout=60):
    """Debezium 엔벨로프 payload 만 n 개: [(key_payload, value_payload), ...]."""
    return [(payload(k), payload(v)) for k, v in consume(topic, n, timeout=timeout)]


# ---------------------------------------------------------------- docker
def docker(*args, check=True, timeout=120):
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stderr.strip()}")
    return r.stdout


def compose(*args, check=True, timeout=300):
    """kafka-connect/ 에서 docker compose 를 실행한다 (프로필 띄우기, 워커 재시작 등)."""
    r = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker compose {' '.join(args)}\n{r.stderr.strip()}")
    return r.stdout


def connect_logs(container="learn-kc-connect", since=None, tail=None):
    args = ["logs"]
    if since:
        args += ["--since", since]
        tail = tail or 50000                # since 만 주면 docker 가 로그 파일 전체를 훑어 몇 분이 걸린다 (워커 로그는 세션 동안 수백 MB). tail 을 같이 주면 뒤에서 N 줄만 본다
    if tail:
        args += ["--tail", str(tail)]
    r = subprocess.run(["docker", *args, container], capture_output=True, text=True)
    return r.stdout + r.stderr


def worker_logs(since=None, tail=None):
    """모든 워커(connect, 떠 있으면 connect-2) 의 로그. 태스크가 어느 워커에 배정됐는지 모를 때 (12장 scale 프로필이 떠 있으면 로그가 갈린다)."""
    return "\n".join(connect_logs(c, since=since, tail=tail) for c in ("learn-kc-connect", "learn-kc-connect-2"))


# ---------------------------------------------------------------- 원천 MySQL (08장)
class MySqlDb:
    """모듈 전용 MySQL 데이터베이스. `my.db`, `my.q()`, `my.table("t")` -> 'db.t'."""

    def __init__(self, conn, db):
        self.conn = conn
        self.db = db

    def q(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []

    def q1(self, sql, params=None):
        r = self.q(sql, params)
        return r[0][0] if r else None

    def table(self, name):
        return f"{self.db}.{name}"


@pytest.fixture(scope="module")
def mysql(connect, request):
    import pymysql
    try:
        conn = pymysql.connect(host="127.0.0.1", port=MYSQL_PORT, user="root", password=MYSQL_ROOT_PASSWORD, autocommit=True, connect_timeout=5)
    except Exception as e:
        pytest.skip(f"원천 MySQL 이 127.0.0.1:{MYSQL_PORT} 에 없다: {e}")
    db = unique(module_num(request))
    my = MySqlDb(conn, db)
    my.q(f"CREATE DATABASE {db}")
    yield my
    tag = db.split("_", 2)[2]
    try:
        my.q(f"DROP DATABASE IF EXISTS {db}")
    finally:
        conn.close()
    delete_topics(tag)
    delete_artifacts(tag)


def mysql_connector(my, tables=None, prefix=None, server_id=None, **extra):
    """Debezium MySQL 커넥터 설정. 토픽 <prefix>.<db>.<table>, schema history 토픽 <prefix>.history."""
    tag = my.db
    conf = {
        "connector.class": "io.debezium.connector.mysql.MySqlConnector",
        "tasks.max": "1",
        "database.hostname": MYSQL_INTERNAL["hostname"],
        "database.port": MYSQL_INTERNAL["port"],
        "database.user": "debezium",
        "database.password": MYSQL_DBZ_PASSWORD,
        "database.server.id": str(server_id or (184000 + int(uuid.uuid4().hex[:4], 16) % 1000)),
        "topic.prefix": prefix or tag,
        "database.include.list": tag,
        "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
        "schema.history.internal.kafka.topic": f"{prefix or tag}.history",
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": "1",
    }
    if tables is not None:
        conf["table.include.list"] = ",".join(f"{tag}.{t}" for t in tables)
    conf.update({k.replace("__", "."): v for k, v in extra.items()})
    return conf


# ---------------------------------------------------------------- 싱크 PostgreSQL (09장)
@pytest.fixture(scope="module")
def sink(connect, request):
    """싱크 DB 의 모듈 전용 스키마. 원천 `pg` 와 같은 PgSchema API."""
    import psycopg
    try:
        conn = psycopg.connect(host=PG_HOST, port=SINK_PORT, dbname="sinkdb", user="postgres", password=PG_PASSWORD, autocommit=True, connect_timeout=5)
    except Exception as e:
        pytest.skip(f"싱크 PostgreSQL 이 {PG_HOST}:{SINK_PORT} 에 없다: {e}")
    schema = unique(module_num(request))
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
    s = PgSchema(conn, schema)
    yield s
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    conn.close()


def jdbc_sink(topics, sink_schema, **extra):
    """Debezium JDBC sink 설정. 토픽 → sinkdb.<sink_schema>.<table>."""
    conf = {
        "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
        "tasks.max": "1",
        "topics": ",".join(topics) if isinstance(topics, (list, tuple)) else topics,
        "connection.url": f"jdbc:postgresql://{SINK_INTERNAL['hostname']}:{SINK_INTERNAL['port']}/sinkdb",
        "connection.username": "postgres",
        "connection.password": PG_PASSWORD,
        "insert.mode": "upsert",
        "delete.enabled": "true",
        "primary.key.mode": "record_key",
        "schema.evolution": "basic",
        "collection.name.format": f"{sink_schema}.${{source.table}}" if "collection.name.format" not in {k.replace("__", ".") for k in extra} else None,
    }
    conf = {k: v for k, v in conf.items() if v is not None}
    conf.update({k.replace("__", "."): v for k, v in extra.items()})
    return conf
