"""docker-compose.yml 로 띄운 로컬 브로커(127.0.0.1:19092)에 붙는 공용 픽스처.

- 브로커가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 브로커로 돌리려면 LEARN_KAFKA_BOOTSTRAP 으로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 토픽은 `topic` 픽스처로 만들고 테스트가 끝나면 지운다. 이름에 uuid 를 붙여 모듈/실행 간 충돌을 막는다.
- 05~06장은 docker-compose.cluster.yml 의 3 브로커 클러스터(127.0.0.1:29092~29094)를 `cluster_admin`/`cluster_topic` 으로 쓴다.
"""
import os
import shutil
import subprocess
import time
import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("LEARN_KAFKA_BOOTSTRAP", "127.0.0.1:19092")   # localhost 는 ::1 을 먼저 시도해 로그 소음이 난다
CLUSTER_BOOTSTRAP = os.environ.get("LEARN_KAFKA_CLUSTER_BOOTSTRAP", "127.0.0.1:29092,127.0.0.1:29093,127.0.0.1:29094")
CONTAINER = os.environ.get("LEARN_KAFKA_CONTAINER", "learn-kafka")
SCHEMA_REGISTRY = os.environ.get("LEARN_SCHEMA_REGISTRY", "http://127.0.0.1:18081")


def wait_for(pred, timeout=30, interval=0.5, what="condition"):
    """pred() 가 참(truthy)을 돌려줄 때까지 기다렸다가 그 값을 돌려준다."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"{timeout}s 안에 '{what}' 이 되지 않음. 마지막 값: {last!r}")


def wait_value(fn, pred, timeout=30, interval=0.5, what="condition"):
    """fn() 의 값이 pred(값) 을 만족할 때까지 기다렸다가 그 값을 돌려준다. (조건식 안의 := 는 평가 순서 때문에 쓰지 않는다)"""
    def check():
        v = fn()
        return (True, v) if pred(v) else None
    return wait_for(check, timeout=timeout, interval=interval, what=what)[1]


def _admin_or_skip(bootstrap, hint):
    # 메타데이터 갱신 주기(기본 5분)를 줄인다: 브로커를 죽이는 05장에서 죽은 노드를 컨트롤러로 계속 기억하면 요청이 전부 타임아웃 난다
    client = AdminClient({"bootstrap.servers": bootstrap, "topic.metadata.refresh.interval.ms": 2000, "socket.timeout.ms": 10000})
    try:
        client.list_topics(timeout=5)
    except KafkaException as e:
        pytest.skip(f"Kafka 브로커 {bootstrap} 에 접근할 수 없음 ({e}). kafka/ 에서 `{hint}`")
    return client


def _topic_factory(admin, default_replication, bootstrap):
    created = []

    def make(partitions=1, replication=default_replication, prefix="t", **config):
        name = f"learn-{prefix}-{uuid.uuid4().hex[:8]}"
        futures = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=replication, config=config)])
        futures[name].result()
        # create 가 돌아와도 메타데이터 전파 전이면 UNKNOWN_TOPIC 이 날 수 있어 보일 때까지 기다린다
        wait_for(lambda: name in admin.list_topics(timeout=5).topics, what=f"토픽 {name} 메타데이터")
        created.append(name)
        return name

    yield make
    if created:
        # 삭제는 새 클라이언트로: 테스트가 브로커를 죽였다 살린 뒤라면 기존 클라이언트의 메타데이터가 낡아 있을 수 있다
        cleaner = AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 10000})
        for f in cleaner.delete_topics(created, operation_timeout=10, request_timeout=20).values():
            try:
                f.result(timeout=30)
            except Exception:
                pass


@pytest.fixture(scope="session")
def admin():
    return _admin_or_skip(BOOTSTRAP, "docker compose up -d --wait")


@pytest.fixture
def topic(admin):
    """topic(partitions=1, prefix="t", **config) -> 새 토픽 이름. 테스트가 끝나면 지운다."""
    yield from _topic_factory(admin, default_replication=1, bootstrap=BOOTSTRAP)


@pytest.fixture(scope="session")
def cluster_admin():
    return _admin_or_skip(CLUSTER_BOOTSTRAP, "docker compose -f docker-compose.cluster.yml up -d --wait")


@pytest.fixture(scope="session")
def schema_registry():
    """10장: Schema Registry 클라이언트. 서비스가 없으면 skip."""
    from confluent_kafka.schema_registry import SchemaRegistryClient

    client = SchemaRegistryClient({"url": SCHEMA_REGISTRY})
    try:
        client.get_subjects()
    except Exception as e:
        pytest.skip(f"Schema Registry {SCHEMA_REGISTRY} 에 접근할 수 없음 ({e}). kafka/ 에서 `docker compose up -d --wait`")
    return client


@pytest.fixture
def cluster_topic(cluster_admin):
    """3 브로커 클러스터용. 기본 replication_factor=3."""
    yield from _topic_factory(cluster_admin, default_replication=3, bootstrap=CLUSTER_BOOTSTRAP)


def producer_conf(bootstrap=None, **extra):
    return {"bootstrap.servers": bootstrap or BOOTSTRAP, **extra}


def consumer_conf(group_id=None, bootstrap=None, **extra):
    return {
        "bootstrap.servers": bootstrap or BOOTSTRAP,
        "group.id": group_id or f"learn-g-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        **extra,
    }


# ---- 브로커 컨테이너를 다룰 때 (01 세그먼트 파일, 05 브로커 죽이기, 09 compaction) ----
def docker(*args, check=True, timeout=60) -> str:
    """docker CLI 를 실행한다. docker 가 없으면 skip."""
    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 브로커 컨테이너를 다룰 수 없음")
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker {' '.join(args)}\n{r.stderr.strip()}")
    return r.stdout


def broker_exec(*cmd, container=CONTAINER, check=True) -> str:
    """브로커 컨테이너 안에서 명령을 실행한다."""
    return docker("exec", container, *cmd, check=check)
