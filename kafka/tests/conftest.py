"""docker-compose.yml 로 띄운 로컬 브로커(localhost:19092)에 붙는 공용 픽스처.

- 브로커가 없으면 세션 전체를 skip 한다 (`docker compose up -d --wait` 안내).
- 다른 브로커로 돌리려면 LEARN_KAFKA_BOOTSTRAP 으로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 토픽은 `topic` 픽스처로 만들고 테스트가 끝나면 지운다. 이름에 uuid 를 붙여 모듈/실행 간 충돌을 막는다.
"""
import os
import time
import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("LEARN_KAFKA_BOOTSTRAP", "127.0.0.1:19092")   # localhost 는 ::1 을 먼저 시도해 로그 소음이 난다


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


@pytest.fixture(scope="session")
def admin():
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        client.list_topics(timeout=5)
    except KafkaException as e:
        pytest.skip(f"Kafka 브로커 {BOOTSTRAP} 에 접근할 수 없음 ({e}). kafka/ 에서 `docker compose up -d --wait`")
    return client


@pytest.fixture
def topic(admin):
    """topic(partitions=1, prefix="t", **config) -> 새 토픽 이름. 테스트가 끝나면 지운다."""
    created = []

    def make(partitions=1, replication=1, prefix="t", **config):
        name = f"learn-{prefix}-{uuid.uuid4().hex[:8]}"
        futures = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=replication, config=config)])
        futures[name].result()
        # create 가 돌아와도 메타데이터 전파 전이면 UNKNOWN_TOPIC 이 날 수 있어 보일 때까지 기다린다
        wait_for(lambda: name in admin.list_topics(timeout=5).topics, what=f"토픽 {name} 메타데이터")
        created.append(name)
        return name

    yield make
    if created:
        for f in admin.delete_topics(created, operation_timeout=10).values():
            try:
                f.result()
            except KafkaException:
                pass


def producer_conf(**extra):
    return {"bootstrap.servers": BOOTSTRAP, **extra}


def consumer_conf(group_id=None, **extra):
    return {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id or f"learn-g-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        **extra,
    }


# ---- 브로커 컨테이너 안을 들여다볼 때 (01 세그먼트 파일, 09 compaction) ----
CONTAINER = os.environ.get("LEARN_KAFKA_CONTAINER", "learn-kafka")


def broker_exec(*cmd, check=True) -> str:
    """docker exec 로 브로커 컨테이너 안에서 명령을 실행한다. docker 가 없으면 skip."""
    import shutil
    import subprocess

    if not shutil.which("docker"):
        pytest.skip("docker 가 없어 브로커 컨테이너 안을 볼 수 없음")
    r = subprocess.run(["docker", "exec", CONTAINER, *cmd], capture_output=True, text=True, timeout=60)
    if check and r.returncode != 0:
        raise RuntimeError(f"$ docker exec {CONTAINER} {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout
