"""notes/16-kafka-data-prepper.md 의 증거: Kafka consumer → bulk 적재(topic-partition-offset 을 _id 로 재처리해도 중복 없음, index vs create), Data Prepper kafka source → processor → opensearch sink, Elasticsearch 와의 API 차이."""
import json
import os
import pathlib
import socket
import subprocess
import time
import uuid

import pytest
import requests
from opensearchpy import TransportError
from opensearchpy.helpers import bulk

from conftest import PASSWORD, ROOT, wait_for

KAFKA = os.environ.get("LEARN_KAFKA_BOOTSTRAP", "127.0.0.1:19092")
PREPPER_TOPIC = "learn-prepper"
PREPPER_INDEX = "learn-prepper-sink"


def kafka_up():
    try:
        with socket.create_connection((KAFKA.split(":")[0], int(KAFKA.split(":")[1])), timeout=2):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def kafka():
    if not kafka_up():
        pytest.skip(f"Kafka 브로커 {KAFKA} 가 없다 (kafka 주제의 docker compose up -d)")
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": KAFKA})
    made = []

    def topic(name, partitions=2):
        from confluent_kafka.admin import NewTopic
        if name not in admin.list_topics(timeout=10).topics:
            list(admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)]).values())[0].result(timeout=30)
            made.append(name)
        return name
    yield admin, topic
    if made:
        for f in admin.delete_topics(made).values():
            f.result(timeout=30)


def produce(n_msgs, topic, key=None):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": KAFKA})
    for m in n_msgs:
        p.produce(topic, key=key(m) if key else None, value=json.dumps(m).encode())
    p.flush(30)


def consume_batch(topic, group, max_msgs, timeout=20):
    """earliest 부터 읽어 (topic, partition, offset, value) 목록을 돌려주고 오프셋을 커밋한다."""
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, deadline = [], time.time() + timeout
    while len(out) < max_msgs and time.time() < deadline:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        out.append((msg.topic(), msg.partition(), msg.offset(), json.loads(msg.value())))
    if out:
        c.commit(asynchronous=False)                                                                     # 읽은 게 없으면 커밋할 오프셋도 없다(_NO_OFFSET)
    c.close()
    return out


def test_consumer_to_bulk_idempotent(osc, index, kafka):
    """메시지의 (topic, partition, offset) 을 _id 로 쓰면 at-least-once 로 두 번 읽어도 문서는 한 벌이다. index 는 버전만 올리고(updated), create 는 409 를 돌려줘 중복을 셀 수 있다."""
    _, topic = kafka
    t = topic(f"learn-os-{uuid.uuid4().hex[:8]}")
    name = index("kafka", settings={"number_of_replicas": 0})
    produce([{"n": i, "msg": f"hello {i}"} for i in range(20)], t)
    group = f"learn-os-{uuid.uuid4().hex[:8]}"
    msgs = consume_batch(t, group, 20)
    assert len(msgs) == 20 and {m[1] for m in msgs} == {0, 1}
    actions = [{"_index": name, "_id": f"{tp}-{p}-{o}", "_source": {**v, "kafka": {"partition": p, "offset": o}}} for tp, p, o, v in msgs]
    ok, errors = bulk(osc, actions, refresh="wait_for")
    assert (ok, errors) == (20, [])
    assert osc.count(index=name)["count"] == 20
    # 커밋 전에 죽었다고 치고 같은 메시지를 다시 처리 (새 그룹으로 earliest 부터)
    again = consume_batch(t, f"{group}-replay", 20)
    assert [m[:3] for m in again] == [m[:3] for m in msgs] or sorted(m[:3] for m in again) == sorted(m[:3] for m in msgs)
    ok, errors = bulk(osc, [{**a} for a in actions], refresh="wait_for")
    assert (ok, errors) == (20, []) and osc.count(index=name)["count"] == 20                             # 중복 없음
    assert osc.get(index=name, id=actions[0]["_id"])["_version"] == 2                                    # 대신 버전이 오른다 (updated)
    ok, errors = bulk(osc, [{**a, "_op_type": "create"} for a in actions], refresh="wait_for", raise_on_error=False)
    assert ok == 0 and len(errors) == 20 and all(e["create"]["status"] == 409 for e in errors)             # create 는 있으면 409 → 재처리를 셀 수 있다
    assert osc.get(index=name, id=actions[0]["_id"])["_version"] == 2
    # 같은 그룹으로 다시 읽으면 커밋 뒤라 새 메시지만
    assert consume_batch(t, group, 1, timeout=3) == []


def render_prepper():
    tpl = (ROOT / "prepper" / "pipelines.yaml.template").read_text()
    out = ROOT / ".opensearch" / "prepper" / "pipelines.yaml"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(tpl.replace("__PASSWORD__", PASSWORD))
    return out


@pytest.fixture(scope="module")
def prepper(osc, kafka):
    """pipelines.yaml 을 렌더링하고 Data Prepper 컨테이너를 띄운다. 끝나면 컨테이너·sink 인덱스를 지운다."""
    if subprocess.run(["docker", "image", "inspect", "opensearchproject/data-prepper:2.17.1"], capture_output=True).returncode != 0:
        pytest.skip("Data Prepper 이미지가 없다 (docker pull opensearchproject/data-prepper:2.17.1)")
    _, topic = kafka
    topic(PREPPER_TOPIC, partitions=1)
    osc.indices.delete(index=PREPPER_INDEX, ignore_unavailable=True)
    render_prepper()
    compose = ["docker", "compose", "--profile", "prepper"]
    subprocess.run(compose + ["up", "-d", "--no-deps", "data-prepper"], cwd=ROOT, check=True, capture_output=True, timeout=120)
    try:
        def listed():
            try:
                return requests.get("http://127.0.0.1:14900/list", timeout=2).status_code == 200
            except requests.ConnectionError:                                                            # 기동 중엔 연결 거부/리셋
                return False
        wait_for(listed, timeout=180, interval=2, what="Data Prepper 기동")
        yield
    finally:
        subprocess.run(compose + ["rm", "-sf", "data-prepper"], cwd=ROOT, capture_output=True, timeout=120)
        osc.indices.delete(index=PREPPER_INDEX, ignore_unavailable=True)


def test_data_prepper_kafka_to_opensearch(osc, kafka, prepper):
    """Data Prepper: kafka source(json) → add_entries/rename_keys/date → opensearch sink(document_id 로 멱등). 코드 없이 YAML 만으로 파이프라인."""
    assert requests.get("http://127.0.0.1:14900/list").json() == {"pipelines": [{"name": "kafka-to-opensearch"}]}
    batch = uuid.uuid4().hex[:8]
    events = [{"id": f"{batch}-{i}", "msg": f"event {i}", "level": "info" if i % 2 else "error"} for i in range(5)]
    produce(events, PREPPER_TOPIC)
    wait_for(lambda: osc.indices.exists(index=PREPPER_INDEX) and osc.count(index=PREPPER_INDEX, body={"query": {"prefix": {"id.keyword": batch}}})["count"] == 5,
             timeout=90, interval=2, what="sink 적재")
    doc = osc.get(index=PREPPER_INDEX, id=f"{batch}-0")["_source"]                                        # document_id: ${/id}
    assert doc["message"] == "event 0" and "msg" not in doc                                               # rename_keys
    assert doc["pipeline"] == "data-prepper" and doc["level"] == "error" and "@timestamp" in doc           # add_entries, date
    produce(events, PREPPER_TOPIC)                                                                        # 같은 id 재전송 → 덮어쓰기, 중복 없음
    wait_for(lambda: osc.get(index=PREPPER_INDEX, id=f"{batch}-0")["_version"] >= 2, timeout=60, interval=2, what="재전송 반영")
    osc.indices.refresh(index=PREPPER_INDEX)
    assert osc.count(index=PREPPER_INDEX, body={"query": {"prefix": {"id.keyword": batch}}})["count"] == 5
    metrics = requests.get("http://127.0.0.1:14900/metrics/prometheus").text
    assert "kafka_to_opensearch_opensearch_bulkRequestNumberOfRetries" in metrics or "kafka_to_opensearch_opensearch_documentsSuccess" in metrics
    sent = [float(l.split()[-1]) for l in metrics.splitlines() if l.startswith("kafka_to_opensearch_opensearch_documentsSuccess_total")]
    assert sent and sent[0] >= 10


def test_opensearch_vs_elasticsearch_api_surface(osc):
    """같은 뿌리(ES 7.10.2) 지만 식별자와 플러그인 경로가 다르다: distribution=opensearch, X-Pack 경로 없음, _plugins/* 네임스페이스."""
    info = osc.info()
    assert info["version"]["distribution"] == "opensearch" and info["version"]["number"].startswith("3.")
    assert info["version"]["minimum_wire_compatibility_version"] == "2.19.0" and info["version"]["lucene_version"].startswith("10.")
    assert info["tagline"] == "The OpenSearch Project: https://opensearch.org/"
    with pytest.raises(TransportError) as e:                                                              # ES 의 X-Pack 경로는 없다
        osc.http.get("/_xpack")
    assert e.value.status_code in (400, 404)
    with pytest.raises(TransportError) as e:
        osc.http.get("/_security/user")
    assert e.value.status_code in (400, 404)
    assert "UP" == osc.http.get("/_plugins/_security/health")["status"]                                   # 같은 기능이 _plugins 아래
    assert {"opensearch-security", "opensearch-knn", "opensearch-sql", "opensearch-ml", "opensearch-neural-search", "opensearch-index-management", "opensearch-alerting"} <= {p["component"] for p in osc.cat.plugins(format="json")}
    # 1.x/2.x 의 호환 모드(7.10.2 로 보고, 옛 ES 클라이언트용) 는 3.x 에서 제거됐다
    with pytest.raises(TransportError) as e:
        osc.cluster.put_settings(body={"persistent": {"compatibility.override_main_response_version": True}})
    assert "not recognized" in e.value.info["error"]["reason"]
