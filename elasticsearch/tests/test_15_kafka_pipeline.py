"""notes/15-kafka-pipeline.md 의 증거 (kafka 주제의 브로커 127.0.0.1:19092 필요): consumer 배치 → bulk, _id = topic-partition-offset 멱등, 적재 뒤 commit, 재처리 시 중복 없음, DLQ, data stream 엔 create + 409 무시."""
import json
import os
import uuid

import pytest
from elasticsearch import helpers

confluent_kafka = pytest.importorskip("confluent_kafka")
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

BOOTSTRAP = os.environ.get("LEARN_KAFKA_BOOTSTRAP", "127.0.0.1:19092")


@pytest.fixture(scope="module")
def kafka():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 5000})
    try:
        admin.list_topics(timeout=5)
    except KafkaException as e:
        pytest.skip(f"Kafka 브로커 {BOOTSTRAP} 없음 ({e}). kafka/ 에서 `docker compose up -d --wait`")
    created = []

    def topic(partitions=3):
        name = f"learn-es15-{uuid.uuid4().hex[:8]}"
        admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result(timeout=30)
        created.append(name)
        return name

    yield topic
    for f in admin.delete_topics(created, operation_timeout=10).values():
        try:
            f.result(timeout=30)
        except Exception:
            pass


def produce(topic, messages):
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for i, m in enumerate(messages):
        p.produce(topic, key=str(i), value=m if isinstance(m, bytes) else json.dumps(m).encode())
    p.flush(10)


def consume_batch(consumer, max_messages, timeout=10.0):
    msgs = consumer.consume(num_messages=max_messages, timeout=timeout)
    for m in msgs:
        if m.error():
            raise KafkaException(m.error())
    return msgs


def run_pipeline(es, consumer, index, dlq_topic, max_messages, op_type="index"):
    """한 배치: consume → 액션 변환(파싱 실패는 DLQ) → bulk(raise_on_error=False, 실패 항목은 DLQ) → 성공 뒤 commit. 통계를 돌려준다."""
    msgs = consume_batch(consumer, max_messages)
    actions, bad = [], []
    for m in msgs:
        doc_id = f"{m.topic()}-{m.partition()}-{m.offset()}"
        try:
            doc = json.loads(m.value())
            doc["@timestamp"] = "2026-01-01T00:00:00Z"
            actions.append({"_op_type": op_type, "_index": index, "_id": doc_id, "_source": doc, "_msg": m})
        except ValueError as e:
            bad.append((m, f"parse: {e}"))
    msg_by_id = {a["_id"]: a.pop("_msg") for a in actions}
    ok, errors = helpers.bulk(es, actions, raise_on_error=False, refresh=True)
    skipped = 0
    for err in errors:
        item = next(iter(err.values()))
        if op_type == "create" and item["status"] == 409:
            skipped += 1                                                   # 이미 적재된 메시지의 재전달: 성공으로 본다
        else:
            bad.append((msg_by_id[item["_id"]], f"bulk: {item['error']['type']}"))
    dlq = Producer({"bootstrap.servers": BOOTSTRAP})
    for m, reason in bad:
        dlq.produce(dlq_topic, key=m.key(), value=m.value(), headers={"error": reason, "source": f"{m.topic()}/{m.partition()}/{m.offset()}"})
    dlq.flush(10)
    try:
        consumer.commit(asynchronous=False)                                # 적재(와 DLQ 전송)가 끝난 뒤에만 커밋 → at-least-once
    except KafkaException as e:
        if e.args[0].code() != KafkaError._NO_OFFSET:                      # 재전달(seek 뒤) 메시지는 저장 오프셋이 앞으로 안 가서 "새로 커밋할 게 없음"
            raise
    return {"consumed": len(msgs), "indexed": ok, "skipped": skipped, "dlq": len(bad)}


def consumer_for(topic, group):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    return c


def test_idempotent_ids_make_reprocessing_safe(es, kafka, index):
    topic, dlq_topic = kafka(), kafka(1)
    idx = index(prefix="kafka", settings={"number_of_replicas": 0}, mappings={"properties": {"n": {"type": "integer"}, "@timestamp": {"type": "date"}}})
    produce(topic, [{"n": i} for i in range(20)])
    group = f"learn-g-{uuid.uuid4().hex[:8]}"

    c1 = consumer_for(topic, group)
    msgs = consume_batch(c1, 20)
    assert len(msgs) == 20
    helpers.bulk(es, ({"_index": idx, "_id": f"{m.topic()}-{m.partition()}-{m.offset()}", "_source": json.loads(m.value()) | {"@timestamp": "2026-01-01T00:00:00Z"}} for m in msgs), refresh=True)
    assert es.count(index=idx)["count"] == 20
    c1.close()                                                             # commit 없이 죽음 → 다음 consumer 가 처음부터 다시 받는다

    c2 = consumer_for(topic, group)
    stats = run_pipeline(es, c2, idx, dlq_topic, 20)
    assert stats == {"consumed": 20, "indexed": 20, "skipped": 0, "dlq": 0}   # index op: 같은 _id 덮어쓰기(result=updated)
    assert es.count(index=idx)["count"] == 20                              # 중복 없음
    ids = {h["_id"] for h in es.search(index=idx, size=100, source=False)["hits"]["hits"]}
    assert ids == {f"{m.topic()}-{m.partition()}-{m.offset()}" for m in msgs}
    # 커밋된 오프셋 = 파티션 끝
    committed = c2.committed([TopicPartition(topic, p) for p in range(3)], timeout=10)
    assert sum(tp.offset for tp in committed) == 20
    assert all(c2.get_watermark_offsets(tp, timeout=10)[1] == tp.offset for tp in committed)
    assert len(consume_batch(c2, 5, timeout=2)) == 0                        # 더 받을 게 없다
    c2.close()


def test_bad_messages_go_to_dlq_and_batch_still_commits(es, kafka, index):
    topic, dlq_topic = kafka(), kafka(1)
    idx = index(prefix="kafka-dlq", settings={"number_of_replicas": 0}, mappings={"dynamic": "strict", "properties": {"n": {"type": "integer"}, "@timestamp": {"type": "date"}}})
    produce(topic, [{"n": 1}, b"not json {", {"n": "NaN-ish"}, {"n": 2, "extra": "field"}, {"n": 3}])
    c = consumer_for(topic, f"learn-g-{uuid.uuid4().hex[:8]}")
    stats = run_pipeline(es, c, idx, dlq_topic, 5)
    assert stats == {"consumed": 5, "indexed": 2, "skipped": 0, "dlq": 3}
    assert es.count(index=idx)["count"] == 2
    assert len(consume_batch(c, 5, timeout=2)) == 0                        # 실패 메시지도 커밋됐다 (DLQ 로 보냈으니 재처리 안 함)
    c.close()

    d = consumer_for(dlq_topic, f"learn-g-{uuid.uuid4().hex[:8]}")
    dead = consume_batch(d, 3)
    reasons = sorted(dict(m.headers())["error"].decode() for m in dead)
    assert reasons == ["bulk: document_parsing_exception", "bulk: strict_dynamic_mapping_exception", "parse: Expecting value: line 1 column 1 (char 0)"]
    assert all(dict(m.headers())["source"].decode().startswith(topic) for m in dead)   # 원본 위치가 남아 수동 재처리 가능
    d.close()


def test_data_stream_needs_create_and_409_means_already_done(es, kafka):
    topic, dlq_topic = kafka(), kafka(1)
    tag = uuid.uuid4().hex[:6]
    ds, tpl = f"learn-ds15-{tag}", f"learn-ds15-tpl-{tag}"
    es.indices.put_index_template(name=tpl, index_patterns=[ds], data_stream={}, priority=500, template={"settings": {"number_of_replicas": 0}})
    es.indices.create_data_stream(name=ds)
    try:
        produce(topic, [{"n": i} for i in range(10)])
        group = f"learn-g-{uuid.uuid4().hex[:8]}"
        c = consumer_for(topic, group)
        stats = run_pipeline(es, c, ds, dlq_topic, 10, op_type="create")
        assert stats == {"consumed": 10, "indexed": 10, "skipped": 0, "dlq": 0}
        # 커밋은 됐지만 "같은 메시지가 다시 온" 상황을 흉내: 오프셋을 처음으로 되돌려 재소비
        for tp in c.assignment():
            c.seek(TopicPartition(tp.topic, tp.partition, 0))
        stats = run_pipeline(es, c, ds, dlq_topic, 10, op_type="create")
        assert stats == {"consumed": 10, "indexed": 0, "skipped": 10, "dlq": 0}   # data stream 은 index op 불가 → create → 409 = 이미 적재
        assert es.count(index=ds)["count"] == 10
        c.close()
    finally:
        es.indices.delete_data_stream(name=ds)
        es.indices.delete_index_template(name=tpl)
