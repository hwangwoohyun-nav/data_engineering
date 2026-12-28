"""notes/11-errors-dlq-heartbeat.md 의 증거. errors.tolerance 와 DLQ(싱크 전용), FAILED 태스크 재시작, DB 재시작 뒤 재연결, heartbeat 로 슬롯 전진.

모듈 공용: 원천 테이블 people(name NULL 한 행), filler(publication 밖), hb(heartbeat 용). DB 재시작 테스트는 마지막.
"""
import datetime
import json
import time

import pytest
from confluent_kafka import Producer

import conftest
from conftest import consume, consume_all, docker, events, jdbc_sink, payload, pg_connector, topics, wait_for, wait_topic


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


GROOVY_NPE = {                                                                           # name 이 NULL 인 행에서 NullPointerException
    "transforms": "f", "transforms.f.type": "io.debezium.transforms.Filter", "transforms.f.language": "jsr223.groovy",
    "transforms.f.condition": "value.after.name.length() > 0", "transforms.f.null.handling.mode": "drop"}


@pytest.fixture(scope="module")
def tables(pg):
    pg.q(f"CREATE TABLE {pg.table('people')} (id int PRIMARY KEY, name text)")
    pg.q(f"INSERT INTO {pg.table('people')} VALUES (1, 'ann'), (2, NULL), (3, 'cat')")
    pg.q(f"CREATE TABLE {pg.table('filler')} (v text)")
    pg.q(f"CREATE TABLE {pg.table('hb')} (id int PRIMARY KEY, ts timestamptz)")
    return True


def test_source_transform_error_fails_task_by_default(connectors, connect, pg, tables):
    name = connectors.create(_conf(pg, "strict", ["people"], **GROOVY_NPE), wait=False)
    s = connect.wait_state(name, connector="RUNNING", task="FAILED")
    assert "NullPointerException" in s["tasks"][0]["trace"] and "Filter" in s["tasks"][0]["trace"]        # errors.tolerance=none(기본): 레코드 하나가 태스크를 세운다
    assert "Cannot invoke method length() on null object" in s["tasks"][0]["trace"]
    assert _topic(pg, "strict", "people") not in topics() or len(consume_all(_topic(pg, "strict", "people"), quiet=2)) <= 1


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_errors_tolerance_all_skips_bad_records_on_source(connectors, pg, tables):
    t0 = now_iso()
    connectors.create(_conf(pg, "tolerant", ["people"], **GROOVY_NPE, **{"errors.tolerance": "all", "errors.log.enable": "true", "errors.log.include.messages": "true"}))
    ids = sorted(v["after"]["id"] for _, v in events(_topic(pg, "tolerant", "people"), 2))
    assert ids == [1, 3]                                                                                  # NULL 행은 조용히 건너뛰고 나머지는 흐른다
    time.sleep(2)
    assert len(consume_all(_topic(pg, "tolerant", "people"), quiet=2)) == 2
    logs = conftest.worker_logs(since=t0)                                                               # 전체 스위트에선 로그가 길어 tail 로는 놓친다 → since
    assert "Error encountered in task" in logs and "Executing stage 'TRANSFORMATION'" in logs             # errors.log.enable: 어떤 단계(TRANSFORMATION) 에서 어떤 레코드가 버려졌는지 로그
    assert "errors.deadletterqueue" not in _conf(pg, "x", ["people"])                                      # 소스엔 DLQ 가 없다 (설정해도 무시된다)


def test_restart_only_failed_task_after_fixing_config(connectors, connect, pg, tables):
    name = connectors.create(_conf(pg, "fix", ["people"], **GROOVY_NPE), wait=False)
    connect.wait_state(name, connector="RUNNING", task="FAILED")
    connect.restart(name, include_tasks=True, only_failed=True)                                          # 원인을 안 고치고 재시작하면
    s = connect.wait_state(name, connector="RUNNING", task="FAILED")                                     # 다시 FAILED (같은 레코드에서)
    assert "NullPointerException" in s["tasks"][0]["trace"]
    conf = _conf(pg, "fix", ["people"])                                                                  # SMT 를 빼고
    connect.put(f"/connectors/{name}/config", conf)                                                      # PUT config → 커넥터/태스크 재시작
    connect.wait_running(name, timeout=90)
    ids = [payload(v)["after"]["id"] for _, v in consume_all(_topic(pg, "fix", "people"), quiet=4)]
    assert ids == [1, 1, 1, 2, 3]                                                                          # 실패한 두 번의 시도가 각각 id=1 을 내보낸 뒤 죽었다 → 스냅샷이 처음부터 다시 돌며 중복(at-least-once)


def test_sink_dlq_receives_poison_record_with_context_headers(connectors, connect, pg, sink, tables):
    src = connectors.create(_conf(pg, "dlq", ["people"]))
    topic = _topic(pg, "dlq", "people")
    consume(topic, 3)
    p = Producer({"bootstrap.servers": conftest.BOOTSTRAP})
    p.produce(topic, key=None, value=b'{"not": "an envelope"}')                                          # schemas.enable=true 인 JsonConverter 가 못 읽는 레코드 (schema/payload 없음)
    p.flush(10)
    pg.q(f"INSERT INTO {pg.table('people')} VALUES (4, 'dan')")                                           # 독 뒤의 정상 레코드

    strict = connectors.create(jdbc_sink(topic, sink.schema, collection__name__format=f"{sink.schema}.people_strict"), wait=False)
    s = connect.wait_state(strict, connector="RUNNING", task="FAILED", timeout=120)
    assert "DataException" in s["tasks"][0]["trace"] and "schema" in s["tasks"][0]["trace"].lower()      # 기본: 독 레코드에서 태스크 FAILED, 뒤 레코드도 막힌다
    assert sink.q1("SELECT to_regclass(%s)", (sink.table("people_strict"),)) is None                     # 같은 poll 배치의 앞 3건도 못 들어갔다: 배치를 통째로 변환한 뒤 put() 하므로
    connect.remove(strict)

    dlq = f"{pg.schema}_dlq.dead"
    tolerant = connectors.create(jdbc_sink(topic, sink.schema, collection__name__format=f"{sink.schema}.people_tolerant", **{
        "errors.tolerance": "all", "errors.log.enable": "true",
        "errors.deadletterqueue.topic.name": dlq, "errors.deadletterqueue.topic.replication.factor": "1",
        "errors.deadletterqueue.context.headers.enable": "true"}))
    wait_for(lambda: sink.q1("SELECT to_regclass(%s)", (sink.table("people_tolerant"),)) and sink.q1(f"SELECT count(*) FROM {sink.table('people_tolerant')}") == 4, timeout=90, what="4 rows past the poison")
    m = consume(dlq, 1, messages=True, raw=True)[0]
    assert m.value() == b'{"not": "an envelope"}'                                                         # 원본 바이트 그대로 DLQ 로
    h = {k: v.decode() if v else v for k, v in m.headers()}
    assert h["__connect.errors.topic"] == topic and h["__connect.errors.partition"] == "0"
    assert h["__connect.errors.connector.name"] == tolerant and h["__connect.errors.task.id"] == "0"
    assert h["__connect.errors.stage"] == "VALUE_CONVERTER" and h["__connect.errors.class.name"] == "org.apache.kafka.connect.json.JsonConverter"
    assert h["__connect.errors.exception.class.name"] == "org.apache.kafka.connect.errors.DataException"
    assert "schema" in h["__connect.errors.exception.message"].lower() and "JsonConverter" in h["__connect.errors.exception.stacktrace"]
    assert int(h["__connect.errors.offset"]) == 3                                                         # 토픽에서의 위치 (r 3건 다음)


def test_errant_record_reporter_sends_put_failures_to_dlq_too(connectors, connect, pg, sink, tables):
    """errors.* 는 컨버터/SMT 단계뿐 아니라, 싱크 커넥터가 ErrantRecordReporter(KIP-610) 를 쓰면 put()(DB 쓰기) 실패도 DLQ 로 보내고 계속 간다.
    Debezium JDBC sink 가 그렇다: 제약 위반 행 하나만 DLQ 로, 나머지는 들어간다."""
    topic = _topic(pg, "dlq", "people")
    sink.q(f"CREATE TABLE {sink.table('people_notnull')} (id int PRIMARY KEY, name text NOT NULL)")      # name NULL(id 2) 이 들어갈 수 없는 테이블
    dlq = f"{pg.schema}_dlq.dead2"
    t0 = now_iso()
    name = connectors.create(jdbc_sink(topic, sink.schema, collection__name__format=f"{sink.schema}.people_notnull", schema__evolution="none", **{
        "errors.tolerance": "all", "errors.log.enable": "true",
        "errors.deadletterqueue.topic.name": dlq, "errors.deadletterqueue.topic.replication.factor": "1",
        "errors.deadletterqueue.context.headers.enable": "true"}))
    wait_for(lambda: sink.q(f"SELECT id FROM {sink.table('people_notnull')} ORDER BY 1") == [(1,), (3,), (4,)], timeout=90, what="rows 1,3,4")
    assert connect.status(name)["tasks"][0]["state"] == "RUNNING"
    dead = consume(dlq, 2, messages=True, raw=True)                                                       # 독 레코드(VALUE_CONVERTER) + id 2 (TASK_PUT)
    stages = {dict(m.headers())["__connect.errors.stage"].decode(): m for m in dead}
    assert set(stages) == {"VALUE_CONVERTER", "TASK_PUT"}
    put = stages["TASK_PUT"]
    h = {k: v.decode() if v else v for k, v in put.headers()}
    assert payload(json.loads(put.value()))["after"] == {"id": 2, "name": None}                           # 원본 레코드 그대로
    assert h["__connect.errors.class.name"] == "org.apache.kafka.connect.sink.SinkTask"
    assert h["__connect.errors.exception.message"] == "Failed to flush records for table(s) 'people_notnull'"   # 메시지는 겉 예외만; 원인(not-null) 은 stacktrace 헤더/로그에
    assert "violates not-null constraint" in h["__connect.errors.exception.stacktrace"]
    logs = conftest.worker_logs(since=t0)
    assert "Batch entry 0 INSERT INTO" in logs and "Executing stage 'TASK_PUT'" in logs                   # 배치가 실패하자 한 건씩 다시 써서 범인만 골라냈다


def test_heartbeat_topic_and_action_query_advance_slot_without_captured_changes(connectors, pg, tables):
    hb, filler = pg.table("hb"), pg.table("filler")
    name = connectors.create(_conf(pg, "hb", ["people", "hb"], heartbeat__interval__ms="2000",
                                   heartbeat__action__query=f"INSERT INTO {hb} (id, ts) VALUES (1, now()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts"))
    hb_topic = f"__debezium-heartbeat.{pg.schema}_hb"
    recs = consume(hb_topic, 2)
    assert all(payload(k) == {"serverName": f"{pg.schema}_hb"} for k, _ in recs)                          # 토픽 __debezium-heartbeat.<prefix>, 키 serverName
    assert all(set(payload(v)) == {"ts_ms"} for _, v in recs) and payload(recs[0][1])["ts_ms"] < payload(recs[1][1])["ts_ms"]
    assert len(events(_topic(pg, "hb", "hb"), 2)) >= 2                                                    # action query 의 UPSERT 가 captured 테이블 이벤트로 흐른다

    def lag():
        return pg.q1("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = %s", (f"{pg.schema}_hb",))
    wait_for(lambda: lag() < 1_000_000, timeout=30, what="slot caught up")
    pg.q(f"INSERT INTO {filler} SELECT repeat('x', 1000) FROM generate_series(1, 20000)")                 # publication 밖 20MB
    assert lag() > 20_000_000
    wait_for(lambda: lag() < 1_000_000, timeout=30, what="slot advanced by heartbeat only")                # captured 테이블을 손대지 않아도 heartbeat 가 확인 LSN 을 끌고 간다 (05장과 대비)


def test_source_reconnects_after_database_restart(connectors, connect, pg, tables):
    name = connectors.create(_conf(pg, "reconn", ["people"]))
    consume(_topic(pg, "reconn", "people"), 4)
    docker("restart", "learn-kc-postgres")
    wait_for(lambda: "healthy" in docker("inspect", "-f", "{{.State.Health.Status}}", "learn-kc-postgres"), timeout=120, what="postgres healthy")
    pg.conn = conftest.pg_connect()                                                                       # 테스트 쪽 연결도 끊겼다
    wait_for(lambda: pg.q1("SELECT active FROM pg_replication_slots WHERE slot_name = %s", (f"{pg.schema}_reconn",)) is True, timeout=120, what="slot active again")   # 커넥터가 재접속 (retriable → 재시작)
    s = connect.status(name)
    assert s["tasks"][0]["state"] == "RUNNING"                                                            # FAILED 로 가지 않았다
    pg.q(f"INSERT INTO {pg.table('people')} VALUES (5, 'eve')")
    assert events(_topic(pg, "reconn", "people"), 5)[-1][1]["after"]["id"] == 5
    logs = conftest.worker_logs(tail=3000)
    assert "Going to restart connector after" in logs or "retriable" in logs.lower()                      # Debezium 이 retriable 예외로 보고 스스로 재시작
