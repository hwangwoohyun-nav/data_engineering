"""notes/11-routine-load.md 의 증거. Kafka 토픽을 FE 가 상주 잡으로 끊임없이 소비하는 Routine Load: 생성/진행 상황, 오류 행 → PAUSED, PAUSE/RESUME/ALTER/STOP, JSON."""
import json
import time
import uuid

import pytest

from conftest import rows, scalar, sql, wait_for

BOOTSTRAP = "127.0.0.1:19092"          # kafka 주제의 브로커 (호스트에서)
BROKER_IN_DOCKER = "kafka:9092"        # 같은 브로커를 StarRocks 컨테이너가 보는 주소 (docker-compose 의 kafka_default 네트워크)


@pytest.fixture(scope="module")
def kafka():
    pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient
    adm = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 3000})
    try:
        adm.list_topics(timeout=5)
    except Exception as e:
        pytest.skip(f"kafka 브로커 없음 ({BOOTSTRAP}): {e}")
    return adm


@pytest.fixture(scope="module")
def topic(kafka):
    from confluent_kafka.admin import NewTopic
    name = f"learn-sr-{uuid.uuid4().hex[:8]}"
    kafka.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])[name].result(timeout=30)
    yield name
    kafka.delete_topics([name])


@pytest.fixture(scope="module")
def produce(kafka):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": BOOTSTRAP})

    def _produce(topic, *values):
        for v in values:
            p.produce(topic, value=v.encode())
        p.flush(10)
    return _produce


def job(conn, name):
    return rows(conn, f"SHOW ALL ROUTINE LOAD FOR {name}")[0]        # ALL: STOPPED/CANCELLED 도 보인다


def stat(conn, name):
    return json.loads(job(conn, name)["Statistic"])


def wait_loaded(conn, name, n, timeout=120):
    return wait_for(lambda: stat(conn, name)["loadedRows"] >= n or None, timeout=timeout, interval=1, what=f"{name} loadedRows>={n}")


def test_routine_load_consumes_csv_continuously(conn, db, topic, produce):
    sql(conn, "CREATE TABLE t (id INT NOT NULL, name VARCHAR(10), v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")
    produce(topic, *[f"{i},v{i},{i * 10}" for i in range(5)])                                   # 잡 생성 전에 쓴 메시지
    sql(conn, f"""CREATE ROUTINE LOAD rl1 ON t
        COLUMNS TERMINATED BY ",", COLUMNS (id, name, v)
        PROPERTIES ("desired_concurrent_number" = "1", "max_batch_interval" = "5", "format" = "csv")
        FROM KAFKA ("kafka_broker_list" = "{BROKER_IN_DOCKER}", "kafka_topic" = "{topic}",
                    "property.kafka_default_offsets" = "OFFSET_BEGINNING")""")                   # 기본은 OFFSET_END (생성 이후 메시지만)
    wait_loaded(conn, "rl1", 5)
    j = job(conn, "rl1")
    assert j["State"] == "RUNNING" and j["DataSourceType"] == "KAFKA" and j["CurrentTaskNum"] == "1"
    assert json.loads(j["DataSourceProperties"])["currentKafkaPartitions"] == "0,1"              # 파티션 자동 발견
    assert json.loads(j["CustomProperties"])["group.id"].startswith("rl1_")                      # consumer group 은 잡 이름 + uuid
    assert rows(conn, "SELECT * FROM t ORDER BY id") == [{"id": i, "name": f"v{i}", "v": i * 10} for i in range(5)]
    produce(topic, "5,v5,50", "6,v6,60")                                                          # 잡이 돌고 있는 동안 추가
    wait_loaded(conn, "rl1", 7)
    assert scalar(conn, "SELECT count(*) FROM t") == 7
    progress = json.loads(job(conn, "rl1")["Progress"])
    assert set(progress) == {"0", "1"} and sum(int(o) for o in progress.values()) == 7 - 2      # 파티션별 "마지막으로 소비한 오프셋" (0부터) 이라 합은 메시지 수 - 파티션 수


def test_error_row_pauses_job_but_good_rows_in_the_batch_are_loaded(conn, db, topic, produce):
    produce(topic, "7,v7,70", "bad,row", "8,v8,80")                                               # 열 수가 안 맞는 행 하나
    j = wait_for(lambda: (lambda j: j if j["State"] == "PAUSED" else None)(job(conn, "rl1")), timeout=120, interval=1, what="PAUSED")
    s = json.loads(j["Statistic"])
    assert s["errorRows"] == 1 and s["loadedRows"] == 9 and s["totalRows"] == 10                 # max_error_number 기본 0: 오류 1건이면 PAUSED, 같은 배치의 정상 행은 적재됨
    assert "Current error rows: 1 is more than max error num: 0" in j["ReasonOfStateChanged"]
    assert j["TrackingSQL"].startswith("select tracking_log from information_schema.load_tracking_logs where job_id=")
    assert "8040/api/_load_error_log" in j["ErrorLogUrls"]                                        # BE 내부 포트라 호스트에선 TrackingSQL 로
    assert "bad,row" in scalar(conn, j["TrackingSQL"])


def test_pause_resume_alter_stop(conn, db, topic, produce):
    produce(topic, "9,v9,90")
    time.sleep(3)
    assert scalar(conn, "SELECT count(*) FROM t") == 9                                            # PAUSED 동안은 안 먹는다
    sql(conn, "ALTER ROUTINE LOAD FOR rl1 PROPERTIES ('desired_concurrent_number' = '2', 'max_error_number' = '100')")   # PAUSED 상태에서만 바꿀 수 있다
    sql(conn, "RESUME ROUTINE LOAD FOR rl1")
    wait_loaded(conn, "rl1", 10)
    j = job(conn, "rl1")
    assert j["State"] == "RUNNING"
    assert json.loads(j["JobProperties"])["maxErrorNum"] == "100"
    wait_for(lambda: scalar(conn, "SELECT count(*) FROM t") == 10 or None, timeout=30, what="publish")   # 오류 행 다음 오프셋부터 이어서 (재처리 없음)
    assert j["CurrentTaskNum"] == "1"                                                             # 실제 병렬도 = min(살아있는 BE 1, 파티션 2, desired 2)
    sql(conn, "PAUSE ROUTINE LOAD FOR rl1")
    assert job(conn, "rl1")["State"] == "PAUSED"
    with pytest.raises(Exception, match="Could not transform PAUSED to PAUSED"):
        sql(conn, "PAUSE ROUTINE LOAD FOR rl1")
    sql(conn, "STOP ROUTINE LOAD FOR rl1")
    assert job(conn, "rl1")["State"] == "STOPPED"                                                 # 되살릴 수 없다
    with pytest.raises(Exception, match="no running job named rl1"):
        rows(conn, "SHOW ROUTINE LOAD FOR rl1")                                                   # ALL 없이는 STOPPED 잡이 안 보인다
    with pytest.raises(Exception):
        sql(conn, "RESUME ROUTINE LOAD FOR rl1")


def test_json_format_with_jsonpaths(conn, db, topic, produce):
    sql(conn, "CREATE TABLE ev (id INT NOT NULL, city VARCHAR(10), temp INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)")
    sql(conn, f"""CREATE ROUTINE LOAD rl2 ON ev
        COLUMNS (id, city, temp)
        PROPERTIES ("format" = "json", "jsonpaths" = "[\\"$.id\\", \\"$.loc.city\\", \\"$.temp\\"]", "strip_outer_array" = "true",
                    "max_batch_interval" = "5", "desired_concurrent_number" = "1", "pause_on_fatal_parse_error" = "true")
        FROM KAFKA ("kafka_broker_list" = "{BROKER_IN_DOCKER}", "kafka_topic" = "{topic}")""")   # 오프셋 기본값: 지금부터 (OFFSET_END)
    wait_for(lambda: job(conn, "rl2")["State"] == "RUNNING" or None, timeout=60, interval=1, what="rl2 RUNNING")
    time.sleep(3)
    produce(topic, json.dumps([{"id": 2, "loc": {"city": "busan"}, "temp": 7, "extra": True}, {"id": 3, "loc": {"city": "jeju"}, "temp": 9}]))   # 배열 메시지 = 2행
    wait_for(lambda: scalar(conn, "SELECT count(*) FROM ev") == 2 or None, timeout=120, interval=1, what="json rows")
    assert rows(conn, "SELECT * FROM ev ORDER BY id") == [{"id": 2, "city": "busan", "temp": 7}, {"id": 3, "city": "jeju", "temp": 9}]   # 중첩 경로, 여분 키 무시
    assert stat(conn, "rl2")["totalRows"] == 2                                                    # 앞 테스트의 CSV 11 건은 안 읽었다 (OFFSET_END)
    produce(topic, json.dumps({"id": 1, "loc": {"city": "seoul"}, "temp": 3}))                   # strip_outer_array=true 인데 객체 하나
    j = wait_for(lambda: (lambda j: j if j["State"] == "PAUSED" else None)(job(conn, "rl2")), timeout=120, interval=1, what="rl2 PAUSED")
    assert "errCode = 5611" in j["ReasonOfStateChanged"] and "the value should be array type with strip_outer_array=true" in j["ReasonOfStateChanged"]
    sql(conn, "STOP ROUTINE LOAD FOR rl2")


def test_fatal_parse_error_without_pause_property_aborts_tasks_forever(conn, db, topic, produce):
    """같은 토픽(객체 메시지가 남아 있음) 을 pause_on_fatal_parse_error 없이 읽으면 태스크만 계속 실패하고 잡은 RUNNING."""
    sql(conn, f"""CREATE ROUTINE LOAD rl3 ON ev
        COLUMNS (id, city, temp)
        PROPERTIES ("format" = "json", "jsonpaths" = "[\\"$.id\\", \\"$.loc.city\\", \\"$.temp\\"]", "strip_outer_array" = "true",
                    "max_batch_interval" = "5", "desired_concurrent_number" = "1")
        FROM KAFKA ("kafka_broker_list" = "{BROKER_IN_DOCKER}", "kafka_topic" = "{topic}", "property.kafka_default_offsets" = "OFFSET_BEGINNING")""")
    j = wait_for(lambda: (lambda j: j if json.loads(j["Statistic"])["abortedTaskNum"] >= 2 else None)(job(conn, "rl3")), timeout=120, interval=1, what="aborted tasks")
    assert j["State"] == "RUNNING" and json.loads(j["Statistic"])["loadedRows"] == 0 and j["ReasonOfStateChanged"] == ""   # 멈추지도 나아가지도 않는다
    assert "previous task aborted because of parse error" in j["OtherMsg"]
    sql(conn, "STOP ROUTINE LOAD FOR rl3")
