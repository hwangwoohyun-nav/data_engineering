"""notes/00-setup.md 의 증거. compose 스택(브로커·Connect 워커·Apicurio·원천 PG/MySQL·싱크 PG) 이 학습에 필요한 상태인지.

Connect 는 자기 상태(커넥터 설정/오프셋/상태) 를 DB 가 아니라 Kafka 의 compacted 내부 토픽 3개에 둔다.
"""
import pymysql
import pytest
import requests
from confluent_kafka.admin import AdminClient, ConfigResource

from conftest import (APICURIO, BOOTSTRAP, JOLOKIA_URL, MYSQL_PORT, MYSQL_ROOT_PASSWORD, SINK_PORT, pg_available, pg_connect, q, q1)


def test_worker_root_reports_kafka_version_and_cluster(connect):
    root = connect.get("/")
    assert root["version"] == "4.4.0"                       # Connect 런타임은 Kafka 배포본의 일부 (Debezium 이미지가 Kafka 4.4.0 을 동봉)
    assert len(root["commit"]) == 16
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    cluster = admin.describe_cluster(request_timeout=10).result()
    assert root["kafka_cluster_id"] == cluster.cluster_id   # 워커가 붙은 브로커 = 우리 브로커
    assert len(cluster.nodes) == 1


def test_internal_topics_are_compacted(connect):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    internal = {"_learn_connect_configs": 1, "_learn_connect_offsets": 25, "_learn_connect_statuses": 5}
    for name, partitions in internal.items():
        assert name in md.topics, name
        assert len(md.topics[name].partitions) == partitions     # 기본 파티션 수: configs 1(순서 보장), offsets 25, statuses 5
    configs = admin.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, n) for n in internal])
    for res, fut in configs.items():
        entries = fut.result(timeout=10)
        assert entries["cleanup.policy"].value == "compact"      # 마지막 값만 남으면 되는 KV 저장소이므로 compact
    # 브로커는 토픽을 저절로 만들지 않는다. 그래도 Connect 는 내부 토픽을 AdminClient 로 직접 만들었다.
    broker = admin.describe_configs([ConfigResource(ConfigResource.Type.BROKER, "1")])
    entries = list(broker.values())[0].result(timeout=10)
    assert entries["auto.create.topics.enable"].value == "false"


def test_connector_plugins_include_debezium_sources_jdbc_sink_and_smts(connect):
    plugins = connect.get("/connector-plugins")              # 기본: 커넥터만
    by_class = {p["class"]: p for p in plugins}
    assert by_class["io.debezium.connector.postgresql.PostgresConnector"]["type"] == "source"
    assert by_class["io.debezium.connector.mysql.MySqlConnector"]["version"] == "3.8.0.Final"
    assert by_class["io.debezium.connector.jdbc.JdbcSinkConnector"]["type"] == "sink"
    assert by_class["org.apache.kafka.connect.mirror.MirrorSourceConnector"]["version"] == "4.4.0"   # Kafka 자체 커넥터(MirrorMaker 2) 도 플러그인
    assert all(p["type"] in ("source", "sink") for p in plugins)

    everything = connect.get("/connector-plugins?connectorsOnly=false")   # KIP-769: 컨버터/SMT/predicate 까지
    types = {p["type"] for p in everything}
    assert types == {"source", "sink", "converter", "header_converter", "transformation", "predicate"}
    classes = {p["class"] for p in everything}
    assert "org.apache.kafka.connect.json.JsonConverter" in classes
    assert "io.apicurio.registry.utils.converter.AvroConverter" in classes           # Debezium 이미지의 Avro 컨버터는 Apicurio (Confluent 것 아님)
    assert "io.confluent.connect.avro.AvroConverter" not in classes
    assert {"io.debezium.transforms.ExtractNewRecordState", "io.debezium.transforms.Filter", "io.debezium.transforms.outbox.EventRouter",
            "org.apache.kafka.connect.transforms.RegexRouter", "org.apache.kafka.connect.transforms.predicates.TopicNameMatches"} <= classes


def test_worker_admin_endpoints(connect):
    loggers = connect.get("/admin/loggers")                   # 런타임 로그 레벨 조회/변경 (12장)
    assert "io.debezium.connector.postgresql.PostgresConnector" in loggers
    assert connect.get("/admin/loggers/root")["level"] == "INFO"   # 목록에 root 가 있을 수도 없을 수도 있다(첫 기동 땐 없었다). 단건 조회는 항상 된다
    jolokia = requests.get(JOLOKIA_URL + "/version", timeout=10).json()
    assert jolokia["value"]["config"]["agentType"] == "jvm"  # JMX 를 HTTP 로 (12장 메트릭)


def test_apicurio_registry_is_up_with_confluent_compat_api():
    info = requests.get(APICURIO + "/apis/registry/v3/system/info", timeout=10).json()
    assert info["version"] == "3.4.1"
    assert requests.get(APICURIO + "/apis/ccompat/v7/subjects", timeout=10).status_code == 200   # Confluent Schema Registry 호환 API


def test_source_postgres_is_ready_for_logical_decoding():
    if not pg_available():
        pytest.skip("원천 PostgreSQL 없음")
    with pg_connect() as c:
        assert q1(c, "SHOW wal_level") == "logical"              # 논리 디코딩의 전제 (postgres 주제 12장)
        assert int(q1(c, "SHOW max_replication_slots")) >= 10
        assert q1(c, "SHOW max_slot_wal_keep_size") == "1GB"      # 커넥터가 오래 멈춰도 WAL 이 디스크를 다 먹지 않게 (05장)
        assert q1(c, "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'learn_%'") == 0   # 테스트가 만든 슬롯은 남아 있지 않다
        assert q1(c, "SELECT rolreplication FROM pg_roles WHERE rolname = 'debezium'") is True
        assert q1(c, "SELECT count(*) FROM inventory.products") == 3
        assert q1(c, "SELECT current_setting('server_version_num')::int / 10000") == 19
    with pg_connect("sinkdb", port=SINK_PORT) as s:
        assert q1(s, "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'") == 0   # 싱크는 비어 있다 (09장이 채운다)


def test_source_mysql_has_row_binlog_and_gtid():
    try:
        conn = pymysql.connect(host="127.0.0.1", port=MYSQL_PORT, user="root", password=MYSQL_ROOT_PASSWORD, connect_timeout=5)
    except pymysql.err.OperationalError as e:
        pytest.skip(f"원천 MySQL 없음: {e}")
    with conn, conn.cursor() as cur:
        def var(name):
            cur.execute(f"SHOW VARIABLES LIKE '{name}'")
            return cur.fetchone()[1]
        assert var("log_bin") == "ON"
        assert var("binlog_format") == "ROW"                   # 문장이 아니라 바뀐 행을 기록해야 CDC 가 된다
        assert var("binlog_row_image") == "FULL"               # before/after 전체 이미지
        assert var("gtid_mode") == "ON"
        assert var("version").startswith("9.7.")
        cur.execute("SHOW GRANTS FOR 'debezium'@'%'")
        grants = " ".join(r[0] for r in cur.fetchall())
        for priv in ("SELECT", "RELOAD", "SHOW DATABASES", "REPLICATION SLAVE", "REPLICATION CLIENT", "LOCK TABLES"):
            assert priv in grants, priv
        cur.execute("SELECT count(*) FROM inventory.products")
        assert cur.fetchone()[0] == 3
