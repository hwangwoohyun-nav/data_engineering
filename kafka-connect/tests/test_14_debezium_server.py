"""notes/14-debezium-server.md 의 증거. Kafka Connect 없이 Debezium Server(Quarkus) 가 PG 변경을 HTTP sink 로 보낸다.

모듈 공용: 호스트의 테스트 HTTP 서버(:18099) 가 POST 를 모은다. 컨테이너 learn-kc-debezium-server 는 이 모듈이 띄우고 끝나면 지운다 (슬롯 dbz_server, 오프셋 볼륨 포함).
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import conftest
from conftest import compose, docker, payload, wait_for

RECEIVED = []
PORT = 18099


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        RECEIVED.append({"path": self.path, "headers": dict(self.headers), "body": body})
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):
        pass


def start_http():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def server_logs(tail=400):
    return docker("logs", "--tail", str(tail), "learn-kc-debezium-server", check=False)


def events(n, timeout=60):
    wait_for(lambda: len(RECEIVED) >= n, timeout=timeout, what=f"HTTP 이벤트 {n}개 (지금 {len(RECEIVED)})")
    return [payload(json.loads(r["body"])) for r in RECEIVED]


@pytest.fixture(scope="module")
def http():
    srv = start_http()
    yield srv
    srv.shutdown()


@pytest.fixture(scope="module")
def server(pg, http):
    if not docker("images", "-q", "quay.io/debezium/server:3.8.0.Final", check=False).strip():
        pytest.skip("quay.io/debezium/server:3.8.0.Final 이미지가 없다")
    pg.q(f"CREATE TABLE {pg.table('items')} (id int PRIMARY KEY, name text)")
    pg.q(f"INSERT INTO {pg.table('items')} VALUES (0, 'pre-existing')")                                 # snapshot.mode=no_data → 안 보낸다
    compose("--profile", "server", "rm", "-sf", "debezium-server", check=False)
    compose("--profile", "server", "up", "-d", "debezium-server")
    wait_for(lambda: "Processing messages" in server_logs(2000), timeout=180, what="Debezium Server 기동")
    yield "learn-kc-debezium-server"
    compose("--profile", "server", "rm", "-sfv", "debezium-server", check=False)
    docker("volume", "rm", "kafka-connect_dbz-server-data", check=False)
    with pg.conn.cursor() as cur:
        cur.execute("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'dbz_server' AND active")
        cur.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'dbz_server'")
        cur.execute("DROP PUBLICATION IF EXISTS dbz_server_pub")


def test_server_runs_without_kafka_and_owns_a_slot(pg, server):
    assert pg.q1("SELECT plugin FROM pg_replication_slots WHERE slot_name = 'dbz_server' AND active") == "pgoutput"
    assert pg.q("SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'dbz_server_pub'") == [(pg.schema, "items")]   # filtered autocreate
    logs = server_logs(2000)
    assert "HttpChangeConsumer" in logs and "Using sink URL: http://host.docker.internal:18099/events" in logs   # sink = http consumer
    assert "Starting Debezium Engine" in logs and "Quarkus" in logs                                         # Quarkus 앱 안의 Debezium Engine (워커/그룹/리밸런스 없음)
    assert "bootstrap.servers = [localhost:9092]" in logs and "kafka:9092" not in logs                     # 엔진이 Connect 의 WorkerConfig 를 재사용해 기본값 덤프가 찍히지만 실제 Kafka 연결은 없다
    assert "/debezium/data/offsets.dat" in logs or "FileOffsetBackingStore" in logs                        # 오프셋은 파일


def test_changes_are_posted_as_debezium_envelopes(pg, server):
    pg.q(f"INSERT INTO {pg.table('items')} VALUES (1, 'one')")
    pg.q(f"UPDATE {pg.table('items')} SET name = 'uno' WHERE id = 1")
    pg.q(f"DELETE FROM {pg.table('items')} WHERE id = 1")
    evs = events(3)
    assert [e["op"] for e in evs[:3]] == ["c", "u", "d"]                                                   # 스냅샷 없이 스트리밍만 (no_data), 레코드마다 POST 하나
    assert evs[0]["after"] == {"id": 1, "name": "one"} and evs[0]["source"]["connector"] == "postgresql" and evs[0]["source"]["name"] == "dbzserver"
    r = RECEIVED[0]
    hdrs = {k.lower(): v for k, v in r["headers"].items()}
    assert r["path"] == "/events" and hdrs["content-type"].startswith("application/json")                 # 헤더 이름은 소문자로 온다 (Java HttpClient, HTTP/2 업그레이드 시도 포함)
    assert "ce-" not in " ".join(r["headers"]).lower()                                                     # CloudEvents 가 아니라 평범한 JSON (format.value=cloudevents 로 바꿀 수 있다)
    assert "schema" in json.loads(r["body"])                                                               # json 포맷 기본: Connect 스키마 포함 (debezium.format.value.schemas.enable=false 로 끔)
    time.sleep(3)
    assert len(RECEIVED) == 3                                                                              # tombstone 도 없다 (tombstones 는 Kafka compaction 용; HTTP sink 는 null 값을 안 보낸다)


def test_offsets_survive_restart_from_file(pg, server):
    off = docker("exec", server, "sh", "-c", "od -An -c /debezium/data/offsets.dat | head -3; stat -c %s /debezium/data/offsets.dat")
    assert "254 355" in off and "java.util.HashMap" in off.replace(" ", "").replace("\n", "") and int(off.strip().splitlines()[-1]) > 0                                   # 자바 직렬화(매직 0xACED) 된 Map<byte[],byte[]>; 사람이 읽을 수 없다 → 편집 대신 삭제(재스냅샷) 또는 Java 로 수정
    docker("stop", server)
    pg.q(f"INSERT INTO {pg.table('items')} VALUES (2, 'while-down')")
    docker("start", server)
    n = len(RECEIVED)
    evs = events(n + 1, timeout=180)
    assert evs[-1]["op"] == "c" and evs[-1]["after"]["id"] == 2                                            # 파일 오프셋 + 슬롯에서 이어받아 다운타임 변경을 보낸다
    time.sleep(3)
    assert [e["op"] for e in events(n + 1)] == ["c", "u", "d", "c"]                                        # 중복 없음


def test_http_sink_retries_until_endpoint_is_back(pg, server, http):
    http.shutdown(); http.server_close()                                                                   # 엔드포인트 다운
    pg.q(f"INSERT INTO {pg.table('items')} VALUES (3, 'during-outage')")
    wait_for(lambda: "Failed to publish event" in server_logs() or "retry" in server_logs().lower(), timeout=60, what="retry 로그")
    time.sleep(5)
    assert len(RECEIVED) == 4
    srv = start_http()                                                                                     # 60초 안에 복구 (debezium.sink.http.retries=60, interval 1000ms)
    try:
        evs = events(5, timeout=90)
        assert evs[-1]["after"]["id"] == 3                                                                 # 재시도 끝에 전달. 재시도가 바닥나면 엔진이 멈춘다(프로세스 종료 → 재시작 뒤 오프셋부터)
        assert pg.q1("SELECT active FROM pg_replication_slots WHERE slot_name = 'dbz_server'") is True
    finally:
        srv.shutdown(); srv.server_close()
