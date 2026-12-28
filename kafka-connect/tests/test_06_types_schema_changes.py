"""notes/06-types-schema-changes.md 의 증거. PG 타입 → Connect 스키마 매핑, decimal/time 모드, REPLICA IDENTITY 와 before, TOAST placeholder, 열 추가/삭제, 열 마스킹.

모듈 공용: types(모든 타입 한 행), ri(replica identity), toasty(TOAST), evo(열 추가/삭제), pii(마스킹), nopk.
"""
import base64
import datetime
import json
import time

import pytest

from conftest import consume, consume_all, events, payload, pg_connector, wait_for

D = datetime.date(2026, 12, 28)
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
TS = datetime.datetime(2026, 12, 28, 13, 45, 30, 123456)                                  # timestamp (타임존 없음)
TSTZ = datetime.datetime(2026, 12, 28, 13, 45, 30, 123456, tzinfo=datetime.timezone(datetime.timedelta(hours=9)))


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


def schema_fields(raw_value, part="after"):
    sch = next(f for f in raw_value["schema"]["fields"] if f["field"] == part)
    return {f["field"]: f for f in sch["fields"]}


@pytest.fixture(scope="module")
def tables(pg):
    pg.q(f"CREATE TYPE {pg.schema}.mood AS ENUM ('sad', 'ok', 'happy')")
    pg.q(f"""CREATE TABLE {pg.table('types')} (
        id int PRIMARY KEY, small smallint, big bigint, flag boolean, real4 real, dbl double precision, num numeric(12,4),
        txt text, vc varchar(20), d date, t time, ts timestamp, tstz timestamptz, js json, jsb jsonb, u uuid,
        arr int[], tags text[], raw bytea, m {pg.schema}.mood, pad text)""")
    pg.q(f"""INSERT INTO {pg.table('types')} VALUES (
        1, 7, 9000000000, true, 1.5, 2.25, 1234.5678, 'hello', 'vc', '2026-12-28', '13:45:30.123456',
        '2026-12-28 13:45:30.123456', '2026-12-28 13:45:30.123456+09', '{{"a": 1}}', '{{"b": [1, 2]}}',
        'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', ARRAY[1,2,3], ARRAY['x','y'], '\\x0102ff', 'happy', NULL)""")
    pg.q(f"CREATE TABLE {pg.table('ri')} (id int PRIMARY KEY, v text NOT NULL, n int)")
    pg.q(f"INSERT INTO {pg.table('ri')} VALUES (1, 'one', 10)")
    pg.q(f"CREATE TABLE {pg.table('toasty')} (id int PRIMARY KEY, big text, n int)")
    pg.q(f"INSERT INTO {pg.table('toasty')} SELECT 1, string_agg(md5(g::text), ''), 0 FROM generate_series(1, 400) g")   # 12.8KB 비압축성 → TOAST
    pg.q(f"CREATE TABLE {pg.table('evo')} (id int PRIMARY KEY, a int)")
    pg.q(f"INSERT INTO {pg.table('evo')} VALUES (1, 1)")
    pg.q(f"CREATE TABLE {pg.table('pii')} (id int PRIMARY KEY, email text, ssn text, bio text)")
    pg.q(f"INSERT INTO {pg.table('pii')} VALUES (1, 'ann@example.com', '123-45-6789', 'a long biography text')")
    pg.q(f"CREATE TABLE {pg.table('nopk')} (v text)")
    pg.q(f"INSERT INTO {pg.table('nopk')} VALUES ('no key')")
    return True


@pytest.fixture(scope="module")
def default_conn(connectors, pg, tables):
    return connectors.create(_conf(pg, "dflt", ["types", "ri", "toasty", "evo", "nopk"]))


def test_default_type_mapping_precise_decimal_and_adaptive_time(pg, default_conn):
    raw = consume(_topic(pg, "dflt", "types"), 1)[0][1]
    f, after = schema_fields(raw), raw["payload"]["after"]
    assert (f["small"]["type"], f["big"]["type"], f["flag"]["type"], f["real4"]["type"], f["dbl"]["type"]) == ("int16", "int64", "boolean", "float", "double")   # JsonConverter 의 스키마 타입 이름은 float/double (Connect 의 FLOAT32/FLOAT64)
    assert (after["small"], after["big"], after["flag"], after["real4"], after["dbl"]) == (7, 9000000000, True, 1.5, 2.25)
    assert (f["num"]["type"], f["num"]["name"], f["num"]["parameters"]) == ("bytes", "org.apache.kafka.connect.data.Decimal", {"scale": "4", "connect.decimal.precision": "12"})
    assert int.from_bytes(base64.b64decode(after["num"]), "big", signed=True) == 12345678                      # 1234.5678 = 12345678 × 10^-4
    assert f["txt"]["type"] == "string" and f["vc"]["type"] == "string"
    assert (f["d"]["type"], f["d"]["name"], after["d"]) == ("int32", "io.debezium.time.Date", (D - EPOCH.date()).days)
    assert (f["t"]["type"], f["t"]["name"], after["t"]) == ("int64", "io.debezium.time.MicroTime", ((13 * 60 + 45) * 60 + 30) * 1_000_000 + 123456)
    assert (f["ts"]["type"], f["ts"]["name"]) == ("int64", "io.debezium.time.MicroTimestamp")
    assert after["ts"] == int((TS.replace(tzinfo=datetime.timezone.utc) - EPOCH).total_seconds() * 1_000_000)   # 타임존 없는 timestamp 는 UTC 로 간주한 µs
    assert (f["tstz"]["type"], f["tstz"]["name"], after["tstz"]) == ("string", "io.debezium.time.ZonedTimestamp", "2026-12-28T04:45:30.123456Z")   # UTC 로 정규화된 ISO 문자열
    assert (f["js"]["name"], f["jsb"]["name"]) == ("io.debezium.data.Json", "io.debezium.data.Json")
    assert json.loads(after["js"]) == {"a": 1} and json.loads(after["jsb"]) == {"b": [1, 2]}                    # JSON 은 문자열로
    assert (f["u"]["type"], f["u"]["name"], after["u"]) == ("string", "io.debezium.data.Uuid", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
    assert (f["arr"]["type"], f["arr"]["items"]["type"], after["arr"]) == ("array", "int32", [1, 2, 3])
    assert (f["tags"]["items"]["type"], after["tags"]) == ("string", ["x", "y"])
    assert (f["raw"]["type"], base64.b64decode(after["raw"])) == ("bytes", b"\x01\x02\xff")
    assert (f["m"]["type"], f["m"]["name"], f["m"]["parameters"]["allowed"], after["m"]) == ("string", "io.debezium.data.Enum", "sad,ok,happy", "happy")
    assert f["pad"]["optional"] is True and after["pad"] is None


def test_double_decimal_and_connect_time_modes(connectors, pg, tables):
    connectors.create(_conf(pg, "modes", ["types"], decimal__handling__mode="double", time__precision__mode="connect"))
    raw = consume(_topic(pg, "modes", "types"), 1)[0][1]
    f, after = schema_fields(raw), raw["payload"]["after"]
    assert f["num"]["type"] == "double" and after["num"] == 1234.5678                                          # 읽기 쉽지만 부동소수점
    assert (f["d"]["name"], f["t"]["name"], f["ts"]["name"]) == ("org.apache.kafka.connect.data.Date", "org.apache.kafka.connect.data.Time", "org.apache.kafka.connect.data.Timestamp")
    assert (f["t"]["type"], after["t"]) == ("int32", ((13 * 60 + 45) * 60 + 30) * 1000 + 123)                   # connect 모드: 밀리초로 잘린다
    assert (f["ts"]["type"], after["ts"]) == ("int64", int((TS.replace(tzinfo=datetime.timezone.utc) - EPOCH).total_seconds() * 1000))
    assert f["tstz"]["name"] == "io.debezium.time.ZonedTimestamp"                                               # timestamptz 는 모드와 무관하게 문자열


def test_replica_identity_full_fills_before_on_update_and_delete(pg, default_conn):
    topic, ri = _topic(pg, "dflt", "ri"), pg.table("ri")
    pg.q(f"UPDATE {ri} SET n = 11 WHERE id = 1")
    assert pg.q1("SELECT relreplident FROM pg_class WHERE oid = %s::regclass", (ri,)) == "d"
    pg.q(f"ALTER TABLE {ri} REPLICA IDENTITY FULL")
    pg.q(f"UPDATE {ri} SET n = 12 WHERE id = 1")
    pg.q(f"DELETE FROM {ri} WHERE id = 1")
    evs = events(topic, 5)
    _, u1 = evs[1]
    _, u2 = evs[2]
    _, d = evs[3]
    assert u1["op"] == "u" and u1["before"] is None                                                             # DEFAULT: before 없음
    assert u2["op"] == "u" and u2["before"] == {"id": 1, "v": "one", "n": 11} and u2["after"]["n"] == 12         # FULL: 변경 전 행 전체
    assert d["op"] == "d" and d["before"] == {"id": 1, "v": "one", "n": 12}                                      # DELETE 도 전체 (02장의 ""/null 이 아니라)
    assert evs[4][1] is None


def test_unchanged_toast_column_becomes_placeholder_unless_identity_full(pg, default_conn):
    topic, toasty = _topic(pg, "dflt", "toasty"), pg.table("toasty")
    big = pg.q1(f"SELECT big FROM {toasty}")
    assert len(big) == 12800 and pg.q1(f"SELECT pg_total_relation_size(reltoastrelid) > 0 FROM pg_class WHERE oid = %s::regclass", (toasty,))
    pg.q(f"UPDATE {toasty} SET n = 1 WHERE id = 1")                                                             # big 은 안 건드림
    pg.q(f"ALTER TABLE {toasty} REPLICA IDENTITY FULL")
    pg.q(f"UPDATE {toasty} SET n = 2 WHERE id = 1")
    pg.q(f"UPDATE {toasty} SET big = 'small now', n = 3 WHERE id = 1")
    evs = events(topic, 4)
    assert evs[0][1]["after"]["big"] == big                                                                     # 스냅샷은 SELECT 라 전체 값
    assert evs[1][1]["after"]["big"] == "__debezium_unavailable_value"                                         # WAL 에 안 바뀐 TOAST 값이 없다 → placeholder
    assert evs[2][1]["after"]["big"] == big and evs[2][1]["before"]["big"] == big                                # FULL: old tuple 에서 가져와 채운다
    assert evs[3][1]["after"]["big"] == "small now"


def test_add_and_drop_column_show_up_in_next_event_but_no_schema_change_topic(pg, default_conn):
    topic, evo = _topic(pg, "dflt", "evo"), pg.table("evo")
    pg.q(f"ALTER TABLE {evo} ADD COLUMN b int DEFAULT 7")
    pg.q(f"INSERT INTO {evo} VALUES (2, 2, DEFAULT)")
    pg.q(f"ALTER TABLE {evo} DROP COLUMN a")
    pg.q(f"INSERT INTO {evo} (id, b) VALUES (3, 9)")
    recs = consume(topic, 3)
    assert set(schema_fields(recs[0][1])) == {"id", "a"} and recs[0][1]["payload"]["after"] == {"id": 1, "a": 1}
    assert set(schema_fields(recs[1][1])) == {"id", "a", "b"} and recs[1][1]["payload"]["after"] == {"id": 2, "a": 2, "b": 7}   # 다음 이벤트부터 새 열
    assert set(schema_fields(recs[2][1])) == {"id", "b"} and recs[2][1]["payload"]["after"] == {"id": 3, "b": 9}
    assert schema_fields(recs[1][1])["b"]["default"] == 7                                                       # 열 기본값도 스키마에

    from conftest import topics
    assert f"{pg.schema}_dflt" not in topics()                                                                  # PG 커넥터엔 스키마 변경 토픽(<prefix>) 이 없다: WAL 에 DDL 이 없고 스키마 히스토리도 없다 (MySQL 은 08장)
    r = connectors_validate(pg)
    assert "include.schema.changes" not in r and "schema.history.internal.kafka.topic" not in r                 # 설정 항목 자체가 없다


def connectors_validate(pg):
    import requests
    from conftest import CONNECT_URL
    conf = _conf(pg, "v", ["evo"])
    r = requests.put(CONNECT_URL + "/connector-plugins/io.debezium.connector.postgresql.PostgresConnector/config/validate", json=conf, timeout=60).json()
    return {c["definition"]["name"] for c in r["configs"]}


def test_column_exclude_mask_and_truncate(connectors, pg, tables):
    pii = pg.table("pii")
    connectors.create(_conf(pg, "pii", ["pii"], **{
        "column.exclude.list": f"{pii}.ssn",
        "column.mask.with.8.chars": f"{pii}.email",
        "column.truncate.to.5.chars": f"{pii}.bio"}))
    (k, v), = events(_topic(pg, "pii", "pii"), 1)
    assert v["after"] == {"id": 1, "email": "********", "bio": "a lon"}                                         # ssn 은 아예 없고, email 은 ********, bio 는 5자


def test_table_without_primary_key_has_null_key(pg, default_conn):
    recs = consume(_topic(pg, "dflt", "nopk"), 1, messages=True)
    assert recs[0].key() is None                                                                                # 키가 없으면 파티션 분배도 임의 (message.key.columns 로 지정 가능)
    assert payload(json.loads(recs[0].value()))["after"] == {"v": "no key"}
