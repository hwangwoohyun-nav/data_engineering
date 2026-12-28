"""notes/07-smt.md 의 증거. SMT(Single Message Transform) 가 Debezium 엔벨로프를 어떻게 바꾸고, 체인 순서와 predicate 가 어떻게 작동하는지.

모듈 공용: 테이블 a, b (같은 구조), 커넥터마다 다른 SMT 체인.
"""
import json
import time

import pytest

from conftest import consume, consume_all, events, payload, pg_connector, topics, wait_topic


def _conf(pg, suffix, tables, **extra):
    tag = f"{pg.schema}_{suffix}"
    return pg_connector(pg, tables=tables, prefix=tag, slot=tag, publication=f"pub_{tag}", **extra)


def _topic(pg, suffix, table):
    return f"{pg.schema}_{suffix}.{pg.schema}.{table}"


@pytest.fixture(scope="module")
def tables(pg):
    for t in ("a", "b"):
        pg.q(f"CREATE TABLE {pg.table(t)} (id int PRIMARY KEY, v text, amount int)")
        pg.q(f"INSERT INTO {pg.table(t)} VALUES (1, '{t}-one', 10)")
    return True


def test_unwrap_flattens_envelope_and_rewrites_deletes(connectors, pg, tables):
    connectors.create(_conf(pg, "unwrap", ["a"], **{
        "transforms": "unwrap",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.unwrap.delete.tombstone.handling.mode": "rewrite",                 # d → after 에 __deleted=true 인 레코드로, tombstone 은 생략
        "transforms.unwrap.add.fields": "op,source.ts_ms:src_ts,table",
        "transforms.unwrap.add.headers": "op,source.lsn"}))
    a, topic = pg.table("a"), _topic(pg, "unwrap", "a")
    pg.q(f"UPDATE {a} SET amount = 11 WHERE id = 1")
    pg.q(f"DELETE FROM {a} WHERE id = 1")
    msgs = consume(topic, 3, messages=True)
    vals = [payload(json.loads(m.value())) for m in msgs]
    assert vals[0] == {"id": 1, "v": "a-one", "amount": 10, "__op": "r", "__src_ts": vals[0]["__src_ts"], "__table": "a", "__deleted": "false"}   # after 만 + 메타 필드(__ 접두)
    assert vals[1]["__op"] == "u" and vals[1]["amount"] == 11
    assert vals[2]["__op"] == "d" and vals[2]["__deleted"] == "true" and vals[2]["id"] == 1                # 삭제는 before 로 채운 행 + __deleted
    assert {h: v for h, v in msgs[1].headers() if h.startswith("__")} .keys() >= {"__op", "__source_lsn"}
    assert msgs[1].headers()[[h for h, _ in msgs[1].headers()].index("__op")][1] == b"u"
    pg.q(f"INSERT INTO {a} VALUES (1, 'a-one', 10)")                                                   # 뒤 테스트용 복구
    recs = consume_all(topic, quiet=4)
    assert len(recs) == 4 and all(v is not None for _, v in recs)                                      # tombstone 레코드가 없다 (rewrite 모드)


def test_unwrap_default_drops_tombstones_but_keeps_delete_as_null(connectors, pg, tables):
    connectors.create(_conf(pg, "unwrap2", ["b"], **{
        "transforms": "unwrap",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState"}))     # 기본 delete.tombstone.handling.mode=tombstone
    b, topic = pg.table("b"), _topic(pg, "unwrap2", "b")
    pg.q(f"DELETE FROM {b} WHERE id = 1")
    recs = consume_all(topic, quiet=4)
    assert payload(recs[0][1]) == {"id": 1, "v": "b-one", "amount": 10}
    assert len(recs) == 2 and recs[1][1]["payload"] is None and recs[1][1]["schema"]["type"] == "struct"   # d 는 "스키마 있는 tombstone"(payload null) 이 되고, 원래 tombstone(value null) 은 버려진다
    pg.q(f"INSERT INTO {b} VALUES (1, 'b-one', 10)")                                                   # 뒤 테스트용 복구
    assert len(consume(topic, 3)) == 3


def test_regex_router_and_logical_table_router_merge_tables(connectors, pg, tables):
    merged = f"{pg.schema}_merged"
    connectors.create(_conf(pg, "route", ["a", "b"], **{
        "transforms": "merge",
        "transforms.merge.type": "io.debezium.transforms.ByLogicalTableRouter",
        "transforms.merge.topic.regex": f"{pg.schema}_route\\.{pg.schema}\\.(a|b)",
        "transforms.merge.topic.replacement": merged,
        "transforms.merge.key.enforce.uniqueness": "true"}))                             # 키에 원래 테이블 식별자를 더한다 (두 테이블의 id=1 이 섞이므로)
    wait_topic(merged)
    recs = consume(merged, 2)
    keys = sorted((payload(k)["id"], payload(k)["__dbz__physicalTableIdentifier"]) for k, _ in recs)
    assert keys == [(1, f"{pg.schema}_route.{pg.schema}.a"), (1, f"{pg.schema}_route.{pg.schema}.b")]
    assert {payload(v)["source"]["table"] for _, v in recs} == {"a", "b"}                               # 어느 테이블 행인지는 source.table 로
    assert _topic(pg, "route", "a") not in topics()                                                   # 원래 이름의 토픽은 생기지 않는다

    connectors.create(_conf(pg, "regex", ["a"], **{
        "transforms": "rename",
        "transforms.rename.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.rename.regex": r"([^.]+)\.([^.]+)\.([^.]+)",
        "transforms.rename.replacement": f"cdc.{pg.schema}.$3"}))                        # prefix.schema.table → cdc.<schema>.table
    wait_topic(f"cdc.{pg.schema}.a")
    assert payload(consume(f"cdc.{pg.schema}.a", 1)[0][1])["source"]["table"] == "a"


def test_groovy_filter_and_content_based_router(connectors, pg, tables):
    connectors.create(_conf(pg, "filter", ["a"], **{
        "transforms": "filter,route",
        "transforms.filter.type": "io.debezium.transforms.Filter",
        "transforms.filter.language": "jsr223.groovy",
        "transforms.filter.condition": "value.op != 'd' && value.after.amount >= 20",      # 20 미만과 삭제는 버린다
        "transforms.filter.null.handling.mode": "drop",                                   # tombstone(value null) 은 조건을 평가할 수 없다: 기본 keep 은 통과시킨다
        "transforms.route.type": "io.debezium.transforms.ContentBasedRouter",
        "transforms.route.language": "jsr223.groovy",
        "transforms.route.topic.expression": f"value.after.amount >= 100 ? '{pg.schema}_big' : null"}))   # null 이면 원래 토픽
    a = pg.table("a")
    pg.q(f"INSERT INTO {a} VALUES (2, 'small', 5), (3, 'mid', 20), (4, 'big', 100)")
    pg.q(f"DELETE FROM {a} WHERE id = 2")
    normal = consume_all(_topic(pg, "filter", "a"), quiet=5)
    assert [payload(v)["after"]["id"] for _, v in normal] == [3]                                       # 스냅샷 1(10) 과 2(5), 삭제는 걸러졌다
    big = consume_all(f"{pg.schema}_big", quiet=3)
    assert [payload(v)["after"]["id"] for _, v in big] == [4]
    pg.q(f"DELETE FROM {a} WHERE id IN (3, 4)")


def test_predicates_apply_smt_only_to_matching_topics(connectors, pg, tables):
    connectors.create(_conf(pg, "pred", ["a", "b"], **{
        "transforms": "unwrap,hdr",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.unwrap.predicate": "isA",                                           # a 토픽에만 unwrap
        "transforms.hdr.type": "org.apache.kafka.connect.transforms.InsertHeader",
        "transforms.hdr.header": "x-source",
        "transforms.hdr.value.literal": "debezium",
        "transforms.hdr.predicate": "isA",
        "transforms.hdr.negate": "true",                                                 # a 가 아닌 토픽에만 헤더
        "predicates": "isA",
        "predicates.isA.type": "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
        "predicates.isA.pattern": ".*\\.a$"}))
    ma = consume(_topic(pg, "pred", "a"), 1, messages=True)[0]
    mb = consume(_topic(pg, "pred", "b"), 1, messages=True)[0]
    assert payload(json.loads(ma.value())) == {"id": 1, "v": "a-one", "amount": 10}                     # a: 평평
    assert payload(json.loads(mb.value()))["op"] == "r"                                                # b: 엔벨로프 그대로
    assert ("x-source", b"debezium") in mb.headers() and "x-source" not in dict(ma.headers())


def test_smt_chain_order_matters(connectors, pg, tables):
    """unwrap 뒤의 SMT 는 평평한 레코드를 본다: ExtractField 로 after.v 를 꺼내려면 unwrap 뒤엔 그냥 v 다."""
    connectors.create(_conf(pg, "chain", ["a"], **{
        "transforms": "unwrap,pick",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.pick.type": "org.apache.kafka.connect.transforms.ExtractField$Value",
        "transforms.pick.field": "v"}))
    (_, v), = consume(_topic(pg, "chain", "a"), 1)
    assert payload(v) == "a-one"                                                                       # 값 전체가 문자열 하나가 됐다

    name = connectors.create(_conf(pg, "chain2", ["a"], **{
        "transforms": "pick,unwrap",                                                     # 순서를 바꾸면 pick 이 엔벨로프에서 v 를 찾다 실패한다
        "transforms.pick.type": "org.apache.kafka.connect.transforms.ExtractField$Value",
        "transforms.pick.field": "v",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState"}), wait=False)
    s = connectors.connect.wait_state(name, connector="RUNNING", task="FAILED")
    assert "Unknown field: v" in s["tasks"][0]["trace"]
