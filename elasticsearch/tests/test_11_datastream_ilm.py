"""notes/11-datastream-ilm.md 의 증거: data stream 생성/제약(@timestamp, create 만), backing index 이름, 수동 rollover, ILM 정책으로 자동 rollover→delete."""
import re
import uuid

import pytest
from elasticsearch import BadRequestError

from conftest import wait_for


@pytest.fixture
def ds(es):
    tag = uuid.uuid4().hex[:6]
    name, tpl, policy = f"learn-ds-{tag}", f"learn-ds-tpl-{tag}", f"learn-ds-policy-{tag}"
    yield name, tpl, policy
    try:
        es.indices.delete_data_stream(name=name)
    except Exception:
        pass
    es.indices.delete_index_template(name=tpl)
    try:
        es.ilm.delete_lifecycle(name=policy)
    except Exception:
        pass


def backing(es, name):
    return [i["index_name"] for i in es.indices.get_data_stream(name=name)["data_streams"][0]["indices"]]


def test_data_stream_basics_and_constraints(es, ds):
    name, tpl, _ = ds
    es.indices.put_index_template(name=tpl, index_patterns=[name], data_stream={}, priority=500,
                                  template={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"level": {"type": "keyword"}}}})
    es.indices.create_data_stream(name=name)
    info = es.indices.get_data_stream(name=name)["data_streams"][0]
    assert info["generation"] == 1 and info["timestamp_field"] == {"name": "@timestamp"}
    (b1,) = backing(es, name)
    assert re.fullmatch(rf"\.ds-{name}-\d{{4}}\.\d{{2}}\.\d{{2}}-000001", b1)       # .ds-<스트림>-<날짜>-<세대>

    with pytest.raises(BadRequestError) as e:                                        # @timestamp 없으면 거부
        es.create(index=name, id="x", document={"level": "info"})
    assert "data stream timestamp field [@timestamp] is missing" in str(e.value)
    with pytest.raises(BadRequestError) as e:                                        # op_type index 는 거부 (append-only)
        es.index(index=name, id="x", document={"@timestamp": "2026-01-01T00:00:00Z", "level": "info"})
    assert "only write ops with an op_type of create are allowed in data streams" in str(e.value)

    r = es.index(index=name, document={"@timestamp": "2026-01-01T00:00:00Z", "level": "info"}, op_type="create", refresh=True)
    assert r["_index"] == b1                                                          # 쓰기는 항상 최신 backing index 로
    r2 = es.create(index=name, id="k", document={"@timestamp": "2026-01-02T00:00:00Z", "level": "warn"}, refresh=True)
    assert es.search(index=name, query={"term": {"level": "warn"}})["hits"]["total"]["value"] == 1   # 읽기는 스트림 이름으로 전체
    assert es.indices.get_mapping(index=b1)[b1]["mappings"]["properties"]["@timestamp"]["type"] == "date"

    with pytest.raises(BadRequestError):                                              # 스트림 이름으로 update/delete 불가
        es.update(index=name, id="k", doc={"level": "x"})
    es.update(index=r2["_index"], id="k", doc={"level": "x"}, refresh=True)           # backing index 를 직접 지정하면 된다
    es.delete(index=r2["_index"], id="k", refresh=True)
    assert es.count(index=name)["count"] == 1
    assert es.delete_by_query(index=name, query={"match_all": {}}, refresh=True)["deleted"] == 1   # _by_query 는 스트림에 바로


def test_manual_rollover(es, ds):
    name, tpl, _ = ds
    es.indices.put_index_template(name=tpl, index_patterns=[name], data_stream={}, priority=500, template={"settings": {"number_of_replicas": 0}})
    es.indices.create_data_stream(name=name)
    es.create(index=name, id="1", document={"@timestamp": "2026-01-01T00:00:00Z"}, refresh=True)

    r = es.indices.rollover(alias=name, conditions={"max_docs": 5})
    assert r["rolled_over"] is False and r["conditions"] == {"[max_docs: 5]": False}  # 조건 미달이면 안 한다 (dry 아님, 그냥 평가)
    r = es.indices.rollover(alias=name, conditions={"max_docs": 1})
    assert r["rolled_over"] is True and r["new_index"].endswith("-000002") and r["old_index"].endswith("-000001")
    assert es.indices.get_data_stream(name=name)["data_streams"][0]["generation"] == 2
    b1, b2 = backing(es, name)

    w = es.create(index=name, id="2", document={"@timestamp": "2026-01-02T00:00:00Z"}, refresh=True)
    assert w["_index"] == b2                                                          # 새 쓰기는 000002 로
    assert es.count(index=name)["count"] == 2 and es.count(index=b1)["count"] == 1    # 옛 backing index 도 검색 범위
    assert es.indices.get_settings(index=b1)[b1]["settings"]["index"].get("blocks", {}).get("write") is None   # rollover 자체는 옛 인덱스를 읽기 전용으로 만들지 않는다
    with pytest.raises(BadRequestError):                                              # 가장 오래된 backing index 는 지울 수 있지만 쓰기 인덱스는 못 지운다
        es.indices.delete(index=b2)
    es.indices.delete(index=b1)
    assert backing(es, name) == [b2]


def test_ilm_rollover_then_delete(es, ds):
    name, tpl, policy = ds
    es.ilm.put_lifecycle(name=policy, policy={"phases": {
        "hot": {"actions": {"rollover": {"max_docs": 2}}},
        "delete": {"min_age": "0ms", "actions": {"delete": {}}}}})                     # min_age 는 rollover 시점부터
    es.indices.put_index_template(name=tpl, index_patterns=[name], data_stream={}, priority=500,
                                  template={"settings": {"number_of_replicas": 0, "index.lifecycle.name": policy}})
    es.indices.create_data_stream(name=name)
    es.cluster.put_settings(persistent={"indices.lifecycle.poll_interval": "1s"})        # 기본 10분. 관찰용으로 줄인다
    try:
        (b1,) = backing(es, name)
        ex = es.ilm.explain_lifecycle(index=b1)["indices"][b1]
        assert ex["managed"] and ex["policy"] == policy and ex["phase"] in ("new", "hot")   # 첫 poll 전엔 "new"
        for i in range(2):
            es.create(index=name, id=str(i), document={"@timestamp": f"2026-01-0{i + 1}T00:00:00Z"}, refresh=True)
        wait_for(lambda: len(backing(es, name)) == 2 or backing(es, name)[0].endswith("-000002"), timeout=60, what="ILM rollover")
        wait_for(lambda: backing(es, name) == [b1.replace("-000001", "-000002")], timeout=60, what="옛 backing index 삭제")
        ex = es.ilm.explain_lifecycle(index=name)["indices"]
        (b2,) = ex
        assert ex[b2]["phase"] == "hot" and ex[b2]["action"] == "rollover" and ex[b2]["step"] == "check-rollover-ready"
        assert es.count(index=name)["count"] == 0                                     # 두 문서는 지워진 000001 에 있었다
    finally:
        es.cluster.put_settings(persistent={"indices.lifecycle.poll_interval": None})
