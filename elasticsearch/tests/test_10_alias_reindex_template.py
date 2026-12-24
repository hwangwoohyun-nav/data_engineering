"""notes/10-alias-reindex-template.md 의 증거: alias(원자적 교체, 쓰기 alias, 필터 alias), reindex(매핑 변경, script/query/op_type), index/component template."""
import uuid

import pytest
from elasticsearch import ApiError, BadRequestError, NotFoundError, helpers


@pytest.fixture
def alias_name(es):
    name = f"learn-alias-{uuid.uuid4().hex[:8]}"
    yield name
    try:
        es.indices.delete_alias(index="*", name=name)
    except NotFoundError:
        pass


@pytest.fixture
def templates(es):
    created = []
    yield created
    for kind, name in reversed(created):      # index template 이 component 를 참조하는 동안은 component 를 못 지운다
        (es.cluster.delete_component_template if kind == "component" else es.indices.delete_index_template)(name=name)


def test_alias_atomic_swap_zero_downtime(es, index, alias_name):
    v1 = index(prefix="v1", settings={"number_of_replicas": 0}, mappings={"properties": {"code": {"type": "text"}}})
    es.indices.put_alias(index=v1, name=alias_name)
    es.index(index=alias_name, id="1", document={"code": "AB-1"}, refresh=True)      # alias 로 쓰기 (인덱스 하나면 그냥 된다)
    assert es.search(index=alias_name, query={"term": {"code": "AB-1"}})["hits"]["total"]["value"] == 0   # text 라 토큰이 ab, 1 → 매핑을 바꾸고 싶다

    v2 = index(prefix="v2", settings={"number_of_replicas": 0}, mappings={"properties": {"code": {"type": "keyword"}}})
    r = es.reindex(source={"index": v1}, dest={"index": v2}, refresh=True)
    assert r["created"] == 1 and r["total"] == 1
    es.indices.update_aliases(actions=[{"remove": {"index": v1, "alias": alias_name}}, {"add": {"index": v2, "alias": alias_name}}])   # 한 요청 = 원자적
    assert es.search(index=alias_name, query={"term": {"code": "AB-1"}})["hits"]["total"]["value"] == 1
    assert list(es.indices.get_alias(name=alias_name)) == [v2]
    assert es.indices.resolve_index(name=alias_name)["aliases"][0]["indices"] == [v2]


def test_write_alias_needs_is_write_index(es, index, alias_name):
    a = index(prefix="wa", settings={"number_of_replicas": 0})
    b = index(prefix="wb", settings={"number_of_replicas": 0})
    es.indices.update_aliases(actions=[{"add": {"index": a, "alias": alias_name}}, {"add": {"index": b, "alias": alias_name}}])
    assert es.search(index=alias_name)["hits"]["total"]["value"] == 0           # 읽기는 둘 다 본다
    with pytest.raises(BadRequestError) as e:
        es.index(index=alias_name, document={"x": 1})
    assert "no write index is defined for alias" in str(e.value)
    es.indices.update_aliases(actions=[{"add": {"index": b, "alias": alias_name, "is_write_index": True}}])
    es.index(index=alias_name, id="1", document={"x": 1}, refresh=True)
    assert es.count(index=b)["count"] == 1 and es.count(index=a)["count"] == 0
    with pytest.raises(ApiError) as e:                                           # 쓰기 인덱스는 하나만 (400 이 아니라 500 illegal_state)
        es.indices.update_aliases(actions=[{"add": {"index": a, "alias": alias_name, "is_write_index": True}}])
    assert e.value.meta.status == 500 and "has more than one write index" in str(e.value)


def test_filtered_alias_with_routing(es, index, alias_name):
    idx = index(prefix="fa", settings={"number_of_replicas": 0, "number_of_shards": 2}, mappings={"properties": {"tenant": {"type": "keyword"}}})
    helpers.bulk(es, [{"_index": idx, "routing": t, "_source": {"tenant": t, "n": i}} for i, t in enumerate(["t1", "t2", "t1", "t2", "t2"])], refresh=True)
    es.indices.put_alias(index=idx, name=alias_name, filter={"term": {"tenant": "t2"}}, routing="t2")
    assert es.count(index=alias_name)["count"] == 3                             # alias 가 필터 + routing 을 숨긴다 (테넌트별 "뷰")
    assert es.search(index=alias_name, query={"match_all": {}})["hits"]["total"]["value"] == 3
    es.index(index=alias_name, document={"tenant": "t2", "n": 9}, refresh=True)   # 쓰기도 alias 의 routing 으로
    assert es.count(index=alias_name)["count"] == 4
    assert es.search_shards(index=alias_name)["shards"].__len__() == 1          # routing 덕에 샤드 하나만 본다


def test_reindex_auto_creates_dest_with_dynamic_mapping(es, index):
    src = index(prefix="rs", settings={"number_of_replicas": 0}, mappings={"properties": {"code": {"type": "keyword"}, "n": {"type": "integer"}}})
    helpers.bulk(es, [{"_index": src, "_id": str(i), "_source": {"code": f"c{i}", "n": i}} for i in range(10)], refresh=True)
    dest = f"learn-rd-{uuid.uuid4().hex[:8]}"
    try:
        es.reindex(source={"index": src, "query": {"range": {"n": {"gte": 5}}}}, dest={"index": dest},
                   script={"source": "ctx._source.n2 = ctx._source.n * 2; ctx._source.remove('code')"}, refresh=True)
        assert es.count(index=dest)["count"] == 5
        p = es.indices.get_mapping(index=dest)[dest]["mappings"]["properties"]
        assert p["n"]["type"] == "long" and p["n2"]["type"] == "long" and "code" not in p   # integer → long: 매핑/설정은 복사되지 않는다
        assert es.get(index=dest, id="7")["_source"] == {"n": 7, "n2": 14}
        # op_type create: 이미 있는 id 는 건너뛴다 (증분 reindex 패턴)
        es.index(index=src, id="99", document={"code": "new", "n": 99}, refresh=True)
        r = es.reindex(source={"index": src}, dest={"index": dest, "op_type": "create"}, conflicts="proceed", refresh=True)
        assert r["created"] == 6 and r["version_conflicts"] == 5 and r["total"] == 11
        assert es.count(index=dest)["count"] == 11
    finally:
        es.indices.delete(index=dest, ignore_unavailable=True)


def test_reindex_async_task(es, index):
    src = index(prefix="ra", settings={"number_of_replicas": 0})
    helpers.bulk(es, [{"_index": src, "_source": {"n": i}} for i in range(2_000)], refresh=True)
    dest = index(prefix="rb", settings={"number_of_replicas": 0})
    task = es.reindex(source={"index": src}, dest={"index": dest}, wait_for_completion=False)["task"]
    t = es.tasks.get(task_id=task, wait_for_completion=True, timeout="30s")
    assert t["completed"] and t["task"]["action"] == "indices:data/write/reindex"
    assert t["response"]["created"] == 2_000 and t["task"]["status"]["total"] == 2_000


def test_index_template_and_component_templates(es, templates):
    tag = uuid.uuid4().hex[:6]
    es.cluster.put_component_template(name=f"learn-ct-settings-{tag}", template={"settings": {"number_of_replicas": 0, "number_of_shards": 1}})
    es.cluster.put_component_template(name=f"learn-ct-mapping-{tag}", template={"mappings": {"properties": {"ts": {"type": "date"}, "level": {"type": "keyword"}}}})
    templates += [("component", f"learn-ct-settings-{tag}"), ("component", f"learn-ct-mapping-{tag}")]
    es.indices.put_index_template(name=f"learn-it-{tag}", index_patterns=[f"learn-tpl-{tag}-*"], priority=100,
                                  composed_of=[f"learn-ct-settings-{tag}", f"learn-ct-mapping-{tag}"],
                                  template={"mappings": {"properties": {"level": {"type": "text"}, "msg": {"type": "text"}}}})   # 자기 template 이 component 를 덮는다
    templates.append(("index", f"learn-it-{tag}"))

    sim = es.indices.simulate_index_template(name=f"learn-tpl-{tag}-2026")["template"]
    assert sim["settings"]["index"]["number_of_replicas"] == "0"
    assert sim["mappings"]["properties"]["level"]["type"] == "text"              # 우선순위: index template 의 template > 뒤쪽 component > 앞쪽 component

    name = f"learn-tpl-{tag}-2026"
    try:
        es.indices.create(index=name)
        s = es.indices.get_settings(index=name)[name]["settings"]["index"]
        p = es.indices.get_mapping(index=name)[name]["mappings"]["properties"]
        assert s["number_of_replicas"] == "0" and p["ts"]["type"] == "date" and p["level"]["type"] == "text" and p["msg"]["type"] == "text"
        # 같은 패턴을 같은 priority 로 겹치게 만들면 거부
        with pytest.raises(BadRequestError) as e:
            es.indices.put_index_template(name=f"learn-it-dup-{tag}", index_patterns=[f"learn-tpl-{tag}-*"], priority=100, template={})
        assert "index template" in str(e.value) and "same priority" in str(e.value)
        # 더 높은 priority 템플릿이 통째로 이긴다 (합쳐지지 않는다)
        es.indices.put_index_template(name=f"learn-it-high-{tag}", index_patterns=[f"learn-tpl-{tag}-hi*"], priority=200,
                                      template={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"only": {"type": "keyword"}}}})
        templates.append(("index", f"learn-it-high-{tag}"))
        sim = es.indices.simulate_index_template(name=f"learn-tpl-{tag}-hi-1")
        assert list(sim["template"]["mappings"]["properties"]) == ["only"]
        assert [o["name"] for o in sim["overlapping"]] == [f"learn-it-{tag}"]
    finally:
        es.indices.delete(index=name, ignore_unavailable=True)
