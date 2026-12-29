"""notes/10-alias-reindex-template.md 의 증거: 매핑 변경 = 새 인덱스 + reindex, alias 원자적 교체, 쓰기 alias(is_write_index), 필터/라우팅 alias, index template + component template(priority, simulate), reindex 의 script/query/op_type/conflicts."""
import uuid

import pytest
from opensearchpy import AuthorizationException, ConflictError, RequestError
from opensearchpy.helpers import bulk


@pytest.fixture
def names(osc):
    u = uuid.uuid4().hex[:6]
    created = {"index": [], "alias": [], "it": [], "ct": []}

    def mk(kind, value):
        created[kind].append(value)
        return value

    yield u, mk
    for i in created["index"]:
        osc.indices.delete(index=i, ignore_unavailable=True)
    for t in created["it"]:
        osc.indices.delete_index_template(name=t, ignore=404)
    for t in created["ct"]:
        osc.cluster.delete_component_template(name=t, ignore=404)


def test_reindex_to_change_mapping_and_swap_alias(osc, names):
    """keyword 로 잘못 잡힌 n 을 integer 로: 새 인덱스(v2) 에 reindex(script 변환) → alias 를 v1→v2 로 한 번에 바꾼다. 앱은 alias 만 본다."""
    u, mk = names
    v1, v2, alias = mk("index", f"learn-mig-{u}-v1"), mk("index", f"learn-mig-{u}-v2"), f"learn-mig-{u}"
    osc.indices.create(index=v1, body={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"n": {"type": "keyword"}}}, "aliases": {alias: {}}})
    bulk(osc, ({"_index": v1, "_id": str(i), "n": str(i)} for i in range(10)), refresh=True)
    assert osc.search(index=alias, body={"query": {"range": {"n": {"gte": 5}}}})["hits"]["total"]["value"] == 5   # 문자열 range: "5".."9" 우연히 맞음
    assert osc.search(index=alias, body={"query": {"range": {"n": {"gte": 10}}}})["hits"]["total"]["value"] == 8  # keyword range 는 사전순: "2".."9" >= "10" → 틀린 결과

    osc.indices.create(index=v2, body={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"n": {"type": "integer"}}}})
    r = osc.reindex(body={"source": {"index": v1}, "dest": {"index": v2},
                          "script": {"source": "ctx._source.n = Integer.parseInt(ctx._source.n)"}}, refresh=True, wait_for_completion=True)
    assert (r["total"], r["created"], r["failures"]) == (10, 10, [])
    osc.indices.update_aliases(body={"actions": [{"remove": {"index": v1, "alias": alias}}, {"add": {"index": v2, "alias": alias}}]})   # 원자적
    assert list(osc.indices.get_alias(name=alias)) == [v2]
    assert osc.search(index=alias, body={"query": {"range": {"n": {"gte": 5}}}})["hits"]["total"]["value"] == 5
    assert osc.indices.get_mapping(index=alias)[v2]["mappings"]["properties"]["n"]["type"] == "integer"
    assert osc.cat.aliases(name=alias, format="json")[0]["index"] == v2
    osc.indices.delete(index=v1)                                                       # 옛 인덱스는 확인 뒤 삭제


def test_write_alias_and_filtered_alias(osc, names):
    u, mk = names
    a, b, alias = mk("index", f"learn-wa-{u}-a"), mk("index", f"learn-wa-{u}-b"), f"learn-wa-{u}"
    for i in (a, b):
        osc.indices.create(index=i, body={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"n": {"type": "integer"}}}})
    osc.indices.put_alias(index=a, name=alias)
    assert osc.index(index=alias, body={"n": 1}, refresh=True)["_index"] == a            # 인덱스 하나면 그게 쓰기 대상
    osc.indices.put_alias(index=b, name=alias)
    with pytest.raises(RequestError) as e:                                                # 둘이면 쓰기 대상이 모호 → 400
        osc.index(index=alias, body={"n": 2})
    assert "no write index is defined for alias" in e.value.info["error"]["reason"]
    assert osc.search(index=alias, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 1   # 읽기는 둘 다
    osc.indices.update_aliases(body={"actions": [{"add": {"index": b, "alias": alias, "is_write_index": True}}]})
    assert osc.index(index=alias, body={"n": 2}, refresh=True)["_index"] == b
    assert osc.search(index=alias, body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 2
    # 필터 alias: 뷰처럼 쓴다 (테넌트/권한 분리). routing 도 alias 에 붙일 수 있다
    osc.indices.put_alias(index=b, name=f"{alias}-big", body={"filter": {"range": {"n": {"gte": 2}}}, "routing": "t1"})
    info = osc.indices.get_alias(name=f"{alias}-big")[b]["aliases"][f"{alias}-big"]
    assert info == {"filter": {"range": {"n": {"gte": 2}}}, "index_routing": "t1", "search_routing": "t1"}
    osc.index(index=b, body={"n": 0}, refresh=True)
    assert osc.search(index=f"{alias}-big", body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 1
    assert osc.indices.exists_alias(name=f"{alias}-big") and not osc.indices.exists(index=f"{alias}-nope")


def test_index_template_with_component_templates(osc, names):
    """index template = 패턴 + priority + composed_of(component template 들) + 자기 template. 패턴에 맞는 인덱스가 생성될 때 적용된다 (기존 인덱스엔 영향 없음)."""
    u, mk = names
    ct = mk("ct", f"learn-ct-{u}")
    osc.cluster.put_component_template(name=ct, body={"template": {"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"ts": {"type": "date"}}}}})
    low = mk("it", f"learn-it-{u}")
    high = mk("it", f"learn-it-{u}-hi")
    osc.indices.put_index_template(name=low, body={"index_patterns": [f"learn-tpl-{u}-*"], "priority": 10, "composed_of": [ct],
                                                   "template": {"settings": {"number_of_shards": 2}, "mappings": {"dynamic": "strict", "properties": {"msg": {"type": "text"}}}}})
    osc.indices.put_index_template(name=high, body={"index_patterns": [f"learn-tpl-{u}-hi*"], "priority": 20, "composed_of": [ct],
                                                    "template": {"settings": {"number_of_shards": 3}}})
    # simulate: 어떤 템플릿이 이기고 겹치는 템플릿은 무엇인지
    sim = osc.indices.simulate_index_template(name=f"learn-tpl-{u}-hi1")
    assert sim["template"]["settings"]["index"]["number_of_shards"] == "3" and sim["template"]["settings"]["index"]["number_of_replicas"] == "0"
    assert sim["overlapping"] == [{"name": low, "index_patterns": [f"learn-tpl-{u}-*"]}]
    assert "msg" not in sim["template"]["mappings"].get("properties", {})               # priority 가 낮은 템플릿은 합쳐지지 않는다 (component 만 합쳐진다)

    lo = mk("index", f"learn-tpl-{u}-lo1")
    osc.index(index=lo, body={"ts": "2026-01-01", "msg": "hi"}, refresh=True)              # 자동 생성에도 템플릿 적용
    s = osc.indices.get_settings(index=lo)[lo]["settings"]["index"]
    assert (s["number_of_shards"], s["number_of_replicas"]) == ("2", "0")
    m = osc.indices.get_mapping(index=lo)[lo]["mappings"]
    assert m["dynamic"] == "strict" and m["properties"]["ts"]["type"] == "date" and m["properties"]["msg"]["type"] == "text"
    with pytest.raises(RequestError):                                                      # 템플릿의 strict 가 적용됨
        osc.index(index=lo, body={"zzz": 1})
    with pytest.raises(RequestError) as e:                                                 # 같은 priority 로 겹치는 패턴은 거부
        osc.indices.put_index_template(name=f"learn-it-{u}-dup", body={"index_patterns": [f"learn-tpl-{u}-*"], "priority": 10, "template": {}})
    assert "matching patterns from existing templates" in e.value.info["error"]["reason"]
    assert {t["name"] for t in osc.indices.get_index_template(name=f"learn-it-{u}*")["index_templates"]} == {low, high}
    # component template 을 바꿔도 이미 만든 인덱스는 그대로. 새 인덱스부터
    osc.cluster.put_component_template(name=ct, body={"template": {"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"ts": {"type": "date"}, "host": {"type": "keyword"}}}}})
    assert "host" not in osc.indices.get_mapping(index=lo)[lo]["mappings"]["properties"]
    lo2 = mk("index", f"learn-tpl-{u}-lo2")
    osc.indices.create(index=lo2)
    assert osc.indices.get_mapping(index=lo2)[lo2]["mappings"]["properties"]["host"]["type"] == "keyword"


def test_reindex_options(osc, names):
    u, mk = names
    src, dst = mk("index", f"learn-rx-{u}-src"), mk("index", f"learn-rx-{u}-dst")
    osc.indices.create(index=src, body={"settings": {"number_of_replicas": 0}})
    bulk(osc, ({"_index": src, "_id": str(i), "n": i, "junk": "x"} for i in range(20)), refresh=True)
    osc.indices.create(index=dst, body={"settings": {"number_of_replicas": 0}})
    osc.index(index=dst, id="3", body={"n": -3}, refresh=True)
    # query 로 일부만, _source 로 필드 고르기, op_type create + conflicts proceed 로 기존 문서는 건너뛰기, max_docs
    r = osc.reindex(body={"source": {"index": src, "query": {"range": {"n": {"lt": 5}}}, "_source": ["n"]},
                          "dest": {"index": dst, "op_type": "create"}, "conflicts": "proceed"}, refresh=True)
    assert (r["total"], r["created"], r["version_conflicts"]) == (5, 4, 1)
    assert osc.get(index=dst, id="3")["_source"] == {"n": -3} and osc.get(index=dst, id="4")["_source"] == {"n": 4}   # junk 제외
    with pytest.raises(ConflictError):                                                     # conflicts 기본 abort → 409 가 섞이면 전체가 409 로 실패 (일부는 이미 들어감)
        osc.reindex(body={"source": {"index": src, "query": {"range": {"n": {"lt": 5}}}}, "dest": {"index": dst, "op_type": "create"}})
    # 비동기: wait_for_completion=False 면 task id 를 돌려준다 (큰 reindex 는 이렇게)
    r = osc.reindex(body={"source": {"index": src}, "dest": {"index": dst}}, wait_for_completion=False)
    task = osc.tasks.get(task_id=r["task"])
    assert task["task"]["action"] == "indices:data/write/reindex"
    from conftest import wait_for
    wait_for(lambda: osc.tasks.get(task_id=r["task"])["completed"], timeout=30, what="reindex task 완료")
    osc.indices.refresh(index=dst)
    assert osc.count(index=dst)["count"] == 20
    assert osc.indices.exists(index=".tasks")                                                # 완료된 task 결과는 .tasks 시스템 인덱스에
    with pytest.raises(AuthorizationException) as e:                                        # 보안 플러그인의 시스템 인덱스 보호: admin 도 못 지운다
        osc.indices.delete(index=".tasks")
    assert e.value.status_code == 403
