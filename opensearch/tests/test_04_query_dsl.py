"""notes/04-query-dsl.md 의 증거: match/match_phrase/term/terms/range/exists, bool 의 must/should/must_not/filter, 필터 컨텍스트 점수 0, _source 필터링, query_string/simple_query_string, search template."""
import uuid

import pytest
from opensearchpy import RequestError

DOCS = [
    {"id": "1", "title": "quick brown fox", "tags": ["animal", "fast"], "price": 10, "stock": 5, "created": "2026-01-01"},
    {"id": "2", "title": "lazy brown dog", "tags": ["animal"], "price": 25, "stock": 0, "created": "2026-02-01"},
    {"id": "3", "title": "quick silver car", "tags": ["vehicle", "fast"], "price": 100, "created": "2026-03-01"},
    {"id": "4", "title": "the fox and the dog", "tags": [], "price": 7, "stock": 1, "created": "2026-04-01"},
]


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-dsl-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {
        "title": {"type": "text"}, "tags": {"type": "keyword"}, "price": {"type": "integer"}, "stock": {"type": "integer"}, "created": {"type": "date"}}}})
    for d in DOCS:
        osc.index(index=name, id=d["id"], body={k: v for k, v in d.items() if k != "id"})
    osc.indices.refresh(index=name)
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def ids(osc, idx, query, **kw):
    return sorted(h["_id"] for h in osc.search(index=idx, body={"query": query, **kw})["hits"]["hits"])


def test_match_operator_and_minimum_should_match(osc, idx):
    assert ids(osc, idx, {"match": {"title": "quick fox"}}) == ["1", "3", "4"]                          # 기본 OR: 둘 중 하나만 있어도
    assert ids(osc, idx, {"match": {"title": {"query": "quick fox", "operator": "and"}}}) == ["1"]
    assert ids(osc, idx, {"match": {"title": "quick brown dog"}}) == ["1", "2", "3", "4"]
    assert ids(osc, idx, {"match": {"title": {"query": "quick brown dog", "minimum_should_match": "2"}}}) == ["1", "2"]    # 3 중 2 이상
    assert ids(osc, idx, {"match": {"title": {"query": "quick brown dog", "minimum_should_match": "75%"}}}) == ["1", "2"]  # 2.25 → 내림 2
    assert ids(osc, idx, {"match": {"title": {"query": "quikc", "fuzziness": "AUTO"}}}) == ["1", "3"]                      # 오타 허용


def test_match_phrase_and_slop(osc, idx):
    assert ids(osc, idx, {"match_phrase": {"title": "brown fox"}}) == ["1"]                              # 순서+인접
    assert ids(osc, idx, {"match_phrase": {"title": "fox brown"}}) == []
    assert ids(osc, idx, {"match_phrase": {"title": "quick fox"}}) == []                                 # 사이에 brown
    assert ids(osc, idx, {"match_phrase": {"title": {"query": "quick fox", "slop": 1}}}) == ["1"]        # 한 칸 허용
    assert ids(osc, idx, {"match_phrase": {"title": {"query": "fox quick", "slop": 2}}}) == []           # 순서 바꿈: 인접이면 2 지만 사이에 brown 이 있어 3
    assert ids(osc, idx, {"match_phrase": {"title": {"query": "fox quick", "slop": 3}}}) == ["1"]


def test_term_level_queries(osc, idx):
    assert ids(osc, idx, {"term": {"tags": "fast"}}) == ["1", "3"]
    assert ids(osc, idx, {"terms": {"tags": ["vehicle", "fast"]}}) == ["1", "3"]                         # IN
    assert ids(osc, idx, {"range": {"price": {"gte": 10, "lt": 100}}}) == ["1", "2"]
    assert ids(osc, idx, {"range": {"created": {"gte": "2026-02-01", "lte": "now"}}}) == ["2", "3", "4"]
    assert ids(osc, idx, {"exists": {"field": "stock"}}) == ["1", "2", "4"]                              # 3 은 필드 없음
    assert ids(osc, idx, {"bool": {"must_not": {"exists": {"field": "stock"}}}}) == ["3"]
    assert ids(osc, idx, {"exists": {"field": "tags"}}) == ["1", "2", "3"]                               # 빈 배열 [] 은 '없음'
    assert ids(osc, idx, {"prefix": {"tags": "veh"}}) == ["3"]
    assert ids(osc, idx, {"wildcard": {"tags": "*mal"}}) == ["1", "2"]
    assert ids(osc, idx, {"ids": {"values": ["2", "4"]}}) == ["2", "4"]


def test_bool_combinations(osc, idx):
    q = {"bool": {"must": [{"match": {"title": "fox"}}], "must_not": [{"term": {"tags": "fast"}}]}}
    assert ids(osc, idx, q) == ["4"]
    # should 만 있으면 하나는 맞아야 한다. must/filter 가 같이 있으면 should 는 선택(점수 가산) 이 된다
    assert ids(osc, idx, {"bool": {"should": [{"term": {"tags": "vehicle"}}, {"match": {"title": "lazy"}}]}}) == ["2", "3"]
    assert ids(osc, idx, {"bool": {"filter": [{"term": {"tags": "animal"}}], "should": [{"match": {"title": "zzz"}}]}}) == ["1", "2"]
    assert ids(osc, idx, {"bool": {"filter": [{"term": {"tags": "animal"}}], "should": [{"match": {"title": "zzz"}}],
                                   "minimum_should_match": 1}}) == []                                     # 강제하려면 명시
    # should 점수 가산: 같은 필터 집합에서 should 가 맞는 쪽이 위
    hits = osc.search(index=idx, body={"query": {"bool": {"filter": [{"term": {"tags": "animal"}}], "should": [{"match": {"title": "lazy"}}]}}})["hits"]["hits"]
    assert [h["_id"] for h in hits] == ["2", "1"] and hits[1]["_score"] == 0.0


def test_filter_context_has_no_score(osc, idx):
    """filter/must_not 은 '맞다/아니다' 만 판단하고 점수 계산을 안 한다 (_score 0, 캐시 가능). must/should 는 점수를 낸다."""
    f = osc.search(index=idx, body={"query": {"bool": {"filter": [{"term": {"tags": "fast"}}]}}})["hits"]
    assert f["max_score"] == 0.0 and all(h["_score"] == 0.0 for h in f["hits"])
    m = osc.search(index=idx, body={"query": {"bool": {"must": [{"term": {"tags": "fast"}}]}}})["hits"]
    assert m["max_score"] > 0 and sorted(h["_id"] for h in m["hits"]) == sorted(h["_id"] for h in f["hits"])   # 결과 집합은 같다
    # constant_score 로 필터에 고정 점수를 줄 수도 있다
    c = osc.search(index=idx, body={"query": {"constant_score": {"filter": {"term": {"tags": "fast"}}, "boost": 2.5}}})["hits"]
    assert {h["_score"] for h in c["hits"]} == {2.5}


def test_source_filtering_and_fields(osc, idx):
    r = osc.search(index=idx, body={"query": {"ids": {"values": ["1"]}}, "_source": ["title", "pri*"]})
    assert r["hits"]["hits"][0]["_source"] == {"title": "quick brown fox", "price": 10}
    r = osc.search(index=idx, body={"query": {"ids": {"values": ["1"]}}, "_source": {"excludes": ["tags", "created"]}})
    assert set(r["hits"]["hits"][0]["_source"]) == {"title", "price", "stock"}
    r = osc.search(index=idx, body={"query": {"ids": {"values": ["1"]}}, "_source": False, "fields": ["created", "price"]})
    assert "_source" not in r["hits"]["hits"][0]
    assert r["hits"]["hits"][0]["fields"] == {"created": ["2026-01-01T00:00:00.000Z"], "price": [10]}   # fields 는 매핑 형식으로 돌려준다 (항상 배열)
    r = osc.search(index=idx, body={"query": {"match_all": {}}, "size": 0})
    assert r["hits"]["hits"] == [] and r["hits"]["total"]["value"] == 4


def test_query_string_vs_simple_query_string(osc, idx):
    qs = lambda q: ids(osc, idx, {"query_string": {"query": q, "default_field": "title"}})
    assert qs("fox AND dog") == ["4"]
    assert qs("title:quick OR price:>50") == ["1", "3"]                            # 필드 지정, 범위 문법
    assert qs('"brown fox"') == ["1"]
    with pytest.raises(RequestError) as e:                                         # 문법 오류는 400
        qs("fox AND (")
    assert e.value.error == "search_phase_execution_exception"
    sqs = lambda q: ids(osc, idx, {"simple_query_string": {"query": q, "fields": ["title"], "default_operator": "and"}})
    assert sqs("fox dog") == ["4"]
    assert sqs("fox | car") == ["1", "3", "4"]                                     # | OR, + AND, - NOT, " phrase, * prefix
    assert sqs("fox AND (") == ["4"]                                                # 문법 오류 없이 돈다: '(' 는 무시, AND 는 연산자가 아니라 단어 'and' (4 만 둘 다 있음)
    assert sqs("fox +(") == ["1", "4"]


def test_search_template(osc, idx):
    """mustache 템플릿을 저장해 두고 파라미터만 바꿔 호출한다. 앱이 DSL 을 직접 조립하지 않게 하는 용도."""
    tid = "learn-tpl-" + uuid.uuid4().hex[:6]
    osc.put_script(id=tid, body={"script": {"lang": "mustache", "source": {
        "query": {"bool": {"must": {"match": {"title": "{{q}}"}},
                           "filter": [{"range": {"price": {"lte": "{{max_price}}{{^max_price}}1000{{/max_price}}"}}}]}},
        "size": "{{size}}{{^size}}10{{/size}}"}}})
    try:
        rendered = osc.render_search_template(body={"id": tid, "params": {"q": "fox"}})["template_output"]
        assert rendered["size"] == "10" and rendered["query"]["bool"]["filter"][0]["range"]["price"]["lte"] == "1000"   # 기본값 섹션
        r = osc.search_template(index=idx, body={"id": tid, "params": {"q": "fox", "max_price": 8}})
        assert [h["_id"] for h in r["hits"]["hits"]] == ["4"]
        r = osc.search_template(index=idx, body={"source": {"query": {"term": {"tags": "{{t}}"}}}, "params": {"t": "vehicle"}})   # 인라인도 된다
        assert [h["_id"] for h in r["hits"]["hits"]] == ["3"]
    finally:
        osc.delete_script(id=tid)


def test_multi_index_and_wildcards(osc, idx, index):
    other = index(prefix="dsl2", settings={"number_of_replicas": 0})
    osc.index(index=other, id="x", body={"title": "fox elsewhere"}, refresh=True)
    r = osc.search(index=f"{idx},{other}", body={"query": {"match": {"title": "fox"}}})
    assert {(h["_index"], h["_id"]) for h in r["hits"]["hits"]} == {(idx, "1"), (idx, "4"), (other, "x")}
    assert osc.search(index="learn-dsl*", body={"query": {"match": {"title": "fox"}}})["hits"]["total"]["value"] >= 3
    assert osc.search(index="learn-nothing-*", body={"query": {"match_all": {}}})["hits"]["total"]["value"] == 0   # 와일드카드는 없어도 빈 결과
