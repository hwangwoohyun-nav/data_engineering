"""notes/04-query-dsl.md 의 증거: match/match_phrase/term/range/exists, bool 의 must/filter/should/must_not, 쿼리 vs 필터 컨텍스트, _source 필터링, query_string."""
import pytest
from elasticsearch import BadRequestError

DOCS = {
    "1": {"title": "quick brown fox", "category": "animal", "price": 10, "stock": 3, "tags": ["wild"], "created": "2026-01-01"},
    "2": {"title": "brown bear", "category": "animal", "price": 50, "stock": 0, "tags": [], "created": "2026-01-10"},
    "3": {"title": "fox in a quick box", "category": "toy", "price": 20, "stock": 5, "tags": None, "created": "2026-02-01"},
    "4": {"title": "the slow red turtle", "category": "animal", "price": 5, "created": "2026-03-01"},
}


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-q-dsl04"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0}, mappings={"properties": {
        "title": {"type": "text"}, "category": {"type": "keyword"}, "price": {"type": "integer"},
        "stock": {"type": "integer"}, "tags": {"type": "keyword"}, "created": {"type": "date"}}})
    for i, d in DOCS.items():
        es.index(index=name, id=i, document=d)
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)


def ids(es, idx, **kw):
    return sorted(h["_id"] for h in es.search(index=idx, **kw)["hits"]["hits"])


def test_match_operator_and_minimum_should_match(es, idx):
    assert ids(es, idx, query={"match": {"title": "quick fox"}}) == ["1", "3"]
    assert ids(es, idx, query={"match": {"title": "quick bear"}}) == ["1", "2", "3"]               # 기본 OR: 하나만 맞아도
    assert ids(es, idx, query={"match": {"title": {"query": "quick bear", "operator": "and"}}}) == []
    assert ids(es, idx, query={"match": {"title": {"query": "quick brown fox", "minimum_should_match": "2<75%"}}}) == ["1", "3"]   # 3 토큰 > 2 → 75% 적용: 2.25 → 내림 2
    assert ids(es, idx, query={"match": {"title": {"query": "quick brown fox", "minimum_should_match": "3<75%"}}}) == ["1"]        # 3 토큰은 3 을 넘지 않으니 전부 필요
    assert ids(es, idx, query={"match": {"title": {"query": "quick brown fox", "minimum_should_match": 2}}}) == ["1", "3"]


def test_match_phrase_and_slop(es, idx):
    assert ids(es, idx, query={"match_phrase": {"title": "quick fox"}}) == []                    # 1 은 quick brown fox: 인접 아님
    assert ids(es, idx, query={"match_phrase": {"title": {"query": "quick fox", "slop": 1}}}) == ["1"]
    assert ids(es, idx, query={"match_phrase": {"title": "fox quick"}}) == []                    # 순서도 본다
    assert ids(es, idx, query={"match_phrase": {"title": {"query": "fox quick", "slop": 2}}}) == ["3"]        # 3 은 fox _ _ quick: 순서대로 두 칸
    assert ids(es, idx, query={"match_phrase": {"title": {"query": "fox quick", "slop": 3}}}) == ["1", "3"]   # 1 의 자리 바꿈(quick _ fox)은 slop 3
    assert ids(es, idx, query={"match_phrase_prefix": {"title": "brown be"}}) == ["2"]


def test_term_level_queries(es, idx):
    assert ids(es, idx, query={"term": {"category": "animal"}}) == ["1", "2", "4"]
    assert ids(es, idx, query={"terms": {"category": ["toy", "none"]}}) == ["3"]
    assert ids(es, idx, query={"range": {"price": {"gte": 10, "lt": 50}}}) == ["1", "3"]
    assert ids(es, idx, query={"range": {"created": {"gte": "2026-01-05", "lte": "2026-02"}}}) == ["2", "3"]   # 2026-02 는 그 달 전체로 반올림
    assert ids(es, idx, query={"range": {"created": {"gte": "2026-01-01||+1M", "format": "yyyy-MM-dd"}}}) == ["3", "4"]   # 날짜 수식 (gt 면 00:00:00 인 3 이 빠진다)
    assert ids(es, idx, query={"prefix": {"category": "an"}}) == ["1", "2", "4"]
    assert ids(es, idx, query={"wildcard": {"category": "t*y"}}) == ["3"]
    assert ids(es, idx, query={"ids": {"values": ["2", "4"]}}) == ["2", "4"]
    assert ids(es, idx, query={"match": {"price": 20}}) == ["3"]                                   # 숫자 필드의 match = term


def test_exists_ignores_null_and_empty_array(es, idx):
    assert ids(es, idx, query={"exists": {"field": "tags"}}) == ["1"]          # [] 와 null 과 없는 필드는 모두 "없음"
    assert ids(es, idx, query={"exists": {"field": "stock"}}) == ["1", "2", "3"]
    assert ids(es, idx, query={"bool": {"must_not": {"exists": {"field": "stock"}}}}) == ["4"]


def test_bool_filter_has_no_score_and_should_is_optional_with_filter(es, idx):
    r = es.search(index=idx, query={"bool": {"filter": [{"term": {"category": "animal"}}]}})
    assert {h["_score"] for h in r["hits"]["hits"]} == {0.0}                    # 필터 컨텍스트: 점수 없음
    assert r["hits"]["max_score"] == 0.0

    r = es.search(index=idx, query={"bool": {"must": [{"match": {"title": "brown"}}], "filter": [{"term": {"category": "animal"}}]}})
    assert [h["_id"] for h in r["hits"]["hits"]] == ["2", "1"]                  # 점수는 must 에서만: 짧은 "brown bear" 가 위
    r_must_only = es.search(index=idx, query={"match": {"title": "brown"}})
    assert [h["_score"] for h in r["hits"]["hits"]] == [h["_score"] for h in r_must_only["hits"]["hits"][:2]]   # filter 는 점수에 손대지 않는다

    # should 는 must/filter 가 있으면 "있으면 가산" 일 뿐 결과를 거르지 않는다
    with_filter = {"bool": {"filter": [{"term": {"category": "animal"}}], "should": [{"match": {"title": "fox"}}]}}
    assert ids(es, idx, query=with_filter) == ["1", "2", "4"]
    r = es.search(index=idx, query=with_filter)
    assert r["hits"]["hits"][0]["_id"] == "1" and r["hits"]["hits"][0]["_score"] > 0 and r["hits"]["hits"][1]["_score"] == 0.0
    # should 만 있으면 최소 하나는 맞아야 한다
    assert ids(es, idx, query={"bool": {"should": [{"match": {"title": "fox"}}]}}) == ["1", "3"]
    # minimum_should_match 를 주면 filter 가 있어도 should 가 조건이 된다
    assert ids(es, idx, query={**with_filter, "bool": {**with_filter["bool"], "minimum_should_match": 1}}) == ["1"]


def test_must_not_and_constant_score(es, idx):
    r = es.search(index=idx, query={"bool": {"must": {"match_all": {}}, "must_not": {"term": {"category": "toy"}}}})
    assert sorted(h["_id"] for h in r["hits"]["hits"]) == ["1", "2", "4"] and {h["_score"] for h in r["hits"]["hits"]} == {1.0}
    r = es.search(index=idx, query={"constant_score": {"filter": {"term": {"category": "toy"}}, "boost": 2.5}})
    assert [h["_score"] for h in r["hits"]["hits"]] == [2.5]


def test_source_filtering_and_fields(es, idx):
    h = es.search(index=idx, query={"ids": {"values": ["1"]}}, source=["title", "pr*"])["hits"]["hits"][0]
    assert h["_source"] == {"title": "quick brown fox", "price": 10}
    h = es.search(index=idx, query={"ids": {"values": ["1"]}}, source=False, fields=["created", "price"])["hits"]["hits"][0]
    assert "_source" not in h
    assert h["fields"] == {"created": ["2026-01-01T00:00:00.000Z"], "price": [10]}     # fields 는 매핑 기준 값(항상 배열)
    h = es.search(index=idx, query={"ids": {"values": ["1"]}}, source=False, fields=[{"field": "created", "format": "yyyy/MM/dd"}])["hits"]["hits"][0]
    assert h["fields"]["created"] == ["2026/01/01"]


def test_query_string_vs_simple_query_string(es, idx):
    assert ids(es, idx, query={"query_string": {"query": "title:(quick AND fox) OR price:>40"}}) == ["1", "2", "3"]
    assert ids(es, idx, query={"query_string": {"query": "fox -quick", "default_field": "title"}}) == []
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, query={"query_string": {"query": "fox AND (", "default_field": "title"}})
    assert e.value.body["error"]["root_cause"][0]["type"] == "query_shard_exception"
    assert ids(es, idx, query={"simple_query_string": {"query": "fox AND (", "fields": ["title"]}}) == ["1", "3"]   # 깨진 문법은 조용히 무시
    # simple_query_string 의 "-" 는 기본 operator(OR) 아래서 "OR NOT" 이 된다: fox OR (NOT quick) → 전부
    assert ids(es, idx, query={"simple_query_string": {"query": "fox -quick", "fields": ["title"]}}) == ["1", "2", "3", "4"]
    assert ids(es, idx, query={"simple_query_string": {"query": "fox -quick", "fields": ["title"], "default_operator": "and"}}) == []
    ex = es.indices.validate_query(index=idx, query={"simple_query_string": {"query": "fox -quick", "fields": ["title"]}}, explain=True)
    assert ex["explanations"][0]["explanation"] == "title:fox (-title:quick *:*)"
    assert ids(es, idx, query={"simple_query_string": {"query": "\"quick fox\"~1", "fields": ["title"]}}) == ["1"]


def test_search_multiple_indices_and_missing(es, idx, index):
    other = index(prefix="q-other", settings={"number_of_replicas": 0})
    es.index(index=other, id="x", document={"title": "fox"}, refresh=True)
    r = es.search(index=f"{idx},{other}", query={"match": {"title": "fox"}})
    assert {(h["_index"], h["_id"]) for h in r["hits"]["hits"]} == {(idx, "1"), (idx, "3"), (other, "x")}
    assert es.search(index="learn-q-nothing-*", query={"match_all": {}})["hits"]["total"]["value"] == 0   # 와일드카드 무매치는 빈 결과
    assert es.count(index=idx, query={"term": {"category": "animal"}})["count"] == 3
