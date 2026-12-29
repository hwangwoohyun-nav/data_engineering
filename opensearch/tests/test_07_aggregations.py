"""notes/07-aggregations.md 의 증거: metric(avg/stats/percentiles/cardinality 근사), bucket(terms/multi_terms/histogram/date_histogram/range/filters/composite), 하위 집계·정렬, pipeline(cumulative_sum/max_bucket/bucket_sort), text 필드 집계 불가, terms 의 샤드 근사."""
import random
import uuid

import pytest
from opensearchpy import RequestError
from opensearchpy.helpers import bulk

random.seed(1)
DOCS = [{"id": str(i), "cat": random.choice(["a", "b", "c", "d"]), "price": round(random.uniform(1, 100), 2),
         "ts": f"2026-01-{1 + i % 28:02d}T00:00:00Z", "title": "some text", "tags": ["t1", "t2"] if i % 2 else ["t1"]} for i in range(1000)]


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-agg-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0, "number_of_shards": 3}, "mappings": {"properties": {
        "cat": {"type": "keyword"}, "price": {"type": "double"}, "ts": {"type": "date"}, "title": {"type": "text"}, "tags": {"type": "keyword"}}}})
    bulk(osc, ({"_index": name, "_id": d["id"], **{k: v for k, v in d.items() if k != "id"}} for d in DOCS), refresh=True)
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def agg(osc, idx, aggs, **body):
    r = osc.search(index=idx, body={"size": 0, "aggs": aggs, **body})
    assert r["hits"]["hits"] == []                       # size 0: 문서는 안 가져온다
    return r["aggregations"]


def exact_count(cat):
    return sum(1 for d in DOCS if d["cat"] == cat)


def test_metric_aggregations(osc, idx):
    prices = [d["price"] for d in DOCS]
    a = agg(osc, idx, {"avg": {"avg": {"field": "price"}}, "st": {"stats": {"field": "price"}},
                       "ext": {"extended_stats": {"field": "price"}}, "n": {"value_count": {"field": "cat"}}})
    assert a["avg"]["value"] == pytest.approx(sum(prices) / len(prices))
    assert a["st"]["min"] == min(prices) and a["st"]["max"] == max(prices) and a["st"]["count"] == 1000
    assert {"variance", "std_deviation", "std_deviation_bounds"} <= set(a["ext"])
    assert a["n"]["value"] == 1000
    # percentiles 는 TDigest 근사, cardinality 는 HyperLogLog++ 근사 (precision_threshold 아래선 거의 정확)
    p = agg(osc, idx, {"p": {"percentiles": {"field": "price", "percents": [50, 99]}}})["p"]["values"]
    exact50 = sorted(prices)[499]
    assert abs(p["50.0"] - exact50) < 2
    card = agg(osc, idx, {"c": {"cardinality": {"field": "price"}}})["c"]["value"]
    assert abs(card - len(set(prices))) <= len(set(prices)) * 0.02
    assert agg(osc, idx, {"c": {"cardinality": {"field": "cat"}}})["c"]["value"] == 4


def test_terms_bucket_and_text_not_allowed(osc, idx):
    t = agg(osc, idx, {"c": {"terms": {"field": "cat", "size": 2}}})["c"]
    top = sorted(set(d["cat"] for d in DOCS), key=lambda c: -exact_count(c))[:2]
    assert [b["key"] for b in t["buckets"]] == top
    assert all(b["doc_count"] == exact_count(b["key"]) for b in t["buckets"])
    assert t["sum_other_doc_count"] == 1000 - sum(exact_count(c) for c in top)   # size 밖으로 밀린 문서 수
    assert t["doc_count_error_upper_bound"] == 0                                 # 기본 shard_size(size*1.5+10) 면 이 데이터에선 오차 없음

    with pytest.raises(RequestError) as e:                                        # text 필드는 doc values 가 없어 집계 불가 → keyword(또는 .keyword) 를 쓴다
        agg(osc, idx, {"t": {"terms": {"field": "title"}}})
    assert "Text fields are not optimised for operations that require per-document field data" in e.value.info["error"]["root_cause"][0]["reason"]
    # 배열 필드: 문서 하나가 여러 버킷에 들어간다 (doc_count 합 > 문서 수)
    tags = agg(osc, idx, {"t": {"terms": {"field": "tags"}}})["t"]["buckets"]
    assert {b["key"]: b["doc_count"] for b in tags} == {"t1": 1000, "t2": 500}
    mt = agg(osc, idx, {"m": {"multi_terms": {"terms": [{"field": "cat"}, {"field": "tags"}], "size": 1}}})["m"]["buckets"][0]
    assert mt["key"] == [top[0], "t1"] and mt["key_as_string"] == f"{top[0]}|t1"   # 복합 키 (OpenSearch 2.1+)


def test_terms_is_approximate_across_shards(osc, idx):
    """terms 는 샤드마다 상위 shard_size 개만 모아 합친다. shard_size 를 줄이면 샤드별 상위권이 달라 틀린 답이 나오고 doc_count_error_upper_bound 가 커진다."""
    t = agg(osc, idx, {"c": {"terms": {"field": "cat", "size": 1, "shard_size": 1}}})["c"]
    b = t["buckets"][0]
    assert t["doc_count_error_upper_bound"] > 0
    assert b["doc_count"] < exact_count(b["key"])                                 # 일부 샤드에서 빠져 집계가 모자란다
    exact = agg(osc, idx, {"c": {"terms": {"field": "cat", "size": 1, "shard_size": 100}}})["c"]["buckets"][0]
    assert exact["doc_count"] == exact_count(exact["key"])


def test_histogram_date_histogram_range_filters(osc, idx):
    h = agg(osc, idx, {"h": {"histogram": {"field": "price", "interval": 25, "min_doc_count": 0}}})["h"]["buckets"]
    assert [b["key"] for b in h] == [0.0, 25.0, 50.0, 75.0]                        # 최대값이 100 미만이라 100 버킷은 없다
    assert sum(b["doc_count"] for b in h) == 1000
    assert h[0]["doc_count"] == sum(1 for d in DOCS if d["price"] < 25)
    d = agg(osc, idx, {"d": {"date_histogram": {"field": "ts", "calendar_interval": "week", "format": "yyyy-MM-dd"}}})["d"]["buckets"]
    assert d[0]["key_as_string"] == "2025-12-29"                                   # 주 버킷은 월요일 시작 (1/1 은 목요일)
    assert sum(b["doc_count"] for b in d) == 1000 and len(d) == 5
    r = agg(osc, idx, {"r": {"range": {"field": "price", "ranges": [{"to": 50}, {"from": 50, "key": "high"}]}}})["r"]["buckets"]
    assert r[0]["key"] == "*-50.0" and r[1]["key"] == "high"
    assert r[0]["doc_count"] == sum(1 for x in DOCS if x["price"] < 50)           # to 는 미포함
    f = agg(osc, idx, {"f": {"filters": {"filters": {"cheap": {"range": {"price": {"lt": 10}}}, "a": {"term": {"cat": "a"}}}, "other_bucket_key": "rest"}}})["f"]["buckets"]
    assert f["a"]["doc_count"] == exact_count("a") and set(f) == {"cheap", "a", "rest"}
    assert f["rest"]["doc_count"] == sum(1 for x in DOCS if not (x["price"] < 10 or x["cat"] == "a"))


def test_sub_aggregations_and_ordering(osc, idx):
    a = agg(osc, idx, {"c": {"terms": {"field": "cat", "order": {"avg": "desc"}},
                             "aggs": {"avg": {"avg": {"field": "price"}},
                                      "top": {"top_hits": {"size": 1, "_source": ["price"], "sort": [{"price": "desc"}]}}}}})["c"]["buckets"]
    avgs = [b["avg"]["value"] for b in a]
    assert avgs == sorted(avgs, reverse=True)                                      # 하위 metric 으로 버킷 정렬
    for b in a:
        mine = [d["price"] for d in DOCS if d["cat"] == b["key"]]
        assert b["avg"]["value"] == pytest.approx(sum(mine) / len(mine))
        assert b["top"]["hits"]["hits"][0]["_source"]["price"] == max(mine)      # 버킷별 대표 문서
    # query 로 범위를 좁힌 뒤 집계. global 은 query 를 무시하고 전체
    g = agg(osc, idx, {"n": {"value_count": {"field": "cat"}}, "g": {"global": {}, "aggs": {"n": {"value_count": {"field": "cat"}}}}},
            query={"term": {"cat": "a"}})
    assert g["n"]["value"] == exact_count("a") and g["g"]["n"]["value"] == 1000
    assert agg(osc, idx, {"m": {"missing": {"field": "nope"}}})["m"]["doc_count"] == 1000


def test_pipeline_aggregations(osc, idx):
    a = agg(osc, idx, {"d": {"date_histogram": {"field": "ts", "calendar_interval": "week"},
                             "aggs": {"s": {"sum": {"field": "price"}}, "cs": {"cumulative_sum": {"buckets_path": "s"}}}},
                       "max": {"max_bucket": {"buckets_path": "d>s"}}})
    weeks = a["d"]["buckets"]
    running = 0
    for b in weeks:
        running += b["s"]["value"]
        assert b["cs"]["value"] == pytest.approx(running)                           # 부모 안의 sibling: 누적
    assert a["max"]["value"] == pytest.approx(max(b["s"]["value"] for b in weeks))  # 형제 pipeline: 버킷들 중 최대
    assert a["max"]["keys"] == [max(weeks, key=lambda b: b["s"]["value"])["key_as_string"]]
    bs = agg(osc, idx, {"c": {"terms": {"field": "cat"}, "aggs": {"avg": {"avg": {"field": "price"}},
                                                                   "bs": {"bucket_sort": {"sort": [{"avg": "desc"}], "size": 2}}}}})["c"]["buckets"]
    assert len(bs) == 2 and bs[0]["avg"]["value"] >= bs[1]["avg"]["value"]


def test_composite_for_paging_buckets(osc, idx):
    """버킷이 아주 많을 때(terms size 폭발 대신) composite + after 로 버킷을 페이지 단위로 훑는다."""
    seen, after = [], None
    while True:
        body = {"size": 3, "sources": [{"cat": {"terms": {"field": "cat"}}}, {"tag": {"terms": {"field": "tags"}}}]}
        if after:
            body["after"] = after
        c = agg(osc, idx, {"c": {"composite": body}})["c"]
        seen += [(b["key"]["cat"], b["key"]["tag"], b["doc_count"]) for b in c["buckets"]]
        if "after_key" not in c or not c["buckets"]:
            break
        after = c["after_key"]
    assert len(seen) == 8 and seen == sorted(seen)                                   # 4 cat × 2 tag, 키 순 정렬
    assert dict(((c, t), n) for c, t, n in seen)[("a", "t2")] == sum(1 for d in DOCS if d["cat"] == "a" and "t2" in d["tags"])
