"""notes/07-aggregations.md 의 증거: metric/bucket/pipeline 집계, 하위 집계, 샤드 분산 근사(doc_count_error), composite, global/filter."""
import pytest
from elasticsearch import helpers


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-agg07"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0, "number_of_shards": 1}, mappings={"properties": {
        "cat": {"type": "keyword"}, "price": {"type": "integer"}, "day": {"type": "date"}, "uid": {"type": "keyword"}, "note": {"type": "text"}}})
    cats = ["a", "b", "c", "d", "e"]
    docs = []
    for i in range(100):
        docs.append({"_index": name, "_id": str(i), "_source": {
            "cat": cats[i % 5] if i % 10 else None,                 # 10% 는 cat 없음
            "price": i, "day": f"2026-{1 + i // 40:02d}-{1 + (i % 40) % 28:02d}", "uid": f"u{i}"}})
    helpers.bulk(es, docs, refresh="wait_for")
    yield name
    es.indices.delete(index=name)


def agg(es, idx, aggs, **kw):
    return es.search(index=idx, size=0, aggs=aggs, **kw)["aggregations"]


def test_metric_aggregations(es, idx):
    a = agg(es, idx, {
        "avg_p": {"avg": {"field": "price"}}, "st": {"stats": {"field": "price"}},
        "pct": {"percentiles": {"field": "price", "percents": [50, 99]}},
        "uniq": {"cardinality": {"field": "uid"}}, "ncat": {"value_count": {"field": "cat"}},
        "no_field": {"avg": {"field": "nothing"}}})
    assert a["avg_p"]["value"] == 49.5
    assert a["st"] == {"count": 100, "min": 0.0, "max": 99.0, "avg": 49.5, "sum": 4950.0}
    assert a["pct"]["values"]["50.0"] == pytest.approx(49.5, abs=1) and a["pct"]["values"]["99.0"] == pytest.approx(99, abs=1)   # TDigest 근사
    assert a["uniq"]["value"] == 100                                    # HyperLogLog++: precision_threshold(3000) 아래선 사실상 정확
    assert a["ncat"]["value"] == 90                                     # null 인 10개는 값이 없다
    assert a["no_field"]["value"] is None


def test_terms_bucket_defaults_missing_and_order(es, idx):
    t = agg(es, idx, {"by_cat": {"terms": {"field": "cat"}}})["by_cat"]
    assert [(b["key"], b["doc_count"]) for b in t["buckets"]] == [("b", 20), ("c", 20), ("d", 20), ("e", 20), ("a", 10)]   # count desc, 동점은 key asc
    assert t["sum_other_doc_count"] == 0 and t["doc_count_error_upper_bound"] == 0       # 단일 샤드: 정확
    t = agg(es, idx, {"by_cat": {"terms": {"field": "cat", "missing": "(none)", "size": 2, "order": {"_key": "asc"}}}})["by_cat"]
    assert [b["key"] for b in t["buckets"]] == ["(none)", "a"] and t["sum_other_doc_count"] == 80
    t = agg(es, idx, {"by_cat": {"terms": {"field": "cat", "min_doc_count": 15}}})["by_cat"]
    assert "a" not in {b["key"] for b in t["buckets"]}


def test_histogram_date_histogram_range_filters(es, idx):
    a = agg(es, idx, {
        "h": {"histogram": {"field": "price", "interval": 25}},
        "h0": {"histogram": {"field": "price", "interval": 25, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 149}}},
        "dh": {"date_histogram": {"field": "day", "calendar_interval": "month"}},
        "r": {"range": {"field": "price", "ranges": [{"to": 10}, {"from": 10, "to": 90}, {"from": 90}]}},
        "f": {"filters": {"filters": {"cheap": {"range": {"price": {"lt": 50}}}, "hasA": {"term": {"cat": "a"}}}}},
    })
    assert [(b["key"], b["doc_count"]) for b in a["h"]["buckets"]] == [(0.0, 25), (25.0, 25), (50.0, 25), (75.0, 25)]
    assert [b["key"] for b in a["h0"]["buckets"]] == [0.0, 25.0, 50.0, 75.0, 100.0, 125.0]          # 빈 구간도 채움
    assert [(b["key_as_string"], b["doc_count"]) for b in a["dh"]["buckets"]] == [("2026-01-01T00:00:00.000Z", 40), ("2026-02-01T00:00:00.000Z", 40), ("2026-03-01T00:00:00.000Z", 20)]
    assert a["dh"]["buckets"][0]["key"] == 1767225600000                  # key 는 epoch millis
    assert [(b["key"], b["doc_count"]) for b in a["r"]["buckets"]] == [("*-10.0", 10), ("10.0-90.0", 80), ("90.0-*", 10)]   # to 는 미포함
    assert a["f"]["buckets"] == {"cheap": {"doc_count": 50}, "hasA": {"doc_count": 10}}


def test_sub_aggregation_and_order_by_metric(es, idx):
    t = agg(es, idx, {"by_cat": {"terms": {"field": "cat", "order": {"avg_price": "desc"}},
                                  "aggs": {"avg_price": {"avg": {"field": "price"}}, "top": {"top_hits": {"size": 1, "sort": [{"price": "desc"}], "_source": ["price"]}}}}})["by_cat"]
    keys = [b["key"] for b in t["buckets"]]
    assert keys == ["e", "d", "a", "c", "b"]                           # 평균: e 51.5, d 50.5, a 50 (5,15,...,95), c 49.5, b 48.5
    e = t["buckets"][0]
    assert e["avg_price"]["value"] == pytest.approx(51.5) and e["top"]["hits"]["hits"][0]["_source"] == {"price": 99}


def test_pipeline_aggregations(es, idx):
    # 월별 합: 1월 780, 2월 2380, 3월 1790. 형제 pipeline 집계는 선언 순서대로 실행된다
    cum = {"cumulative_sum": {"buckets_path": "s"}}
    sel = {"bucket_selector": {"buckets_path": {"s": "s"}, "script": "params.s > 1000"}}     # HAVING: 1월 제거
    hist = lambda aggs: agg(es, idx, {"months": {"date_histogram": {"field": "day", "calendar_interval": "month"}, "aggs": {"s": {"sum": {"field": "price"}}, **aggs}},
                                      "best_month": {"max_bucket": {"buckets_path": "months>s"}}})
    a = hist({"cum": cum, "big": sel})                                   # 누적합 먼저(1월 포함) → 그 다음 1월 버킷 제거
    assert [(b["key_as_string"][:7], b["cum"]["value"]) for b in a["months"]["buckets"]] == [("2026-02", 3160.0), ("2026-03", 4950.0)]
    a = hist({"big": sel, "cum": cum})                                   # 제거 먼저 → 누적합에 1월이 없다
    assert [(b["key_as_string"][:7], b["cum"]["value"]) for b in a["months"]["buckets"]] == [("2026-02", 2380.0), ("2026-03", 4170.0)]
    assert a["best_month"]["keys"] == ["2026-02-01T00:00:00.000Z"] and a["best_month"]["value"] == 2380.0
    a = agg(es, idx, {"by_cat": {"terms": {"field": "cat", "size": 10}, "aggs": {"avg_p": {"avg": {"field": "price"}},
                                 "page": {"bucket_sort": {"sort": [{"avg_p": "asc"}], "from": 1, "size": 2}}}}})
    assert [b["key"] for b in a["by_cat"]["buckets"]] == ["c", "a"]       # 평균 asc: b, c, a, d, e 에서 from 1 size 2. 하위 집계 기준 정렬 + 버킷 페이징


def test_composite_pages_all_buckets(es, idx):
    seen, after = [], None
    while True:
        src = [{"cat": {"terms": {"field": "cat", "missing_bucket": True}}}, {"bucket": {"histogram": {"field": "price", "interval": 50}}}]
        c = agg(es, idx, {"c": {"composite": {"size": 3, "sources": src, **({"after": after} if after else {})}}})["c"]
        seen += [(b["key"]["cat"], b["key"]["bucket"], b["doc_count"]) for b in c["buckets"]]
        if "after_key" not in c or not c["buckets"]:
            break
        after = c["after_key"]
    assert len(seen) == 12 and seen[0] == (None, 0.0, 5) and seen[-1] == ("e", 50.0, 10)   # (cat 5개 + missing) × 2 구간, 키 순 정렬


def test_global_and_filter_scope(es, idx):
    a = agg(es, idx, {"in_query": {"avg": {"field": "price"}},
                      "all": {"global": {}, "aggs": {"avg": {"avg": {"field": "price"}}}},
                      "cheap": {"filter": {"range": {"price": {"lt": 10}}}, "aggs": {"avg": {"avg": {"field": "price"}}}}},
            query={"term": {"cat": "a"}})
    assert a["in_query"]["value"] == 50.0                               # 쿼리 범위(cat=a) 안에서
    assert a["all"]["avg"]["value"] == 49.5                             # global 은 쿼리를 무시
    assert a["cheap"]["doc_count"] == 1 and a["cheap"]["avg"]["value"] == 5.0   # 쿼리 범위 안에서 다시 거름


def test_terms_is_approximate_across_shards(es, index):
    """샤드마다 상위 shard_size 개만 올려 보내므로 분산된 term 은 과소집계될 수 있다."""
    idx = index(prefix="approx", settings={"number_of_replicas": 0, "number_of_shards": 3}, mappings={"properties": {"t": {"type": "keyword"}}})
    shard_of = lambda r: es.search_shards(index=idx, routing=r)["shards"][0][0]["shard"]
    routes = {}
    for r in (f"r{i}" for i in range(100)):
        routes.setdefault(shard_of(r), r)
        if len(routes) == 3:
            break
    r0, r1, r2 = routes.values()
    docs = [{"_index": idx, "routing": r0, "_source": {"t": "x"}} for _ in range(10)]          # x: 한 샤드에 10
    docs += [{"_index": idx, "routing": r, "_source": {"t": "y"}} for r in (r0, r1, r2) for _ in range(4)]   # y: 세 샤드에 4 씩 = 12 (진짜 1위)
    helpers.bulk(es, docs, refresh="wait_for")

    t = agg(es, idx, {"top": {"terms": {"field": "t", "size": 1, "shard_size": 1, "show_term_doc_count_error": True}}})["top"]
    assert [(b["key"], b["doc_count"]) for b in t["buckets"]] == [("x", 10)]       # 틀린 1위: y 는 샤드별로 4 라 어느 샤드도 안 올림
    assert t["sum_other_doc_count"] == 12
    assert t["doc_count_error_upper_bound"] == 18                                   # 전체: 샤드마다 마지막으로 올린 term 의 수 합 10+4+4
    assert t["buckets"][0]["doc_count_error_upper_bound"] == 8                      # x 의 오차: x 를 안 올린 샤드 1,2 의 마지막 수 4+4
    t = agg(es, idx, {"top": {"terms": {"field": "t", "size": 1, "shard_size": 2, "show_term_doc_count_error": True}}})["top"]
    assert [(b["key"], b["doc_count"]) for b in t["buckets"]] == [("y", 12)]       # shard_size 를 늘리면 맞는다 (기본은 size*1.5+10)
    assert t["buckets"][0]["doc_count_error_upper_bound"] == 0                      # y 는 모든 샤드가 올렸으니 오차 0
    assert t["doc_count_error_upper_bound"] == 4                                    # 전체 상한은 샤드 0 의 마지막(y=4) + term 이 바닥난 샤드 1,2 는 0
