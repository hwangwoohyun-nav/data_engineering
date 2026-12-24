"""notes/13-esql.md 의 증거: ES|QL 파이프(FROM/WHERE/STATS/SORT/LIMIT/EVAL/KEEP), 응답 형식, 기본 LIMIT, 파라미터, 전문 검색 연산자, LOOKUP JOIN, 집계와의 비교."""
import pytest
from elasticsearch import BadRequestError, helpers


@pytest.fixture(scope="module")
def idx(es):
    name = "learn-esql13"
    es.indices.delete(index=name, ignore_unavailable=True)
    es.indices.create(index=name, settings={"number_of_replicas": 0}, mappings={"properties": {
        "cat": {"type": "keyword"}, "price": {"type": "integer"}, "day": {"type": "date"}, "note": {"type": "text"}}})
    helpers.bulk(es, ({"_index": name, "_id": str(i), "_source": {
        "cat": f"c{i % 3}", "price": i, "day": f"2026-01-{1 + i % 28:02d}", "note": "red apple" if i % 2 else "green pear"}}
        for i in range(2_500)), refresh=True)
    yield name
    es.indices.delete(index=name)


def q(es, query, **kw):
    r = es.esql.query(query=query, **kw)
    return [c["name"] for c in r["columns"]], r["values"]


def test_shape_and_default_limit(es, idx):
    cols, rows = q(es, f"FROM {idx}")
    assert set(cols) == {"cat", "price", "day", "note"} and len(rows) == 1_000      # LIMIT 없으면 1000 행
    cols, rows = q(es, f"FROM {idx} | LIMIT 2000")
    assert len(rows) == 2_000
    assert len(q(es, f"FROM {idx} | LIMIT 20000")[1]) == 2_500                      # 10000 을 넘는 LIMIT 도 오류는 아니다 (아래 truncation 참고)
    r = es.esql.query(query=f"FROM {idx} | KEEP cat, price | SORT price | LIMIT 2")
    assert r["columns"] == [{"name": "cat", "type": "keyword"}, {"name": "price", "type": "integer"}]
    assert r["values"] == [["c0", 0], ["c1", 1]]
    assert es.esql.query(query=f"FROM {idx} | STATS n = COUNT(*)")["values"] == [[2_500]]   # STATS 는 전수 (LIMIT 과 무관)


def test_result_truncation_max_size(es, index):
    big = index(prefix="esql-big", settings={"number_of_replicas": 0, "refresh_interval": "-1"})
    helpers.bulk(es, ({"_index": big, "_source": {"n": i}} for i in range(12_000)))
    es.indices.refresh(index=big)
    _, rows = q(es, f"FROM {big} | LIMIT 20000")
    assert len(rows) == 10_000                                                       # esql.query.result_truncation_max_size 기본 10000 에서 조용히 잘린다
    assert q(es, f"FROM {big} | STATS n = COUNT(*)")[1] == [[12_000]]                 # 집계는 전수


def test_pipeline_commands(es, idx):
    cols, rows = q(es, f"""
        FROM {idx}
        | WHERE price >= 10 AND cat != "c2"
        | EVAL tier = CASE(price < 100, "low", price < 1000, "mid", "high"), month = DATE_TRUNC(1 month, day)
        | STATS cnt = COUNT(*), avg_price = AVG(price), max_price = MAX(price) BY cat, tier
        | SORT cat, tier
        | LIMIT 10""")
    assert cols == ["cnt", "avg_price", "max_price", "cat", "tier"]
    assert rows[0][3:] == ["c0", "high"] and rows[0][0] == 500 and rows[0][2] == 2_499
    assert sum(r[0] for r in rows) == len([i for i in range(10, 2_500) if i % 3 != 2])
    _, rows = q(es, f"FROM {idx} | STATS c = COUNT(*) BY cat | SORT cat")
    assert rows == [[834, "c0"], [833, "c1"], [833, "c2"]]
    _, rows = q(es, f"FROM {idx} | RENAME price AS p | DROP note, day | WHERE p == 7 | KEEP cat, p")
    assert rows == [["c1", 7]]
    _, rows = q(es, f'FROM {idx} | WHERE cat LIKE "c*" AND price IN (1, 2) | STATS s = SUM(price)')
    assert rows == [[3]]


def test_stats_matches_aggregation(es, idx):
    _, rows = q(es, f"FROM {idx} | STATS a = AVG(price), p50 = PERCENTILE(price, 50), u = COUNT_DISTINCT(cat) BY cat | SORT cat")
    agg = es.search(index=idx, size=0, aggs={"g": {"terms": {"field": "cat", "order": {"_key": "asc"}},
                                                   "aggs": {"a": {"avg": {"field": "price"}}, "p": {"percentiles": {"field": "price", "percents": [50]}}}}})
    for row, b in zip(rows, agg["aggregations"]["g"]["buckets"]):
        assert row[3] == b["key"] and row[0] == pytest.approx(b["a"]["value"]) and row[1] == pytest.approx(b["p"]["values"]["50.0"], rel=0.02) and row[2] == 1


def test_params_and_fulltext_operator(es, idx):
    _, rows = q(es, f"FROM {idx} | WHERE price > ?p AND cat == ?c | STATS n = COUNT(*)", params=[{"p": 2_000}, {"c": "c1"}])
    assert rows == [[len([i for i in range(2_001, 2_500) if i % 3 == 1])]]
    _, rows = q(es, f'FROM {idx} | WHERE note : "apple" | STATS n = COUNT(*)')          # ":" = match (분석기 적용, 소문자/토큰)
    assert rows == [[1_250]]
    _, rows = q(es, f'FROM {idx} | WHERE MATCH(note, "Apple") | STATS n = COUNT(*)')
    assert rows == [[1_250]]
    _, rows = q(es, f'FROM {idx} | WHERE note == "apple" | STATS n = COUNT(*)')        # text 필드의 == 는 값 전체 비교 (오류 아님, 0건)
    assert rows == [[0]]
    _, rows = q(es, f'FROM {idx} | WHERE note == "red apple" | STATS n = COUNT(*)')
    assert rows == [[1_250]]


def test_lookup_join_requires_lookup_index_mode(es, idx, index):
    normal = index(prefix="lk-normal", settings={"number_of_replicas": 0}, mappings={"properties": {"cat": {"type": "keyword"}, "label": {"type": "keyword"}}})
    lookup = index(prefix="lk", settings={"number_of_replicas": 0, "index.mode": "lookup"}, mappings={"properties": {"cat": {"type": "keyword"}, "label": {"type": "keyword"}}})
    for i in (normal, lookup):
        helpers.bulk(es, [{"_index": i, "_source": {"cat": c, "label": l}} for c, l in [("c0", "zero"), ("c1", "one")]], refresh=True)
    assert es.indices.get_settings(index=lookup)[lookup]["settings"]["index"]["number_of_shards"] == "1"   # lookup 모드는 샤드 1 강제
    with pytest.raises(BadRequestError) as e:
        q(es, f"FROM {idx} | LOOKUP JOIN {normal} ON cat | LIMIT 1")
    assert "lookup" in str(e.value)
    cols, rows = q(es, f"FROM {idx} | LOOKUP JOIN {lookup} ON cat | STATS n = COUNT(*) BY label | SORT label")
    assert cols == ["n", "label"] and rows == [[833, "one"], [834, "zero"], [833, None]]   # c2 는 매칭 없음 → null (left join). SORT 는 null 을 마지막에


def test_multi_index_union_and_formats(es, idx, index):
    other = index(prefix="esql-other", settings={"number_of_replicas": 0}, mappings={"properties": {"cat": {"type": "keyword"}, "extra": {"type": "keyword"}}})
    es.index(index=other, document={"cat": "zzz", "extra": "only-here"}, refresh=True)
    cols, rows = q(es, f'FROM {idx},{other} METADATA _index | WHERE cat == "zzz" OR price == 0 | KEEP _index, cat, price, extra | SORT cat')
    assert cols == ["_index", "cat", "price", "extra"]
    assert rows == [[idx, "c0", 0, None], [other, "zzz", None, "only-here"]]           # 없는 열은 null
    csv = es.esql.query(query=f"FROM {idx} | KEEP cat, price | SORT price | LIMIT 2", format="csv")
    assert csv.body.strip().splitlines() == ["cat,price", "c0,0", "c1,1"]
    col = es.esql.query(query=f"FROM {idx} | KEEP price | SORT price | LIMIT 3", columnar=True)
    assert col["values"] == [[0, 1, 2]]
