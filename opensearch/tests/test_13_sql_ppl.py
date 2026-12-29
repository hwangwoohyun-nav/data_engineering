"""notes/13-sql-ppl.md 의 증거: _plugins/_sql(SELECT/GROUP BY/ORDER BY/LIMIT, 응답 형식, fetch_size 커서, _explain 으로 DSL 변환, JOIN), _plugins/_ppl(파이프 문법), 쿼리 DSL 집계와 같은 결과, 오류 형식."""
import uuid

import pytest
import requests
from opensearchpy import RequestError, SerializationError, TransportError
from opensearchpy.helpers import bulk

from conftest import PASSWORD, URL

N = 300


@pytest.fixture(scope="module")
def idx(osc):
    name = "learn-sql-" + uuid.uuid4().hex[:8]
    osc.indices.create(index=name, body={"settings": {"number_of_replicas": 0}, "mappings": {"properties": {
        "cat": {"type": "keyword"}, "price": {"type": "double"}, "ts": {"type": "date"}, "title": {"type": "text"}, "tags": {"type": "keyword"}, "meta": {"type": "object"}}}})
    bulk(osc, ({"_index": name, "_id": str(i), "cat": "abcd"[i % 4], "price": i * 1.5, "ts": f"2026-01-{1 + i % 28:02d}", "title": f"item {i} fox",
                "tags": ["t1", "t2"] if i % 2 else ["t1"], "meta": {"a": i}} for i in range(N)), refresh=True)
    yield name
    osc.indices.delete(index=name, ignore_unavailable=True)


def sql(osc, query, **kw):
    return osc.http.post("/_plugins/_sql", body={"query": query, **kw})


def ppl(osc, query):
    return osc.http.post("/_plugins/_ppl", body={"query": query})


def test_sql_select_group_order_limit(osc, idx):
    r = sql(osc, f"SELECT cat, avg(price) AS p, count(*) AS c FROM {idx} WHERE price > 10 GROUP BY cat ORDER BY p DESC, cat LIMIT 2")
    assert r["schema"] == [{"name": "cat", "type": "keyword"}, {"name": "avg(price)", "alias": "p", "type": "double"}, {"name": "count(*)", "alias": "c", "type": "long"}]
    assert r["status"] == 200 and r["total"] == 2 and r["size"] == 2
    # 같은 질문을 쿼리 DSL 집계로: 결과가 같다 (SQL 은 DSL 로 번역된다)
    dsl = osc.search(index=idx, body={"size": 0, "query": {"range": {"price": {"gt": 10}}},
                                      "aggs": {"c": {"terms": {"field": "cat", "order": [{"p": "desc"}, {"_key": "asc"}], "size": 2}, "aggs": {"p": {"avg": {"field": "price"}}}}}})
    expect = [[b["key"], b["p"]["value"], b["doc_count"]] for b in dsl["aggregations"]["c"]["buckets"]]
    assert [[row[0], pytest.approx(row[1]), row[2]] for row in r["datarows"]] == expect
    # 기본 결과 상한은 plugins.query.size_limit(10000). 300 건은 전부 온다
    r = sql(osc, f"SELECT cat FROM {idx}")
    assert r["total"] == N and len(r["datarows"]) == N
    assert osc.cluster.get_settings(include_defaults=True)["defaults"]["plugins"]["query"]["size_limit"] == "10000"
    # 객체/배열/날짜 함수
    assert sql(osc, f"SELECT meta.a, tags FROM {idx} WHERE meta.a = 1")["datarows"] == [[1, ["t1", "t2"]]]
    assert sql(osc, f"SELECT ts, DAY_OF_WEEK(ts) FROM {idx} WHERE meta.a = 0")["datarows"] == [["2026-01-01 00:00:00", 5]]


def test_sql_text_field_semantics(osc, idx):
    """text 필드의 `=` 는 term(정확 토큰) 으로 번역돼 분석된 필드와 안 맞는다. 전문 검색은 match()/LIKE 함수를 쓴다."""
    assert sql(osc, f"SELECT count(*) FROM {idx} WHERE title = 'item 1 fox'")["datarows"] == [[0]]
    assert sql(osc, f"SELECT count(*) FROM {idx} WHERE match(title, 'fox')")["datarows"] == [[N]]
    assert sql(osc, f"SELECT count(*) FROM {idx} WHERE title LIKE '%fox%'")["datarows"] == [[N]]
    assert sql(osc, f"SELECT title FROM {idx} WHERE match(title, 'item 7') AND meta.a = 7")["datarows"] == [["item 7 fox"]]


def test_sql_formats_and_cursor(osc, idx):
    # jdbc(기본과 같은 schema/datarows) / csv / raw. csv 응답의 Content-Type 이 `plain/text`(오타) 라 opensearch-py 가 역직렬화 못 한다 → requests 로
    with pytest.raises(SerializationError):
        osc.http.post("/_plugins/_sql?format=csv", body={"query": f"SELECT cat, price FROM {idx} ORDER BY price LIMIT 2"})
    r = requests.post(f"{URL}/_plugins/_sql?format=csv", json={"query": f"SELECT cat, price FROM {idx} ORDER BY price LIMIT 2"}, auth=("admin", PASSWORD), verify=False)
    assert r.headers["content-type"].startswith("plain/text") and r.text == "cat,price\na,0.0\nb,1.5"
    r = requests.post(f"{URL}/_plugins/_sql?format=jdbc", json={"query": f"SELECT cat FROM {idx} LIMIT 1"}, auth=("admin", PASSWORD), verify=False).json()
    assert r["schema"] == [{"name": "cat", "type": "keyword"}] and r["datarows"] == [["a"]]
    # 커서: fetch_size 를 주면 그만큼 + cursor 문자열, 다음 페이지는 cursor 만 보낸다. 끝나면 close
    r = sql(osc, f"SELECT cat FROM {idx} ORDER BY price", fetch_size=100)
    assert len(r["datarows"]) == 100 and r["total"] == 100 and r["cursor"]
    pages, cur = 1, r["cursor"]
    while True:
        r = osc.http.post("/_plugins/_sql", body={"cursor": cur})
        pages += 1
        if "cursor" not in r or not r["datarows"]:
            break
        cur = r["cursor"]
    assert pages >= 3                                                              # 100 + 100 + 100 (+ 빈 마지막 페이지)
    r = sql(osc, f"SELECT cat FROM {idx}", fetch_size=50)
    assert osc.http.post("/_plugins/_sql/close", body={"cursor": r["cursor"]}) == {"succeeded": True}


def test_sql_explain_shows_dsl_translation(osc, idx):
    """_explain 으로 SQL 이 어떤 쿼리 DSL(+집계) 로 바뀌는지 본다. 집계 GROUP BY 는 composite 집계로 간다."""
    plan = osc.http.post("/_plugins/_sql/_explain", body={"query": f"SELECT cat, count(*) FROM {idx} WHERE price > 10 GROUP BY cat"})
    root = plan["root"]
    assert root["name"] == "ProjectOperator"
    scan = root["children"][0]
    assert scan["name"] == "OpenSearchIndexScan"
    req = scan["description"]["request"]
    assert '"range":{"price":{"from":10' in req and '"composite_buckets":{"composite"' in req and '"size":0' in req   # 필터 + composite 집계, hits 는 0
    # JOIN 은 3.x 의 Calcite 엔진에서 지원된다 (2.x 에선 제한적). 조인된 결과에 대한 집계는 아직 불가
    r = sql(osc, f"SELECT a.cat, b.price FROM {idx} a JOIN {idx} b ON a.price = b.price WHERE a.price < 2 ORDER BY b.price")
    assert r["datarows"] == [["a", 0.0], ["b", 1.5]]
    assert sql(osc, f"SELECT a.cat FROM {idx} a JOIN {idx} b ON a.meta.a = b.meta.a WHERE a.price < 2")["datarows"] == []   # 객체 하위 필드 조인 키는 조용히 0건
    with pytest.raises(RequestError) as e:
        sql(osc, f"SELECT a.cat, count(*) FROM {idx} a JOIN {idx} b ON a.cat = b.cat GROUP BY a.cat")
    assert "JOIN queries do not support aggregations" in e.value.error


def test_ppl_pipeline(osc, idx):
    """PPL: source=idx | where | stats ... by | sort | head | fields | eval. 로그 탐색(Splunk 식) 문법. 결과 형식은 SQL 과 같다."""
    r = ppl(osc, f"source={idx} | where price > 100 | stats avg(price) as p, count() as c by cat | sort - p, + cat | head 2")
    assert [c["name"] for c in r["schema"]] == ["p", "c", "cat"]
    s = sql(osc, f"SELECT avg(price) AS p, count(*) AS c, cat FROM {idx} WHERE price > 100 GROUP BY cat ORDER BY p DESC, cat LIMIT 2")
    assert r["datarows"] == s["datarows"]                                           # 같은 엔진, 같은 결과
    assert ppl(osc, f"source={idx} | eval x = price * 2 | where meta.a = 3 | fields price, x")["datarows"] == [[4.5, 9.0]]
    assert ppl(osc, f"source={idx} | where match(title, 'fox') | stats count() as n")["datarows"] == [[N]]
    first_week = sum(1 for i in range(N) if i % 28 < 4)                                 # 1/1(목)~1/4(일) 은 12/29(월) 주
    assert ppl(osc, f"source={idx} | stats count() as n by span(ts, 1w)")["datarows"][0] == [first_week, "2025-12-29 00:00:00"]
    plan = osc.http.post("/_plugins/_ppl/_explain", body={"query": f"source={idx} | where cat='a' | stats count() by cat"})
    assert "LogicalAggregate" in plan["calcite"]["logical"] and "CalciteLogicalIndexScan" in plan["calcite"]["logical"]   # 3.x: Calcite 논리 계획


def test_error_formats(osc, idx):
    with pytest.raises(TransportError) as e:                                        # 없는 인덱스: 404 + {error: {code, type, reason, location}}
        ppl(osc, "source=learn-nope-zzz | head 1")
    assert e.value.status_code == 404 and '"code": "INDEX_NOT_FOUND"' in e.value.error   # 본문이 info 가 아니라 error 문자열에 들어온다 (플러그인 응답 형식)
    with pytest.raises(RequestError) as e:                                          # 없는 열: 400 (의미 분석 오류)
        sql(osc, f"SELECT nope FROM {idx}")
    assert e.value.status_code == 400 and "nope" in e.value.error
    with pytest.raises(RequestError) as e:                                          # 문법 오류
        sql(osc, f"SELEC cat FROM {idx}")
    assert e.value.status_code == 400
