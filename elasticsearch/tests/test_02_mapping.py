"""notes/02-mapping.md 의 증거: 동적 매핑이 고르는 타입, text vs keyword, 매핑 불변, dynamic strict/false, index/doc_values, object vs nested."""
import pytest
from elasticsearch import BadRequestError


def props(es, name):
    return es.indices.get_mapping(index=name)[name]["mappings"]["properties"]


def test_dynamic_mapping_guesses_types(es, index):
    idx = index(prefix="dyn", settings={"number_of_replicas": 0})
    es.index(index=idx, id="1", refresh=True, document={
        "title": "Hello World", "views": 3, "ratio": 0.5, "ok": True,
        "day": "2026-01-01", "stamp": "2026-01-01T10:00:00Z", "numstr": "123",
        "tags": ["a", "b"], "author": {"name": "kim", "age": 30}, "nothing": None,
    })
    p = props(es, idx)
    assert p["title"] == {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
    assert p["views"]["type"] == "long" and p["ratio"]["type"] == "float" and p["ok"]["type"] == "boolean"
    assert p["day"]["type"] == "date" and p["stamp"]["type"] == "date"      # date_detection 기본 on
    assert p["numstr"]["type"] == "text"                                     # numeric_detection 기본 off
    assert p["tags"]["type"] == "text"                                       # 배열은 타입이 아니다: 원소 타입으로
    assert p["author"] == {"properties": {"name": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}, "age": {"type": "long"}}}
    assert "nothing" not in p                                                # null 만 보면 타입을 못 정한다


def test_text_vs_keyword(es, index):
    idx = index(prefix="tk", settings={"number_of_replicas": 0})
    es.index(index=idx, id="1", refresh=True, document={"title": "Hello World"})
    hit = lambda q: es.search(index=idx, query=q)["hits"]["total"]["value"]
    assert hit({"match": {"title": "hello"}}) == 1                  # text: 분석돼 소문자 토큰 [hello, world]
    assert hit({"term": {"title": "hello"}}) == 1
    assert hit({"term": {"title": "Hello"}}) == 0                   # term 은 분석 안 함 → 역색인에 "Hello" 없음
    assert hit({"term": {"title.keyword": "Hello World"}}) == 1     # keyword: 통째로 하나의 term
    assert hit({"term": {"title.keyword": "hello world"}}) == 0
    assert hit({"match": {"title.keyword": "Hello"}}) == 0          # match 도 keyword 필드엔 통째 비교


def test_field_type_cannot_change_but_fields_can_be_added(es, index):
    idx = index(prefix="imm", settings={"number_of_replicas": 0}, mappings={"properties": {"title": {"type": "text"}}})
    with pytest.raises(BadRequestError) as e:
        es.indices.put_mapping(index=idx, properties={"title": {"type": "keyword"}})
    assert "cannot be changed from type [text] to [keyword]" in str(e.value)

    es.indices.put_mapping(index=idx, properties={"views": {"type": "integer"}})             # 새 필드 추가는 됨
    es.indices.put_mapping(index=idx, properties={"title": {"type": "text", "fields": {"raw": {"type": "keyword"}}}})   # multi-field 추가도 됨
    p = props(es, idx)
    assert p["views"]["type"] == "integer" and p["title"]["fields"]["raw"]["type"] == "keyword"


def test_dynamic_strict_and_false(es, index):
    strict = index(prefix="strict", settings={"number_of_replicas": 0}, mappings={"dynamic": "strict", "properties": {"a": {"type": "keyword"}}})
    with pytest.raises(BadRequestError) as e:
        es.index(index=strict, document={"a": "x", "b": "unknown"})
    assert e.value.body["error"]["type"] == "strict_dynamic_mapping_exception"

    loose = index(prefix="loose", settings={"number_of_replicas": 0}, mappings={"dynamic": False, "properties": {"a": {"type": "keyword"}}})
    es.index(index=loose, id="1", document={"a": "x", "b": "unknown"}, refresh=True)
    assert "b" not in props(es, loose)                                                     # 매핑에 안 생김
    assert es.get(index=loose, id="1")["_source"]["b"] == "unknown"                        # _source 엔 남음
    assert es.search(index=loose, query={"match": {"b": "unknown"}})["hits"]["total"]["value"] == 0   # 검색 불가 (오류도 아님)


def test_index_false_and_doc_values_false(es, index):
    idx = index(prefix="opt", settings={"number_of_replicas": 0}, mappings={"properties": {
        "raw": {"type": "keyword", "index": False},          # 역색인 없음. 그래도 doc_values 로 (느리게) 검색되고 집계/정렬 가능
        "none": {"type": "keyword", "index": False, "doc_values": False},   # 둘 다 없음: 검색 불가
        "nosort": {"type": "keyword", "doc_values": False},  # doc_values 없음: 검색 가능, 집계/정렬 불가
    }})
    es.index(index=idx, id="1", document={"raw": "x", "none": "z", "nosort": "y"}, refresh=True)
    r = es.search(index=idx, query={"term": {"raw": "x"}}, profile=True)
    assert r["hits"]["total"]["value"] == 1
    assert "DocValues" in r["profile"]["shards"][0]["searches"][0]["query"][0]["type"]   # 역색인 대신 doc_values 를 훑는 쿼리
    assert es.search(index=idx, size=0, aggs={"g": {"terms": {"field": "raw"}}})["aggregations"]["g"]["buckets"][0]["key"] == "x"
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, query={"term": {"none": "z"}})
    assert "Cannot search on field [none] since it is not indexed nor has doc values" in str(e.value)

    assert es.search(index=idx, query={"term": {"nosort": "y"}})["hits"]["total"]["value"] == 1
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, sort=[{"nosort": "asc"}])
    assert "fielddata" in str(e.value)


def test_text_field_cannot_aggregate_without_fielddata(es, index):
    idx = index(prefix="fd", settings={"number_of_replicas": 0})
    es.index(index=idx, id="1", document={"title": "Hello World"}, refresh=True)
    with pytest.raises(BadRequestError) as e:
        es.search(index=idx, size=0, aggs={"g": {"terms": {"field": "title"}}})
    assert "Text fields are not optimised for operations that require per-document field data" in str(e.value)
    b = es.search(index=idx, size=0, aggs={"g": {"terms": {"field": "title.keyword"}}})["aggregations"]["g"]["buckets"]
    assert b == [{"key": "Hello World", "doc_count": 1}]


def test_coerce_and_malformed(es, index):
    idx = index(prefix="co", settings={"number_of_replicas": 0}, mappings={"properties": {
        "n": {"type": "long"}, "d": {"type": "date"}, "d2": {"type": "date", "ignore_malformed": True}}})
    es.index(index=idx, id="1", document={"n": "42"}, refresh=True)                 # coerce 기본 true: 숫자 문자열 허용
    assert es.search(index=idx, query={"range": {"n": {"gte": 40}}})["hits"]["total"]["value"] == 1
    assert es.get(index=idx, id="1")["_source"]["n"] == "42"                         # _source 는 보낸 그대로
    with pytest.raises(BadRequestError) as e:
        es.index(index=idx, document={"n": "abc"})
    assert e.value.body["error"]["type"] == "document_parsing_exception"
    with pytest.raises(BadRequestError):
        es.index(index=idx, document={"d": "not a date"})
    r = es.index(index=idx, id="2", document={"d2": "not a date"}, refresh=True)   # ignore_malformed: 문서는 들어가고 그 필드만 버림
    assert r["result"] == "created"
    assert es.search(index=idx, query={"exists": {"field": "d2"}})["hits"]["total"]["value"] == 0
    hit = es.search(index=idx, query={"ids": {"values": ["2"]}})["hits"]["hits"][0]
    assert hit["_ignored"] == ["d2"]                                                 # 버린 필드는 검색 hit 의 _ignored 에 표시 (get 엔 없음)


def test_object_array_is_flattened_nested_is_not(es, index):
    doc = {"comments": [{"user": "kim", "stars": 5}, {"user": "lee", "stars": 1}]}
    q = {"bool": {"must": [{"term": {"comments.user": "kim"}}, {"term": {"comments.stars": 1}}]}}   # 그런 댓글은 없다

    obj = index(prefix="obj", settings={"number_of_replicas": 0})
    es.index(index=obj, id="1", document=doc, refresh=True)
    assert props(es, obj)["comments"]["properties"]["stars"]["type"] == "long"      # type 이 object (기본, 표시 안 됨)
    assert es.search(index=obj, query=q)["hits"]["total"]["value"] == 1             # 평탄화: user:[kim,lee], stars:[5,1] 로 섞임

    nested = index(prefix="nested", settings={"number_of_replicas": 0}, mappings={"properties": {"comments": {"type": "nested"}}})
    es.index(index=nested, id="1", document=doc, refresh=True)
    nq = {"nested": {"path": "comments", "query": q}}
    assert es.search(index=nested, query=nq)["hits"]["total"]["value"] == 0         # 댓글 하나 안에서 둘 다 맞아야 함
    assert es.search(index=nested, query=q)["hits"]["total"]["value"] == 0          # nested 필드는 일반 쿼리로 못 봄
    # nested 문서는 내부적으로 별도 Lucene 문서다: 세그먼트 문서 수 = 1 + 2
    es.indices.flush(index=nested)
    seg = es.indices.segments(index=nested)["indices"][nested]["shards"]["0"][0]["segments"]
    assert sum(s["num_docs"] for s in seg.values()) == 3


def test_source_excludes(es, index):
    idx = index(prefix="src", settings={"number_of_replicas": 0}, mappings={"_source": {"excludes": ["secret"]}, "properties": {"secret": {"type": "keyword"}}})
    es.index(index=idx, id="1", document={"a": 1, "secret": "s3"}, refresh=True)
    assert es.get(index=idx, id="1")["_source"] == {"a": 1}                                  # 저장 안 됨
    assert es.search(index=idx, query={"term": {"secret": "s3"}})["hits"]["total"]["value"] == 1   # 색인은 됨
