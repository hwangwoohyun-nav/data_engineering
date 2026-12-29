"""notes/02-mapping.md 의 증거: 동적 매핑 추정, text+keyword multi-field, 타입 변경 불가, dynamic strict, numeric/date detection, index/doc_values, OpenSearch 고유 match_only_text/flat_object/derived."""
import pytest
from opensearchpy import RequestError


def test_dynamic_mapping_guesses(osc, index):
    name = index(prefix="dyn", settings={"number_of_replicas": 0})
    osc.index(index=name, id="1", refresh=True, body={
        "s": "hello", "d": "2026-01-01", "dt": "2026-01-01T10:00:00Z", "n": 1, "f": 1.5, "b": True,
        "arr": [1, 2], "obj": {"a": "x"}, "ip": "10.0.0.1", "num_str": "42"})
    props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert props["s"] == {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}   # 문자열 → text + .keyword
    assert props["d"]["type"] == "date" and props["dt"]["type"] == "date"    # date_detection 기본 on (yyyy-MM-dd, ISO)
    assert props["n"]["type"] == "long" and props["f"]["type"] == "float" and props["b"]["type"] == "boolean"
    assert props["arr"]["type"] == "long"                                     # 배열은 타입이 아니다: 원소 타입으로
    assert props["obj"]["properties"]["a"]["type"] == "text"                  # 객체는 properties 로 평탄화
    assert props["ip"]["type"] == "text" and props["num_str"]["type"] == "text"   # ip/숫자 문자열은 추정 안 함 (numeric_detection 기본 off)

    # text 는 전문 검색, .keyword 는 정확 일치/집계/정렬
    assert osc.search(index=name, body={"query": {"match": {"s": "HELLO"}}})["hits"]["total"]["value"] == 1
    assert osc.search(index=name, body={"query": {"term": {"s.keyword": "HELLO"}}})["hits"]["total"]["value"] == 0
    assert osc.search(index=name, body={"query": {"term": {"s.keyword": "hello"}}})["hits"]["total"]["value"] == 1


def test_field_type_is_immutable_but_new_fields_and_some_params_ok(osc, index):
    name = index(prefix="imm", settings={"number_of_replicas": 0}, mappings={"properties": {"a": {"type": "keyword"}}})
    with pytest.raises(RequestError) as e:
        osc.indices.put_mapping(index=name, body={"properties": {"a": {"type": "text"}}})
    assert "cannot be changed from type [keyword] to [text]" in e.value.info["error"]["reason"]
    osc.indices.put_mapping(index=name, body={"properties": {"b": {"type": "integer"}, "a": {"type": "keyword", "ignore_above": 10}}})   # 추가 / 일부 파라미터는 됨
    props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert props["b"]["type"] == "integer" and props["a"]["ignore_above"] == 10
    # 이미 long 으로 잡힌 필드에 문자열을 넣으면 거부 (문서 단위 실패)
    osc.index(index=name, id="1", body={"b": 1})
    with pytest.raises(RequestError) as e:
        osc.index(index=name, id="2", body={"b": "not a number"})
    assert e.value.error == "mapper_parsing_exception"


def test_dynamic_strict_false_and_detection(osc, index):
    name = index(prefix="strict", settings={"number_of_replicas": 0}, mappings={
        "dynamic": "strict", "numeric_detection": True,
        "properties": {"a": {"type": "keyword"}, "inner": {"dynamic": True, "properties": {}},
                       "blob": {"type": "object", "dynamic": False}}})
    with pytest.raises(RequestError) as e:
        osc.index(index=name, id="1", body={"a": "x", "zz": 1})
    assert e.value.error == "strict_dynamic_mapping_exception"
    osc.index(index=name, id="1", refresh=True, body={"a": "x", "inner": {"new": "42"}, "blob": {"anything": {"goes": 1}}})
    props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert props["inner"]["properties"]["new"]["type"] == "long"     # 하위 객체만 동적 허용 + numeric_detection 으로 "42" → long
    assert "properties" not in props["blob"]                           # dynamic:false 는 저장만 하고 매핑/색인 안 함
    assert osc.get(index=name, id="1")["_source"]["blob"] == {"anything": {"goes": 1}}
    assert osc.search(index=name, body={"query": {"term": {"blob.anything.goes": 1}}})["hits"]["total"]["value"] == 0


def test_index_false_doc_values_false_source_false(osc, index):
    name = index(prefix="opts", settings={"number_of_replicas": 0}, mappings={"properties": {
        "noidx": {"type": "keyword", "index": False},          # 역색인 없음. 그래도 doc_values 로 term 검색은 된다 (느림)
        "nodv": {"type": "keyword", "doc_values": False},      # 검색 가능, 집계/정렬 불가
        "neither": {"type": "keyword", "index": False, "doc_values": False},   # 저장만: 검색도 집계도 불가
        "both": {"type": "keyword"}}})
    osc.index(index=name, id="1", refresh=True, body={"noidx": "a", "nodv": "b", "neither": "n", "both": "c"})
    assert osc.search(index=name, body={"query": {"term": {"noidx": "a"}}})["hits"]["total"]["value"] == 1   # doc values 만으로 검색 (스캔)
    with pytest.raises(RequestError) as e:
        osc.search(index=name, body={"query": {"term": {"neither": "n"}}})
    assert "both not indexed, and does not have doc_values enabled" in e.value.info["error"]["root_cause"][0]["reason"]
    assert osc.get(index=name, id="1")["_source"]["neither"] == "n"
    assert osc.search(index=name, body={"size": 0, "aggs": {"x": {"terms": {"field": "noidx"}}}})["aggregations"]["x"]["buckets"][0]["key"] == "a"
    assert osc.search(index=name, body={"query": {"term": {"nodv": "b"}}})["hits"]["total"]["value"] == 1
    with pytest.raises(RequestError) as e:
        osc.search(index=name, body={"size": 0, "aggs": {"x": {"terms": {"field": "nodv"}}}})
    assert "fielddata is unsupported on fields of type [keyword]. Use doc values instead" in e.value.info["error"]["root_cause"][0]["reason"]

    nosrc = index(prefix="nosrc", settings={"number_of_replicas": 0}, mappings={"_source": {"enabled": False}, "properties": {"k": {"type": "keyword"}}})
    osc.index(index=nosrc, id="1", refresh=True, body={"k": "v"})
    assert "_source" not in osc.get(index=nosrc, id="1")                        # 검색은 되지만 원문은 없다 (update/reindex 불가)
    assert osc.search(index=nosrc, body={"query": {"term": {"k": "v"}}})["hits"]["total"]["value"] == 1


def test_match_only_text_constant_score(osc, index):
    """로그용 text: 빈도/위치/norm 을 안 저장해 작고 빠르다. 점수는 모두 1.0(상수), phrase 는 되지만 느리다."""
    name = index(prefix="mot", settings={"number_of_replicas": 0}, mappings={"properties": {
        "msg": {"type": "match_only_text"}, "txt": {"type": "text"}}})
    osc.index(index=name, id="1", body={"msg": "error disk full on node", "txt": "error disk full on node"})
    osc.index(index=name, id="2", body={"msg": "disk disk disk", "txt": "disk disk disk"}, refresh=True)
    mot = osc.search(index=name, body={"query": {"match": {"msg": "disk"}}})["hits"]["hits"]
    assert sorted(h["_score"] for h in mot) == [1.0, 1.0]                            # tf 가 달라도 상수
    txt = osc.search(index=name, body={"query": {"match": {"txt": "disk"}}})["hits"]["hits"]
    assert txt[0]["_id"] == "2" and txt[0]["_score"] > txt[1]["_score"]              # 보통 text 는 BM25 로 차이가 난다
    assert osc.search(index=name, body={"query": {"match_phrase": {"msg": "disk full"}}})["hits"]["total"]["value"] == 1
    assert osc.search(index=name, body={"query": {"match": {"msg": "disk"}}, "highlight": {"fields": {"msg": {}}}})["hits"]["hits"][0]["highlight"]["msg"]
    props = osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]
    assert props["msg"] == {"type": "match_only_text"}
    with pytest.raises(RequestError):                                                 # 집계는 text 와 마찬가지로 불가
        osc.search(index=name, body={"size": 0, "aggs": {"x": {"terms": {"field": "msg"}}}})


def test_flat_object_stores_json_as_one_field(osc, index):
    """flat_object: 하위 키를 매핑에 올리지 않고(매핑 폭발 방지) 전체를 한 필드로 저장. 점 경로로 정확 일치/range/exists 는 되지만 값은 전부 문자열(keyword) 취급."""
    name = index(prefix="flat", settings={"number_of_replicas": 0}, mappings={"properties": {"meta": {"type": "flat_object"}}})
    osc.index(index=name, id="1", body={"meta": {"host": "a", "n": 10, "s": "Hello World", "labels": {"env": "prod"}}})
    osc.index(index=name, id="2", body={"meta": {"host": "b", "n": 9, "s": "hello", "labels": {"env": "dev"}}}, refresh=True)
    assert osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]["meta"] == {"type": "flat_object"}   # 하위 키가 매핑에 안 생긴다
    assert osc.indices.get_field_mapping(index=name, fields="meta.n")[name]["mappings"] == {}

    q = lambda body: osc.search(index=name, body={"query": body})["hits"]["total"]["value"]
    assert q({"term": {"meta.labels.env": "prod"}}) == 1
    assert q({"term": {"meta": "prod"}}) == 1                          # 루트 필드로 찾으면 어떤 키든 값이 맞으면 된다
    assert q({"term": {"meta.s": "Hello World"}}) == 1 and q({"match": {"meta.s": "hello"}}) == 1   # 분석 없음: 대소문자 그대로
    assert q({"exists": {"field": "meta.s"}}) == 2
    # 숫자 비교는 숫자가 아니라 문자열(사전순) 이다: "9" >= "10"
    assert q({"range": {"meta.n": {"gte": 10}}}) == 2
    assert q({"range": {"meta.n": {"gte": 9, "lte": 9}}}) == 1
    with pytest.raises(RequestError):                                   # 정렬/집계는 지원 안 함 (필요한 값은 바깥 필드로 뺀다)
        osc.search(index=name, body={"sort": [{"meta.n": "desc"}]})


def test_derived_fields_computed_at_search_time(osc, index):
    """derived field: 색인하지 않고 검색 때 스크립트로 계산. 매핑의 `derived` 또는 요청의 `derived` 에 정의. term/range/집계는 되지만 정렬은 (아직) 안 된다."""
    name = index(prefix="derived", settings={"number_of_replicas": 0},
                 mappings={"properties": {"ts": {"type": "date"}, "msg": {"type": "text"}},
                           "derived": {"hour": {"type": "long", "script": {"source": "emit(doc['ts'].value.getHour())"}}}})
    osc.index(index=name, id="1", body={"ts": "2026-01-01T10:30:00Z", "msg": "a"})
    osc.index(index=name, id="2", body={"ts": "2026-01-01T11:30:00Z", "msg": "b"}, refresh=True)
    r = osc.search(index=name, body={"query": {"term": {"hour": 11}}, "fields": ["hour"]})
    assert r["hits"]["total"]["value"] == 1 and r["hits"]["hits"][0]["fields"] == {"hour": [11]}
    assert r["hits"]["hits"][0]["_source"] == {"ts": "2026-01-01T11:30:00Z", "msg": "b"}   # _source 에는 없다 (저장 안 됨)
    assert "hour" not in osc.indices.get_mapping(index=name)[name]["mappings"]["properties"]

    # 요청 시점 정의 (매핑과 같은 이름이면 요청이 우선)
    body = {"derived": {"minute": {"type": "long", "script": "emit(doc['ts'].value.getMinute())"}},
            "size": 0, "aggs": {"m": {"terms": {"field": "minute"}}}}
    assert osc.search(index=name, body=body)["aggregations"]["m"]["buckets"] == [{"key": 30, "doc_count": 2}]
    r = osc.search(index=name, body={"sort": [{"hour": "desc"}]})
    assert [h["_id"] for h in r["hits"]["hits"]] == ["1", "2"]          # 정렬은 오류 없이 무시된다 (문서 순서 그대로)
