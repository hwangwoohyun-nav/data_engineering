"""notes/03-analyzers.md 의 증거: _analyze 로 토큰 보기, 내장/커스텀 분석기, nori 한국어, 색인/검색 분석기 분리, normalizer, termvectors."""
import pytest
from elasticsearch import BadRequestError


def tokens(es, **kw):
    return [t["token"] for t in es.indices.analyze(**kw)["tokens"]]


def test_standard_and_english_analyzers(es):
    text = "The Quick-Brown fox's Jumps!"
    assert tokens(es, analyzer="standard", text=text) == ["the", "quick", "brown", "fox's", "jumps"]   # 소문자, 구두점 제거, 어간 그대로
    assert tokens(es, analyzer="english", text=text) == ["quick", "brown", "fox", "jump"]              # 불용어 제거, 소유격 제거, 어간 추출
    assert tokens(es, analyzer="whitespace", text=text) == ["The", "Quick-Brown", "fox's", "Jumps!"]
    assert tokens(es, analyzer="keyword", text=text) == [text]                                           # 통째 하나


def test_analyzer_is_tokenizer_plus_filters(es):
    """analyzer = char_filter* → tokenizer → token filter*. 조각을 직접 조합해 _analyze 할 수 있다."""
    t = tokens(es, tokenizer="standard", filter=["lowercase", "asciifolding"], text="Café Déjà")
    assert t == ["cafe", "deja"]
    t = tokens(es, tokenizer="standard", filter=["lowercase", {"type": "stop", "stopwords": ["the", "a"]}], text="The a Cat")
    assert t == ["cat"]
    detail = es.indices.analyze(tokenizer="standard", filter=["lowercase"], text="Hi There", explain=True)["detail"]
    assert detail["tokenizer"]["name"] == "standard" and [f["name"] for f in detail["tokenfilters"]] == ["lowercase"]
    positions = [(t["token"], t["position"], t["start_offset"]) for t in es.indices.analyze(analyzer="standard", text="Hi There")["tokens"]]
    assert positions == [("hi", 0, 0), ("there", 1, 3)]


def test_custom_analyzer_with_synonyms(es, index):
    idx = index(prefix="syn", settings={
        "number_of_replicas": 0,
        "analysis": {
            "filter": {"my_syn": {"type": "synonym", "synonyms": ["quick, fast, rapid", "es => elasticsearch"]}},
            "analyzer": {"my_an": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "my_syn"]}},
        }}, mappings={"properties": {"body": {"type": "text", "analyzer": "my_an"}}})
    assert tokens(es, index=idx, analyzer="my_an", text="Quick ES") == ["quick", "fast", "rapid", "elasticsearch"]   # 동의어가 같은 position 에 추가
    es.index(index=idx, id="1", document={"body": "a quick fox"}, refresh=True)
    hit = lambda q: es.search(index=idx, query=q)["hits"]["total"]["value"]
    assert hit({"match": {"body": "fast"}}) == 1                    # 색인 시 quick → quick/fast/rapid 로 확장됨
    assert hit({"term": {"body": "rapid"}}) == 1                    # 역색인에 rapid 가 실제로 있다
    assert hit({"term": {"body": "Quick"}}) == 0                    # term 은 분석 안 함: 대문자 term 없음


def test_nori_korean(es, index):
    text = "동해물과 백두산이 마르고 닳도록"
    assert tokens(es, analyzer="standard", text=text) == ["동해물과", "백두산이", "마르고", "닳도록"]   # 공백 단위: 조사 붙은 채
    nori = tokens(es, analyzer="nori", text=text)
    assert nori == ["동해", "물", "백두", "산", "마르", "닳"]        # 조사/어미(과, 이, 고, 도록)는 기본 POS 필터가 제거. 백두산은 복합어 분해
    raw = es.indices.analyze(tokenizer="nori_tokenizer", text="백두산이", explain=True)["detail"]["tokenizer"]["tokens"]
    assert [(t["token"], t["leftPOS"].split("(")[0]) for t in raw] == [("백두", "NNG"), ("산", "NNG"), ("이", "JKS")]

    # decompound_mode: discard(기본, 복합어 버리고 조각만) / none(복합어만) / mixed(둘 다, 복합어는 positionLength 2)
    def tok(mode):
        r = es.indices.analyze(tokenizer={"type": "nori_tokenizer", "decompound_mode": mode}, text="백두산", explain=True)
        return [(t["token"], t["positionLength"]) for t in r["detail"]["tokenizer"]["tokens"]]
    assert tok("discard") == [("백두", 1), ("산", 1)]
    assert tok("none") == [("백두산", 1)]
    assert tok("mixed") == [("백두산", 2), ("백두", 1), ("산", 1)]

    idx = index(prefix="ko", settings={"number_of_replicas": 0}, mappings={"properties": {
        "std": {"type": "text"}, "ko": {"type": "text", "analyzer": "nori"}}})
    es.index(index=idx, id="1", document={"std": text, "ko": text}, refresh=True)
    hit = lambda q: es.search(index=idx, query=q)["hits"]["total"]["value"]
    assert hit({"match": {"std": "백두산"}}) == 0                   # "백두산이" 라는 토큰만 있다
    assert hit({"match": {"ko": "백두산"}}) == 1                    # 검색어도 백두+산 으로 분해되므로 맞는다
    assert hit({"match_phrase": {"ko": "백두산"}}) == 1             # 분해된 조각이 인접 position 이라 phrase 도 맞는다
    assert hit({"match": {"ko": "산"}}) == 1                         # 대신 "산" 만으로도 맞는다 (discard 모드의 대가)
    assert hit({"match": {"ko": "마르다"}}) == 1                     # 용언 어간 "마르" 로 맞는다


def test_index_vs_search_analyzer_edge_ngram(es, index):
    analysis = {
        "filter": {"edge": {"type": "edge_ngram", "min_gram": 1, "max_gram": 10}},
        "analyzer": {"autocomplete": {"tokenizer": "standard", "filter": ["lowercase", "edge"]}},
    }
    same = index(prefix="ac1", settings={"number_of_replicas": 0, "analysis": analysis},
                 mappings={"properties": {"name": {"type": "text", "analyzer": "autocomplete"}}})
    split = index(prefix="ac2", settings={"number_of_replicas": 0, "analysis": analysis},
                  mappings={"properties": {"name": {"type": "text", "analyzer": "autocomplete", "search_analyzer": "standard"}}})
    for idx in (same, split):
        es.index(index=idx, id="1", document={"name": "Elasticsearch"}, refresh=True)
    assert tokens(es, index=same, field="name", text="Ela") == ["e", "el", "ela"]
    hit = lambda idx, q: es.search(index=idx, query={"match": {"name": q}})["hits"]["total"]["value"]
    assert hit(same, "ela") == 1 and hit(split, "ela") == 1
    assert hit(same, "elx") == 1       # 검색어도 e/el/elx 로 쪼개져 e, el 이 맞아 버린다 (오탐)
    assert hit(split, "elx") == 0      # 검색 분석기는 standard: "elx" 토큰 하나 → 없음
    assert hit(same, "elx xyz") == 1   # match 기본 operator=or: 한 토큰만 맞아도 hit


def test_keyword_normalizer(es, index):
    idx = index(prefix="norm", settings={"number_of_replicas": 0, "analysis": {
        "normalizer": {"lc": {"type": "custom", "filter": ["lowercase", "asciifolding"]}}}},
        mappings={"properties": {"code": {"type": "keyword", "normalizer": "lc"}}})
    es.index(index=idx, id="1", document={"code": "Café-01"}, refresh=True)
    assert es.search(index=idx, query={"term": {"code": "cafe-01"}})["hits"]["total"]["value"] == 1   # term 도 normalizer 를 탄다
    assert es.search(index=idx, query={"term": {"code": "Café-01"}})["hits"]["total"]["value"] == 1
    b = es.search(index=idx, size=0, aggs={"g": {"terms": {"field": "code"}}})["aggregations"]["g"]["buckets"]
    assert b[0]["key"] == "cafe-01"                                   # 집계 키도 정규화된 값


def test_termvectors_shows_inverted_index_entry(es, index):
    idx = index(prefix="tv", settings={"number_of_replicas": 0}, mappings={"properties": {"body": {"type": "text", "term_vector": "with_positions_offsets"}}})
    es.index(index=idx, id="1", document={"body": "to be or not to be"}, refresh=True)
    terms = es.termvectors(index=idx, id="1", fields=["body"], term_statistics=True)["term_vectors"]["body"]["terms"]
    assert set(terms) == {"to", "be", "or", "not"}
    assert terms["to"]["term_freq"] == 2 and [t["position"] for t in terms["to"]["tokens"]] == [0, 4]
    assert terms["be"]["doc_freq"] == 1


def test_analysis_settings_need_closed_index(es, index):
    idx = index(prefix="cl", settings={"number_of_replicas": 0})
    new = {"analysis": {"analyzer": {"later": {"tokenizer": "standard", "filter": ["lowercase"]}}}}
    with pytest.raises(BadRequestError) as e:
        es.indices.put_settings(index=idx, settings=new)
    assert "Can't update non dynamic setting(s)" in str(e.value)
    es.indices.close(index=idx)
    es.indices.put_settings(index=idx, settings=new)
    es.indices.open(index=idx)
    assert tokens(es, index=idx, analyzer="later", text="Ab") == ["ab"]
    # 하지만 이미 색인된 문서는 다시 분석되지 않는다: 필드 analyzer 변경은 reindex 가 필요하다 (10장)
