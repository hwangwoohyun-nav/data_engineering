"""notes/03-analyzers.md 의 증거: _analyze, standard/커스텀 분석기, nori 한국어 형태소, 색인 vs 검색 분석기, term 이 text 에서 안 맞는 이유, normalizer, _termvectors."""
import pytest


def tokens(osc, index=None, **body):
    return [t["token"] for t in osc.indices.analyze(index=index, body=body)["tokens"]]


def test_builtin_analyzers(osc):
    text = "The Quick-Brown fox's OpenSearch 3.10!"
    assert tokens(osc, analyzer="standard", text=text) == ["the", "quick", "brown", "fox's", "opensearch", "3.10"]   # 유니코드 단어 경계 + 소문자, 불용어 제거 없음
    assert tokens(osc, analyzer="simple", text=text) == ["the", "quick", "brown", "fox", "s", "opensearch"]           # 글자 아닌 곳마다 자름 (숫자도 버림)
    assert tokens(osc, analyzer="whitespace", text="Hello, World!") == ["Hello,", "World!"]                          # 공백만, 소문자화 없음
    assert tokens(osc, analyzer="keyword", text="Hello World") == ["Hello World"]                                     # 토큰 하나 (keyword 타입이 쓰는 것)
    assert tokens(osc, analyzer="english", text="The foxes are running quickly") == ["fox", "run", "quickli"]       # 불용어 + 어간 추출(stemmer 는 사전이 아님: quickli)
    detail = osc.indices.analyze(body={"analyzer": "standard", "text": "a b", "explain": True})["detail"]
    assert detail["analyzer"]["name"] == "standard" and "tokenizer" not in detail       # 내장 분석기는 한 덩어리로 보인다
    detail = osc.indices.analyze(body={"tokenizer": "standard", "filter": ["lowercase"], "text": "a b", "explain": True})["detail"]
    assert detail["tokenizer"]["name"] == "standard" and [f["name"] for f in detail["tokenfilters"]] == ["lowercase"]   # 커스텀은 단계별


def test_custom_analyzer_pipeline(osc, index):
    """analyzer = char_filter(0+) → tokenizer(1) → token filter(0+). 인라인으로 실험하고 인덱스 설정에 이름 붙여 쓴다."""
    assert tokens(osc, char_filter=["html_strip"], tokenizer="standard", filter=["lowercase"], text="<b>Bold</b> Text") == ["bold", "text"]
    assert tokens(osc, tokenizer="standard", filter=["lowercase", {"type": "edge_ngram", "min_gram": 2, "max_gram": 4}], text="Search") == ["se", "sea", "sear"]
    name = index(prefix="custom", settings={"number_of_replicas": 0, "analysis": {
        "filter": {"my_syn": {"type": "synonym", "synonyms": ["os, opensearch", "k8s => kubernetes"]}},
        "analyzer": {"tech": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "my_syn"]}}}},
        mappings={"properties": {"body": {"type": "text", "analyzer": "tech"}}})
    assert tokens(osc, index=name, analyzer="tech", text="OS on K8s") == ["os", "opensearch", "on", "kubernetes"]   # 동의어는 같은 position 에 추가
    assert tokens(osc, index=name, field="body", text="K8s") == ["kubernetes"]                                    # field= 로 그 필드의 분석기
    osc.index(index=name, id="1", body={"body": "we run OpenSearch on k8s"}, refresh=True)
    assert osc.search(index=name, body={"query": {"match": {"body": "kubernetes"}}})["hits"]["total"]["value"] == 1   # 색인 때 k8s → kubernetes
    assert osc.search(index=name, body={"query": {"match": {"body": "os"}}})["hits"]["total"]["value"] == 1           # 검색어 os → os, opensearch


def test_nori_korean(osc, index):
    """analysis-nori: 형태소 분석(사전 기반). standard 는 한국어를 공백 단위로만 자른다."""
    assert tokens(osc, analyzer="standard", text="아버지가 방에 들어가신다") == ["아버지가", "방에", "들어가신다"]   # 조사가 붙은 채
    assert tokens(osc, analyzer="nori", text="아버지가 방에 들어가신다") == ["아버지", "방", "들어가"]           # 조사/어미 제거(nori_part_of_speech) + 어간
    assert tokens(osc, tokenizer="nori_tokenizer", text="아버지가 방에 들어가신다") == ["아버지", "가", "방", "에", "들어가", "시", "ㄴ다"]   # tokenizer 만이면 조사/어미도 토큰 (신다 → 시 + ㄴ다 로 형태소 분해)
    first = osc.indices.analyze(body={"tokenizer": "nori_tokenizer", "text": "들어가신다", "explain": True})["detail"]["tokenizer"]["tokens"][0]
    assert first["token"] == "들어가" and first["leftPOS"] == "VV(Verb)"                                      # 품사 태그

    # 복합어: decompound_mode none/discard(기본)/mixed. 사전에 '서울특별시' 는 없고 '서울' + '특별시'(복합어) 로 잡힌다
    assert tokens(osc, tokenizer="nori_tokenizer", text="서울특별시") == ["서울", "특별", "시"]                                   # discard: 복합어 원형 버리고 성분만
    assert tokens(osc, tokenizer={"type": "nori_tokenizer", "decompound_mode": "none"}, text="서울특별시") == ["서울", "특별시"]   # none: 복합어 그대로
    mixed = osc.indices.analyze(body={"tokenizer": {"type": "nori_tokenizer", "decompound_mode": "mixed"}, "text": "서울특별시", "explain": True})["detail"]["tokenizer"]["tokens"]
    assert [(t["token"], t["position"], t["positionLength"]) for t in mixed] == [("서울", 0, 1), ("특별시", 1, 2), ("특별", 1, 1), ("시", 2, 1)]   # mixed: 원형(positionLength 2) + 성분
    # 사용자 사전: 신조어/고유명사
    assert tokens(osc, tokenizer="nori_tokenizer", text="데이터엔지니어링") == ["데이터", "엔지니어링"]
    assert tokens(osc, tokenizer={"type": "nori_tokenizer", "user_dictionary_rules": ["데이터엔지니어링"]}, text="데이터엔지니어링") == ["데이터엔지니어링"]

    name = index(prefix="nori", settings={"number_of_replicas": 0, "analysis": {
        "tokenizer": {"ko_tok": {"type": "nori_tokenizer", "decompound_mode": "mixed"}},
        "analyzer": {"ko": {"type": "custom", "tokenizer": "ko_tok", "filter": ["nori_part_of_speech", "nori_readingform", "lowercase"]}}}},
        mappings={"properties": {"t": {"type": "text", "analyzer": "ko"}}})
    osc.index(index=name, id="1", body={"t": "서울특별시의 데이터 엔지니어가 방에 들어가신다"}, refresh=True)
    hit = lambda q: osc.search(index=name, body={"query": {"match": {"t": q}}})["hits"]["total"]["value"]
    assert hit("서울") == 1 and hit("서울특별시") == 1 and hit("들어가다") == 1    # 어간이 같으면 활용형이 달라도 맞는다
    assert hit("부산") == 0
    assert tokens(osc, index=name, analyzer="ko", text="漢字") == ["한자"]            # nori_readingform: 한자 → 한글 독음


def test_term_vs_match_on_text(osc, index):
    """term 은 분석 없이 역색인의 토큰과 그대로 비교한다. text 필드의 토큰은 소문자이므로 'OpenSearch' 는 0건."""
    name = index(prefix="tm", settings={"number_of_replicas": 0}, mappings={"properties": {"t": {"type": "text"}, "k": {"type": "keyword"}}})
    osc.index(index=name, id="1", body={"t": "OpenSearch rocks", "k": "OpenSearch rocks"}, refresh=True)
    q = lambda body: osc.search(index=name, body={"query": body})["hits"]["total"]["value"]
    assert q({"term": {"t": "OpenSearch"}}) == 0 and q({"term": {"t": "opensearch"}}) == 1   # 역색인엔 'opensearch'
    assert q({"match": {"t": "OpenSearch"}}) == 1                                              # match 는 검색어도 분석
    assert q({"term": {"k": "OpenSearch rocks"}}) == 1 and q({"term": {"k": "opensearch rocks"}}) == 0   # keyword 는 원문 그대로 하나
    assert q({"match": {"k": "OpenSearch"}}) == 0                                              # keyword 에 match 는 분석 없이 전체 일치


def test_index_vs_search_analyzer(osc, index):
    """자동완성: 색인 땐 edge_ngram 으로 접두어를 다 만들고, 검색 땐 standard 로 검색어를 그대로 둔다. 둘을 같게 하면 검색어도 쪼개져 엉뚱한 것이 맞는다."""
    settings = {"number_of_replicas": 0, "analysis": {
        "filter": {"eg": {"type": "edge_ngram", "min_gram": 2, "max_gram": 10}},
        "analyzer": {"ac_index": {"tokenizer": "standard", "filter": ["lowercase", "eg"]},
                     "ac_search": {"tokenizer": "standard", "filter": ["lowercase"]}}}}
    good = index(prefix="ac", settings=settings, mappings={"properties": {"n": {"type": "text", "analyzer": "ac_index", "search_analyzer": "ac_search"}}})
    bad = index(prefix="ac2", settings=settings, mappings={"properties": {"n": {"type": "text", "analyzer": "ac_index"}}})
    for name in (good, bad):
        osc.index(index=name, id="1", body={"n": "opensearch"})
        osc.index(index=name, id="2", body={"n": "openai"}, refresh=True)
    hits = lambda name, q: sorted(h["_id"] for h in osc.search(index=name, body={"query": {"match": {"n": q}}})["hits"]["hits"])
    assert hits(good, "opens") == ["1"]                 # 접두어 'opens' 는 opensearch 만
    assert hits(bad, "opens") == ["1", "2"]             # 검색어도 op, ope, open, opens 로 쪼개져 openai 까지 맞는다
    m = osc.indices.get_mapping(index=good)[good]["mappings"]["properties"]["n"]
    assert m["analyzer"] == "ac_index" and m["search_analyzer"] == "ac_search"


def test_keyword_normalizer(osc, index):
    """keyword 는 분석기를 못 쓰지만 normalizer(토큰 하나짜리 필터 체인) 로 소문자/trim 정도는 된다. 집계 키도 정규화된 값."""
    name = index(prefix="norm", settings={"number_of_replicas": 0, "analysis": {
        "normalizer": {"lc": {"type": "custom", "filter": ["lowercase", "trim"]}}}},
        mappings={"properties": {"tag": {"type": "keyword", "normalizer": "lc"}}})
    osc.index(index=name, id="1", body={"tag": "  Kafka "})
    osc.index(index=name, id="2", body={"tag": "kafka"}, refresh=True)
    assert osc.search(index=name, body={"query": {"term": {"tag": "KAFKA"}}})["hits"]["total"]["value"] == 2   # 검색어도 normalizer 적용
    buckets = osc.search(index=name, body={"size": 0, "aggs": {"t": {"terms": {"field": "tag"}}}})["aggregations"]["t"]["buckets"]
    assert buckets == [{"key": "kafka", "doc_count": 2}]
    assert osc.get(index=name, id="1")["_source"]["tag"] == "  Kafka "                                          # _source 는 원문


def test_termvectors_show_inverted_index_entry(osc, index):
    """_termvectors 로 한 문서의 필드가 어떤 토큰/빈도/위치로 색인됐는지 본다 (term_vector 설정 없어도 즉석 계산)."""
    name = index(prefix="tv", settings={"number_of_replicas": 0}, mappings={"properties": {"t": {"type": "text"}}})
    osc.index(index=name, id="1", body={"t": "to be or not to be"}, refresh=True)
    tv = osc.termvectors(index=name, id="1", fields=["t"], term_statistics=True)["term_vectors"]["t"]
    terms = tv["terms"]
    assert set(terms) == {"to", "be", "or", "not"}
    assert terms["to"]["term_freq"] == 2 and [t["position"] for t in terms["to"]["tokens"]] == [0, 4]
    assert terms["be"]["tokens"][1]["start_offset"] == 16 and terms["be"]["tokens"][1]["end_offset"] == 18
    assert tv["field_statistics"]["doc_count"] == 1 and terms["to"]["doc_freq"] == 1
