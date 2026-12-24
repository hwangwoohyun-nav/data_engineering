# Elasticsearch

한 줄 요약: Elasticsearch 는 문서를 **역색인(inverted index)** 으로 저장해 전문 검색과 집계를 빠르게 하는 분산 검색 엔진이다. 데이터 파이프라인에서는 로그/이벤트의 "검색·탐색 출구" 이자 서비스 검색의 백엔드라서 배운다. 핵심은 (1) 문서가 어떻게 토큰이 되어 색인되는지, (2) 쿼리가 어떻게 점수를 매기는지, (3) 샤드/세그먼트/refresh 가 쓰기와 읽기 사이에 무엇을 보장하는지다.

- 버전: 서버 `elasticsearch:9.6.0` + `analysis-nori` 플러그인 (`Dockerfile` 로 고정), 클라이언트 `elasticsearch-py 9.6.2`, 15장용 `confluent-kafka 2.16.2` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 서버 띄우기 (둘 중 하나, 같은 포트/설정):
  - `docker compose up -d --wait --build` (단일 노드 `http://127.0.0.1:19200`, 보안 off, 처음엔 이미지 빌드로 nori 설치). 내리기: `docker compose down -v`
  - docker 를 못 쓰면 `scripts/es-local.sh up` (공식 tar.gz 를 `.es/` 에 풀어 로컬 프로세스로, nori 자동 설치). 내리기: `scripts/es-local.sh down`
- 08장은 3 노드 클러스터도 필요: `docker compose -f docker-compose.cluster.yml up -d --wait` 또는 `scripts/es-local.sh cluster-up` (`http://127.0.0.1:19201~19203`, 단일 노드와 동시에 띄운다). 없으면 그 장만 skip
- 15장은 kafka 주제의 브로커(`127.0.0.1:19092`, `kafka/docker-compose.yml`) 가 필요. 없으면 skip
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 테스트는 `learn-` 접두어 + uuid 인덱스를 만들고 끝나면 지운다.
- 공식 문서: https://www.elastic.co/docs/ , REST API: https://www.elastic.co/docs/api/doc/elasticsearch/ , Python 클라이언트: https://www.elastic.co/docs/reference/elasticsearch/clients/python

## 목차

네 묶음으로 간다. **문서와 색인** (00~03: 환경, CRUD/refresh, 매핑, 분석기) → **검색** (04~07: 쿼리 DSL, 점수, 페이지네이션, 집계) → **분산과 쓰기 내부** (08~11: 샤드/복제, bulk/세그먼트, alias/reindex/template, data stream/ILM) → **확장과 운영** (12~15: 벡터 검색, ES|QL, 스냅샷/운영, Kafka 연계).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 단일 노드와 클라이언트](notes/00-setup.md) | docker compose 또는 로컬 tar.gz(`scripts/es-local.sh`) 로 서버(보안 off), `Elasticsearch` 클라이언트, `info`/`cluster.health`, 인덱스 생성→문서→검색→삭제 왕복, 응답 객체(`ObjectApiResponse`) 다루기 | 서버가 뜨면 어떤 상태(green/yellow)이고 왜인가? | ✅ |
| 01 | [문서 CRUD, 버전, near real-time](notes/01-documents.md) | `index`/`get`/`update`/`delete`, `_id` 자동 생성, `_version`/`_seq_no`/`_primary_term` 로 낙관적 동시성(`if_seq_no`), `update` 의 partial/script/upsert, `refresh` 와 검색 가시성, 삭제는 tombstone | index 직후 search 하면 보이나? get 은? | ✅ |
| 02 | [매핑: 동적 매핑과 text vs keyword](notes/02-mapping.md) | 동적 매핑이 추정하는 타입(문자열 → text + keyword multi-field, 날짜 감지), 명시 매핑, 한번 정한 필드 타입은 못 바꿈(새 필드 추가만), `dynamic: strict/false`, `index: false`, `doc_values`, `_source` | `"2026-01-01"` 문자열은 무슨 타입이 되나? 타입을 바꾸려면? | ✅ |
| 03 | [분석기와 역색인](notes/03-analyzers.md) | `_analyze` 로 토큰 보기, standard 분석기(소문자·토큰화), 커스텀 analyzer(tokenizer + filter), nori 한국어 형태소 분석, 색인 시 vs 검색 시 분석기, `term` 이 text 필드에서 안 맞는 이유, `_termvectors` | `term: "Elasticsearch"` 가 text 필드에서 왜 0건인가? | ✅ |
| 04 | [검색 DSL: match, term, bool, 쿼리 vs 필터](notes/04-query-dsl.md) | `match`(operator/minimum_should_match), `match_phrase`(slop), `term`/`terms`/`range`/`exists`, `bool` 의 must/should/must_not/filter, 필터 컨텍스트는 점수 없음(`_score`=0)·캐시, `_source` 필터링, `query_string` 과 `simple_query_string` | `filter` 와 `must` 의 결과 집합은 같은데 뭐가 다른가? | ✅ |
| 05 | [relevance: BM25, explain, boost, multi_match](notes/05-relevance.md) | `_score` 가 나오는 원리(BM25: tf, idf, 필드 길이), `explain=True`, 필드 `boost`, `multi_match` 의 best_fields/most_fields/cross_fields, `function_score`/`script_score` 로 점수 조작, `constant_score`, 샤드별 idf 차이(`dfs_query_then_fetch`) | 같은 단어가 2번 나온 문서가 항상 더 높나? 짧은 문서는? | ✅ |
| 06 | [페이지네이션, 정렬, 대량 읽기](notes/06-pagination.md) | `from`/`size` 와 `max_result_window`(10000) 초과 오류, 정렬(`sort`, tiebreaker, `_doc`), `search_after` + PIT(point in time) 로 안정된 깊은 페이지네이션, `scroll` 은 왜 레거시인가, `track_total_hits` 의 10000 상한, `helpers.scan` | 10001번째 결과를 어떻게 가져오나? | ✅ |
| 07 | [집계(aggregations)](notes/07-aggregations.md) | metric(`avg`/`stats`/`percentiles`/`cardinality` 근사), bucket(`terms`/`histogram`/`date_histogram`/`range`/`filters`), 하위 집계(bucket 안의 metric), pipeline(`bucket_sort`/`cumulative_sum`), `size=0`, text 필드엔 `fielddata` 없이 집계 불가 → keyword, `terms` 의 `doc_count_error_upper_bound` (샤드 분산 근사) | text 필드로 terms 집계하면 왜 오류인가? | ✅ |
| 08 | [샤드, 복제, 클러스터](notes/08-shards-cluster.md) | 3 노드 클러스터, `number_of_shards` 불변 / `number_of_replicas` 변경 가능, `_cat/shards` 로 primary/replica 배치, `_id` → 샤드 라우팅(`routing` 파라미터), 노드 하나 내리면 yellow → replica 승격 → 다시 올리면 green, 단일 노드에서 replica 1 이면 영원히 yellow, `_cluster/allocation/explain` | 노드 하나가 죽으면 인덱스는 읽고 쓸 수 있나? | ✅ |
| 09 | [bulk 와 인덱싱 내부: translog, refresh, 세그먼트](notes/09-bulk-indexing.md) | `helpers.bulk`/`streaming_bulk`/`parallel_bulk`, 부분 실패(`BulkIndexError`, `raise_on_error`), `_op_type` index/create/update/delete, `refresh_interval=-1` 로 대량 적재, translog/`flush`, 세그먼트는 불변(`_cat/segments`, 삭제는 마킹), `forcemerge`, `refresh` 와 `flush` 의 차이 | bulk 에서 한 건이 실패하면 나머지는? 세그먼트 수는 왜 늘었다 줄었다 하나? | ✅ |
| 10 | [alias, reindex, index template](notes/10-alias-reindex-template.md) | 매핑 변경 = 새 인덱스 + `reindex`, alias 로 무중단 교체(`actions` add/remove 원자적), 쓰기 alias(`is_write_index`), 필터 alias, `index template`(패턴 + component template 조합, priority), `reindex` 의 `script`/`query`/원격 | 매핑을 바꾸면서 서비스를 안 멈추려면? | ✅ |
| 11 | [data stream, ILM, rollover](notes/11-datastream-ilm.md) | 시계열 데이터는 data stream(`@timestamp` 필수, 쓰기는 항상 최신 backing index, `_op_type: create` 만 가능), `_rollover` 조건(max_docs/max_age/max_size), ILM 정책(hot→warm→delete, `poll_interval` 줄여 관찰), `_ilm/explain`, backing index 이름 규칙 | data stream 에 문서를 update 하면? rollover 하면 쓰기가 어디로 가나? | ✅ |
| 12 | [벡터 검색: dense_vector, kNN, 하이브리드](notes/12-vector-search.md) | `dense_vector` 매핑(dims, similarity, HNSW 인덱스), `knn` 검색(k/num_candidates, 근사이므로 recall < 1 가능), 필터와 kNN(pre-filter), `script_score` 의 cosine(정확 탐색), BM25 + kNN 합치기(`rrf` retriever 는 basic 라이선스에서 403 → 클라이언트 RRF / 점수 합산) | kNN 결과가 brute-force 와 다를 수 있는 이유는? | ✅ |
| 13 | [ES\|QL](notes/13-esql.md) | `FROM idx \| WHERE \| STATS ... BY \| SORT \| LIMIT \| EVAL \| KEEP`, `esql.query` 응답 형식(columns/values), `LOOKUP JOIN`(lookup 모드 인덱스), 파라미터 바인딩, 쿼리 DSL 집계와 결과 비교, 기본 LIMIT 1000 | ES\|QL 은 쿼리 DSL 을 대체하나? 어떤 때 쓰나? | ✅ |
| 14 | [운영: 스냅샷/복원, _cat, 클러스터 설정](notes/14-operations.md) | fs 저장소(`path.repo`) 등록, `snapshot.create` → 인덱스 삭제 → `restore`(이름 바꿔 복원), 증분 스냅샷, `_cat/indices|nodes|health`(`format=json`), `cluster.put_settings` persistent/transient 우선순위, `_tasks`, 인덱스 `read_only` 블록, 디스크 워터마크 개념 | 스냅샷 두 번 찍으면 두 번째는 전체를 다시 복사하나? | ✅ |
| 15 | [Kafka → Elasticsearch 파이프라인](notes/15-kafka-pipeline.md) | consumer 가 배치로 읽어 `bulk` 적재, `_id = topic-partition-offset` 으로 멱등(재처리해도 중복 없음), 적재 성공 후 commit(at-least-once + 멱등 = 사실상 exactly-once), 실패 문서는 DLQ 토픽, data stream 으로 적재 (kafka 04/11장과 연결) | consumer 가 commit 전에 죽어 재처리하면 ES 에 문서가 두 개 생기나? | ✅ |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: 단일 노드와 클라이언트](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [문서 CRUD, 버전, near real-time](notes/01-documents.md) | [test_01_documents.py](tests/test_01_documents.py) |
| 02 | [매핑: 동적 매핑과 text vs keyword](notes/02-mapping.md) | [test_02_mapping.py](tests/test_02_mapping.py) |
| 03 | [분석기와 역색인](notes/03-analyzers.md) | [test_03_analyzers.py](tests/test_03_analyzers.py) |
| 04 | [검색 DSL: match, term, bool, 쿼리 vs 필터](notes/04-query-dsl.md) | [test_04_query_dsl.py](tests/test_04_query_dsl.py) |
| 05 | [relevance: BM25, explain, boost, multi_match](notes/05-relevance.md) | [test_05_relevance.py](tests/test_05_relevance.py) |
| 06 | [페이지네이션, 정렬, 대량 읽기](notes/06-pagination.md) | [test_06_pagination.py](tests/test_06_pagination.py) |
| 07 | [집계(aggregations)](notes/07-aggregations.md) | [test_07_aggregations.py](tests/test_07_aggregations.py) |
| 08 | [샤드, 복제, 클러스터](notes/08-shards-cluster.md) | [test_08_shards_cluster.py](tests/test_08_shards_cluster.py) (3 노드 클러스터 필요) |
| 09 | [bulk 와 인덱싱 내부: translog, refresh, 세그먼트](notes/09-bulk-indexing.md) | [test_09_bulk_indexing.py](tests/test_09_bulk_indexing.py) |
| 10 | [alias, reindex, index template](notes/10-alias-reindex-template.md) | [test_10_alias_reindex_template.py](tests/test_10_alias_reindex_template.py) |
| 11 | [data stream, ILM, rollover](notes/11-datastream-ilm.md) | [test_11_datastream_ilm.py](tests/test_11_datastream_ilm.py) |
| 12 | [벡터 검색: dense_vector, kNN, 하이브리드](notes/12-vector-search.md) | [test_12_vector_search.py](tests/test_12_vector_search.py) |
| 13 | [ES\|QL](notes/13-esql.md) | [test_13_esql.py](tests/test_13_esql.py) |
| 14 | [운영: 스냅샷/복원, _cat, 클러스터 설정](notes/14-operations.md) | [test_14_operations.py](tests/test_14_operations.py) |
| 15 | [Kafka → Elasticsearch 파이프라인](notes/15-kafka-pipeline.md) | [test_15_kafka_pipeline.py](tests/test_15_kafka_pipeline.py) (Kafka 브로커 필요) |
