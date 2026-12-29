# OpenSearch

한 줄 요약: OpenSearch 는 Elasticsearch 7.10.2 에서 갈라져 나온(2021, Apache 2.0) 분산 검색·분석 엔진이다. 역색인/샤드/쿼리 DSL 같은 뼈대는 Elasticsearch 와 같지만, **보안·k-NN·ISM·SQL/PPL·alerting 같은 핵심 기능이 번들 플러그인(`_plugins/...`)으로 들어 있고 전부 무료**라는 점, 그리고 2021 이후 각자 다르게 진화한 부분(segment replication, search pipeline, 하이브리드 검색, Data Prepper, cluster manager 용어)이 다르다. 데이터 파이프라인에서는 로그/이벤트 검색 출구와 벡터·하이브리드 검색 백엔드로 쓰기 때문에 배운다. [elasticsearch 주제](../elasticsearch/README.md) 와 같은 순서로 가면서 **다른 점을 테스트로 확인**하는 것이 목표다.

- 버전: 서버 `opensearchproject/opensearch:3.10.1` + `analysis-nori` 플러그인 (`Dockerfile` 로 고정), 클라이언트 `opensearch-py 3.2.0`, 16장용 `confluent-kafka 2.16.2` + Data Prepper `2.17.1` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12
- 서버 띄우기: `cp .env.example .env` (admin 비밀번호) 뒤 `docker compose up -d --wait --build` (단일 노드 `https://127.0.0.1:19250`, 보안 플러그인 on: 데모 인증서 + `admin`/`LEARN_OPENSEARCH_PASSWORD`). 내리기: `docker compose down -v`
  - UI 가 필요하면 `docker compose --profile dashboards up -d --wait --build` → OpenSearch Dashboards `http://127.0.0.1:15601`
- 08장은 3 노드 클러스터도 필요: `docker compose -f docker-compose.cluster.yml up -d --wait --build` (`https://127.0.0.1:19251~19253`, 단일 노드와 동시에 띄운다). 없으면 그 장만 skip
- 16장은 kafka 주제의 브로커(`127.0.0.1:19092`, `kafka/docker-compose.yml`, 네트워크 `kafka_default`) 와 Data Prepper 이미지(`opensearchproject/data-prepper:2.17.1`) 가 필요. 테스트가 `prepper/pipelines.yaml.template` 을 `.env` 값으로 렌더링한 뒤 `docker compose --profile prepper up -d --no-deps data-prepper` 로 띄우고 끝나면 지운다 (코어 API `http://127.0.0.1:14900`). 없으면 skip
- 14장은 ML Commons 에 사전 학습 임베딩 모델(all-MiniLM-L6-v2, 첫 실행 때 다운로드 ~20초) 을 등록·배포한다. 단일 노드 1GB 힙이라 테스트가 `plugins.ml_commons.*` 설정을 바꿨다 되돌린다
- 15장 스냅샷 저장소는 compose 의 `os-snapshots` volume. 2026-12-29 이전에 만든 volume 은 root 소유라 `docker exec -u root learn-opensearch chown opensearch:opensearch /usr/share/opensearch/snapshots` 가 필요하다 (Dockerfile 이 디렉터리를 미리 만들어 새 volume 은 괜찮다)
- 테스트: `uv sync && uv run pytest` (서버가 없으면 skip). 테스트는 `learn-` 접두어 + uuid 인덱스를 만들고 끝나면 지운다. 다른 서버는 `LEARN_OPENSEARCH_URL` (실제 운영 클러스터에 절대 돌리지 않는다)
- 공식 문서: https://docs.opensearch.org/latest/ , REST API: https://docs.opensearch.org/latest/api-reference/ , Python 클라이언트: https://docs.opensearch.org/latest/clients/python-low-level/

## 목차

네 묶음으로 간다. **문서와 색인** (00~03: 환경/보안 기본, CRUD/refresh, 매핑, 분석기) → **검색** (04~07: 쿼리 DSL, 점수, 페이지네이션/PIT, 집계) → **분산과 쓰기 내부** (08~11: 샤드/복제/segment replication, bulk/세그먼트, alias/reindex/template, data stream/ISM) → **OpenSearch 고유 플러그인과 운영** (12~16: 보안, SQL/PPL, k-NN/하이브리드, 스냅샷/alerting, Kafka/Data Prepper + Elasticsearch 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경: 단일 노드, 보안 플러그인, 클라이언트](notes/00-setup.md) | docker compose 로 서버(보안 플러그인 데모 설정: 자체 서명 TLS + admin 비밀번호), `OpenSearch` 클라이언트(`use_ssl`/`verify_certs=False`/basic auth), `info`/`cluster.health`/`_cat/plugins`(번들 플러그인 목록), 인덱스→문서→검색→삭제 왕복, 인증 없이 붙으면 401, ES 7.10.2 fork 배경과 버전 번호 | 서버가 뜨면 어떤 상태(green/yellow)이고 왜인가? 번들 플러그인은 무엇이 들어 있나? | ✅ |
| 01 | [문서 CRUD, 버전, near real-time](notes/01-documents.md) | `index`/`get`/`update`/`delete`, `_id` 자동 생성, `_version`/`_seq_no`/`_primary_term` 낙관적 동시성(`if_seq_no`), `update` 의 partial/script/upsert, `refresh` 와 검색 가시성, 삭제는 tombstone, `_mget`, 타입(`_doc`) 없는 API | index 직후 search 하면 보이나? get 은? | ✅ |
| 02 | [매핑: 동적 매핑, text vs keyword, OpenSearch 고유 타입](notes/02-mapping.md) | 동적 매핑 추정(문자열 → text + keyword, 날짜 감지), 명시 매핑, 타입 변경 불가, `dynamic: strict/false`, `index: false`, `doc_values`, `_source`; OpenSearch 고유 `match_only_text`(점수 없는 로그용 text), `flat_object`(JSON 통째로, 매핑 폭발 방지), derived field(검색 시 계산 필드) | `"2026-01-01"` 문자열은 무슨 타입이 되나? 로그 메시지에 text 대신 뭘 쓰나? | ✅ |
| 03 | [분석기와 역색인](notes/03-analyzers.md) | `_analyze` 로 토큰 보기, standard 분석기, 커스텀 analyzer(tokenizer + filter), nori 한국어 형태소(`analysis-nori` 플러그인 설치), 색인 시 vs 검색 시 분석기, `term` 이 text 필드에서 안 맞는 이유, `_termvectors`, `normalizer` | `term: "OpenSearch"` 가 text 필드에서 왜 0건인가? | ✅ |
| 04 | [검색 DSL: match, term, bool, 쿼리 vs 필터](notes/04-query-dsl.md) | `match`(operator/minimum_should_match), `match_phrase`(slop), `term`/`terms`/`range`/`exists`, `bool` 의 must/should/must_not/filter, 필터 컨텍스트는 점수 없음·캐시, `_source` 필터링, `query_string`/`simple_query_string`, search template(`_scripts` + `_search/template`) | `filter` 와 `must` 의 결과 집합은 같은데 뭐가 다른가? | ✅ |
| 05 | [relevance: BM25, explain, boost, function_score, search pipeline](notes/05-relevance.md) | `_score` 원리(BM25: tf, idf, 필드 길이), `explain=True`, 필드 `boost`, `multi_match` best_fields/most_fields/cross_fields, `function_score`/`script_score`, `constant_score`, `dfs_query_then_fetch`; OpenSearch 고유 **search pipeline**(요청/응답 프로세서: `filter_query`, `rename_field`, `oversample`/`truncate_hits`, 인덱스 기본 파이프라인) | 같은 단어가 2번 나온 문서가 항상 더 높나? 검색 결과 후처리를 서버에 둘 수 있나? | ✅ |
| 06 | [페이지네이션, 정렬, PIT, 대량 읽기](notes/06-pagination.md) | `from`/`size` 와 `max_result_window`(10000), 정렬(`sort`, tiebreaker, `_doc`), `search_after` + **Point in Time**(OpenSearch 는 `_search/point_in_time` API, `create_pit`/`delete_pit`, `_cat/pit_segments`), `scroll` 은 왜 레거시인가, `track_total_hits`, `helpers.scan` | 10001번째 결과를 어떻게 가져오나? PIT 가 살아 있는 동안 삭제된 문서는 보이나? | ✅ |
| 07 | [집계(aggregations)](notes/07-aggregations.md) | metric(`avg`/`stats`/`percentiles`/`cardinality` 근사), bucket(`terms`/`histogram`/`date_histogram`/`range`/`filters`/`multi_terms`), 하위 집계, pipeline(`bucket_sort`/`cumulative_sum`), `size=0`, text 필드엔 `fielddata` 없이 집계 불가 → keyword, `terms` 의 `doc_count_error_upper_bound` | text 필드로 terms 집계하면 왜 오류인가? | ✅ |
| 08 | [샤드, 복제, 클러스터, segment replication](notes/08-shards-cluster.md) | 3 노드 클러스터(`cluster.initial_cluster_manager_nodes`), `number_of_shards` 불변 / `number_of_replicas` 변경, `_cat/shards`, `_id` → 샤드 라우팅(`routing`), 노드 하나 내리면 yellow → replica 승격 → 복귀 green, `_cluster/allocation/explain`; OpenSearch 고유 **segment replication**(`index.replication.type: SEGMENT`, document vs segment 복제, replica 의 `_cat/segment_replication`) | 노드 하나가 죽으면 인덱스는 읽고 쓸 수 있나? segment replication 이면 replica 검색 결과가 늦게 보이나? | ✅ |
| 09 | [bulk 와 인덱싱 내부: translog, refresh, 세그먼트](notes/09-bulk-indexing.md) | `helpers.bulk`/`streaming_bulk`/`parallel_bulk`, 부분 실패(`BulkIndexError`), `_op_type` index/create/update/delete, `refresh_interval=-1` 로 대량 적재, translog/`flush`, 세그먼트 불변(`_cat/segments`), `forcemerge`, `refresh` 와 `flush` 차이, concurrent segment search 설정 | bulk 에서 한 건이 실패하면 나머지는? 세그먼트 수는 왜 늘었다 줄었다 하나? | ✅ |
| 10 | [alias, reindex, index template](notes/10-alias-reindex-template.md) | 매핑 변경 = 새 인덱스 + `reindex`, alias 로 무중단 교체(`actions` 원자적), 쓰기 alias(`is_write_index`), 필터 alias, index template(패턴 + component template, priority), `reindex` 의 `script`/`query`/`slices` | 매핑을 바꾸면서 서비스를 안 멈추려면? | ✅ |
| 11 | [data stream, ISM(Index State Management), rollover](notes/11-datastream-ism.md) | data stream(`@timestamp`, 쓰기는 최신 backing index, `create` 만), `_rollover` 조건, **ISM 정책**(states/transitions/actions: rollover → replica_count → delete, `ism_template` 자동 적용, `_plugins/_ism/explain`, `job_interval` 줄여 관찰), ES ILM 과 대응 | ISM 정책이 인덱스에 붙고 실행되기까지 무엇이 일어나나? rollover 뒤 쓰기는 어디로 가나? | ✅ |
| 12 | [보안 플러그인: 사용자, 역할, DLS/FLS](notes/12-security.md) | 데모 설정의 구조(`admin`, `kibanaserver` 등 내부 사용자, 인증서 기반 admin), `_plugins/_security/api` 로 internal user/role/role mapping 생성, 인덱스 패턴 권한과 action group, 권한 없는 요청은 403, **DLS**(문서 수준)/**FLS**(필드 수준)/field masking, `_plugins/_security/authinfo`, 설정 변경 핫리로드 | 읽기 전용 사용자가 쓰기를 하면 어떤 오류인가? DLS 가 걸린 사용자에게 집계 결과는 어떻게 보이나? | ✅ |
| 13 | [SQL 과 PPL 플러그인](notes/13-sql-ppl.md) | `_plugins/_sql`(SELECT/WHERE/GROUP BY/ORDER BY/LIMIT, JOIN 제한, `format=json/jdbc/csv`, 커서로 페이지네이션, `_explain` 으로 DSL 변환 보기), `_plugins/_ppl`(`source=idx \| where \| stats ... by \| sort \| fields`), 쿼리 DSL 집계와 결과 비교, 동일 질문 SQL/PPL/DSL 3 종 비교 | SQL 플러그인은 쿼리 DSL 을 대체하나? 어떤 때 쓰나? | ✅ |
| 14 | [벡터 검색: k-NN 플러그인, 하이브리드 검색](notes/14-vector-search.md) | `knn_vector` 매핑(dimension, `method`: hnsw + engine lucene/faiss, space_type), `knn` 쿼리(k, 근사라 recall < 1 가능), 필터(efficient filtering vs post-filter), `script_score` 의 `knn_score` 정확 탐색, **하이브리드 검색**(`hybrid` 쿼리 + search pipeline `normalization-processor`: min_max/rrf 결합), **neural search**(ML Commons 에 로컬 임베딩 모델 등록/배포 → `text_embedding` ingest processor + `neural` 쿼리, `neural_query_enricher`) | kNN 결과가 brute-force 와 다를 수 있는 이유는? BM25 점수와 코사인 점수를 어떻게 합치나? | ✅ |
| 15 | [운영: 스냅샷/복원, _cat, 클러스터 설정, alerting](notes/15-operations.md) | fs 저장소(`path.repo`) 등록, `snapshot.create` → 인덱스 삭제 → `restore`(이름 바꿔 복원), 증분 스냅샷, `_cat/indices\|nodes\|health`, `cluster.put_settings` persistent/transient 와 `defaults`, `_nodes/stats`/`_tasks`/hot_threads; **Alerting 플러그인**(query-level monitor + trigger → Notifications 채널(webhook) 로 알림, `_plugins/_alerting/monitors/_execute`) | 스냅샷 두 번 찍으면 두 번째는 전체를 다시 복사하나? 모니터가 trigger 되면 무엇이 어디로 가나? | ✅ |
| 16 | [Kafka → OpenSearch 파이프라인과 Data Prepper, Elasticsearch 비교](notes/16-kafka-data-prepper.md) | consumer 가 배치로 읽어 `bulk` 적재, `_id = topic-partition-offset` 멱등, 적재 후 commit(at-least-once + 멱등), `index` vs `create`(409) 재처리; **Data Prepper**(`kafka` source → `opensearch` sink 파이프라인 yaml, 코드 없는 적재), elasticsearch 주제와 비교 정리(API 호환성, 플러그인 vs x-pack, 라이선스) | consumer 가 commit 전에 죽어 재처리하면 문서가 두 개 생기나? Data Prepper 는 무엇을 대신해 주나? | |

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경: 단일 노드, 보안 플러그인, 클라이언트](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [문서 CRUD, 버전, near real-time](notes/01-documents.md) | [test_01_documents.py](tests/test_01_documents.py) |
| 02 | [매핑: 동적 매핑, text vs keyword, OpenSearch 고유 타입](notes/02-mapping.md) | [test_02_mapping.py](tests/test_02_mapping.py) |
| 03 | [분석기와 역색인](notes/03-analyzers.md) | [test_03_analyzers.py](tests/test_03_analyzers.py) |
| 04 | [검색 DSL: match, term, bool, 쿼리 vs 필터](notes/04-query-dsl.md) | [test_04_query_dsl.py](tests/test_04_query_dsl.py) |
| 05 | [relevance: BM25, explain, boost, function_score, search pipeline](notes/05-relevance.md) | [test_05_relevance.py](tests/test_05_relevance.py) |
| 06 | [페이지네이션, 정렬, PIT, 대량 읽기](notes/06-pagination.md) | [test_06_pagination.py](tests/test_06_pagination.py) |
| 07 | [집계(aggregations)](notes/07-aggregations.md) | [test_07_aggregations.py](tests/test_07_aggregations.py) |
| 08 | [샤드, 복제, 클러스터, segment replication](notes/08-shards-cluster.md) | [test_08_shards_cluster.py](tests/test_08_shards_cluster.py) |
| 09 | [bulk 와 인덱싱 내부: translog, refresh, 세그먼트](notes/09-bulk-indexing.md) | [test_09_bulk_indexing.py](tests/test_09_bulk_indexing.py) |
| 10 | [alias, reindex, index template](notes/10-alias-reindex-template.md) | [test_10_alias_reindex_template.py](tests/test_10_alias_reindex_template.py) |
| 11 | [data stream, ISM(Index State Management), rollover](notes/11-datastream-ism.md) | [test_11_datastream_ism.py](tests/test_11_datastream_ism.py) |
| 12 | [보안 플러그인: 사용자, 역할, DLS/FLS](notes/12-security.md) | [test_12_security.py](tests/test_12_security.py) |
| 13 | [SQL 과 PPL 플러그인](notes/13-sql-ppl.md) | [test_13_sql_ppl.py](tests/test_13_sql_ppl.py) |
| 14 | [벡터 검색: k-NN 플러그인, 하이브리드 검색](notes/14-vector-search.md) | [test_14_vector_search.py](tests/test_14_vector_search.py) |
| 15 | [운영: 스냅샷/복원, _cat, 클러스터 설정, alerting](notes/15-operations.md) | [test_15_operations.py](tests/test_15_operations.py) |
