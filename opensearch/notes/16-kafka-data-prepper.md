# 16. Kafka → OpenSearch 파이프라인과 Data Prepper, Elasticsearch 비교

**한 줄 요약**: Kafka 에서 OpenSearch 로 넣는 길은 둘이다. (1) 직접 consumer 를 짜서 bulk 로 넣되 `_id` 를 `topic-partition-offset`(또는 메시지의 키) 로 두면 at-least-once 재처리에도 중복이 없다(`index` 는 버전만 올리고 `create` 는 409 로 재처리를 센다). (2) Data Prepper 는 OpenSearch 프로젝트의 수집기(Logstash 자리) 로 YAML 만으로 `kafka source → processor → opensearch sink` 를 만든다. 마지막으로 OpenSearch 와 Elasticsearch 는 같은 뿌리(ES 7.10.2) 지만 식별자(`distribution: opensearch`), `_plugins/*` 네임스페이스, 라이선스/기능 범위가 다르다.

## 핵심 개념

- **consumer → bulk 멱등**: `enable.auto.commit=false` 로 읽고, 문서를 `{"_id": f"{topic}-{partition}-{offset}"}` 로 bulk 한 뒤 커밋한다. 커밋 전에 죽어 같은 메시지를 다시 읽어도 같은 `_id` 라 문서 수가 그대로다(`index` 면 `_version` 2, `create` 면 전부 409 → `raise_on_error=False` 로 받아 셀 수 있다). 키가 있는 메시지면 비즈니스 키를 `_id` 로 써 최신 상태로 덮어쓰기(upsert) 한다. 메시지에 Kafka 메타(partition/offset) 를 같이 저장하면 추적이 쉽다.
- **Data Prepper**: 컨테이너 `opensearchproject/data-prepper:2.17.1`, `pipelines/pipelines.yaml` + `config/data-prepper-config.yaml`(`ssl: false` 로 코어 API `:4900` 평문). 파이프라인 = `source`(kafka: `bootstrap_servers`, `topics[].name/group_id/auto_offset_reset/serde_format: json`, **`encryption.type: none`** — 기본이 ssl 이라 평문 브로커엔 "terminated during authentication") → `processor`(`add_entries`, `rename_keys`, `date from_time_received`, 그 밖에 grok/parse_json/mutate/aggregate/…) → `sink`(opensearch: `hosts/username/password/insecure`, `index`, `document_id: "${/id}"` 로 멱등, `bulk_size`(MB)/`flush_timeout`). 코어 API `/list`(파이프라인 목록) 와 `/metrics/prometheus`(`<pipeline>_opensearch_documentsSuccess_total` 등). 비밀번호는 템플릿(`prepper/pipelines.yaml.template`) 을 테스트가 `.env` 값으로 렌더링해 `.opensearch/prepper/pipelines.yaml`(gitignore) 로 마운트한다. kafka 주제의 브로커엔 `kafka_default` 네트워크로 붙는다(`networks: [default, kafka]`, external).
- **OpenSearch vs Elasticsearch** (3.10 vs 8.x/9.x 기준):
  | | OpenSearch | Elasticsearch |
  |---|---|---|
  | 라이선스 | Apache 2.0 전부 (보안/alerting/ML/벡터 포함) | Elastic License/SSPL + AGPL(2024~), 일부 기능은 유료 티어 |
  | `GET /` | `version.distribution: opensearch`, `number: 3.x`, `minimum_wire_compatibility_version: 2.19.0`, Lucene 10 | `number: 8/9.x`, `build_flavor` |
  | 플러그인 REST | `_plugins/_security`, `_plugins/_sql`, `_plugins/_ism`, `_plugins/_ml`, `_plugins/_alerting` | `_security`, `_sql`, `_ilm`, `_ml`, `_watcher`(X-Pack) |
  | 벡터 | k-NN 플러그인(faiss/lucene/nmslib), neural-search, hybrid+RRF 무료 | `dense_vector` + `knn`, RRF/ELSER/inference 일부 유료 |
  | 생애주기 | ISM(상태 기계) | ILM |
  | 쿼리 언어 | DSL + SQL/PPL 플러그인 | DSL + EQL/ES|QL/SQL(일부 유료) |
  | 클라이언트 | opensearch-py / OpenSearch Dashboards | elasticsearch-py(8.x 는 OpenSearch 에 붙지 않는다: product check) / Kibana |
  | 호환 모드 | 1.x/2.x 의 `compatibility.override_main_response_version`(7.10.2 로 보고) 은 3.x 에서 제거 | - |
  | 수집기 | Data Prepper, Logstash OSS(opensearch output), Fluent Bit | Logstash, Beats/Elastic Agent |
  | 용어 | cluster_manager, `_cat/nodes` 열 `cluster_manager` | master |

## 헷갈렸던 점 / 함정

- `docker compose --profile prepper up -d data-prepper` 는 `depends_on` 때문에 compose 파일을 고친 뒤면 opensearch 컨테이너까지 재생성한다(돌고 있던 테스트가 연결 오류로 죽는다). 테스트는 `--no-deps` 로 띄운다.
- confluent-kafka 는 읽은 게 없을 때 `commit()` 하면 `_NO_OFFSET` 예외.
- Data Prepper 기동 중 `/list` 는 연결 거부/리셋이라 `wait_for` 안에서 예외를 잡아야 한다. 토픽은 미리 있어야 한다(`auto.create.topics.enable=false`).
- `requests`/Data Prepper 의 Kafka 컨슈머 그룹은 컨테이너를 지워도 브로커에 오프셋이 남으므로 같은 토픽을 재사용하면 이전 메시지는 다시 안 온다(테스트는 batch id 로 자기 문서만 센다).

## 오해 → 실제

- **오해**: Data Prepper kafka source 는 기본으로 평문 브로커에 붙을 것이다.
  **실제**: `encryption.type` 기본값이 `ssl` 이라 "Connection ... terminated during authentication" 으로 영원히 재시도한다. `type: none` 을 줘야 한다. `prepper` 픽스처.
- **오해**: 3.x 에도 `compatibility.override_main_response_version` 로 7.10.2 흉내를 낼 수 있을 것이다.
  **실제**: `settings_exception: not recognized` (3.0 에서 제거). `test_opensearch_vs_elasticsearch_api_surface`.

## 스스로 답해볼 질문

- consumer 가 bulk 뒤 커밋 전에 죽으면? → 같은 메시지를 다시 처리하지만 `_id` 가 같아 중복 없음 (`test_consumer_to_bulk_idempotent`).
- Logstash 없이 코드 없이 Kafka → OpenSearch 를 하려면? → Data Prepper YAML (`test_data_prepper_kafka_to_opensearch`).

## 대응 테스트

- [tests/test_16_kafka_data_prepper.py](../tests/test_16_kafka_data_prepper.py)

## 참고

- Data Prepper: https://docs.opensearch.org/latest/data-prepper/index/ , kafka source: https://docs.opensearch.org/latest/data-prepper/pipelines/configuration/sources/kafka/ , opensearch sink: https://docs.opensearch.org/latest/data-prepper/pipelines/configuration/sinks/opensearch/ , 코어 API: https://docs.opensearch.org/latest/data-prepper/managing-data-prepper/core-apis/
- bulk API: https://docs.opensearch.org/latest/api-reference/document-apis/bulk/
- OpenSearch 3.0 변경(호환 설정 제거 등): https://docs.opensearch.org/latest/breaking-changes/
- OpenSearch 프로젝트 FAQ(Elasticsearch 와의 관계): https://opensearch.org/faq/
