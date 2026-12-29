# 00. 환경: 단일 노드, 보안 플러그인, 클라이언트

**한 줄 요약**: OpenSearch 는 Elasticsearch 7.10.2 에서 갈라진 REST(JSON) 검색 엔진이라 인덱스/문서/샤드 개념과 URL 이 거의 같지만, 공식 이미지는 **보안 플러그인이 켜진 채(HTTPS + admin 비밀번호)** 뜨고 k-NN/ISM/SQL/alerting/ML 같은 기능이 전부 `_plugins/...` 번들 플러그인으로 들어 있다. 클라이언트 `opensearch-py` 는 응답을 그냥 `dict` 로 준다.

## 환경

- 서버 `opensearchproject/opensearch:3.10.1` + `analysis-nori` 플러그인 (`Dockerfile`), 포트 `https://127.0.0.1:19250`. `cp .env.example .env` 로 `LEARN_OPENSEARCH_PASSWORD` 를 두고 `docker compose up -d --wait --build`.
  - `OPENSEARCH_INITIAL_ADMIN_PASSWORD` 가 없거나 약하면(2.12+) 컨테이너가 기동을 거부한다. 데모 설정(`install_demo_configuration.sh`) 이 자체 서명 인증서(root-ca/esnode/kirk) 와 내부 사용자(`admin`, `kibanaserver`, …) 를 넣어 준다.
  - `discovery.type=single-node` 라 부트스트랩 검사(이 머신 `vm.max_map_count=65530`) 를 건너뛴다. 3 노드 compose 는 production 모드이므로 `node.store.allow_mmap=false` 로 피한다 (08장).
- 클라이언트 `opensearch-py==3.2.0`. `OpenSearch(hosts, http_auth=("admin", pw), use_ssl=True, verify_certs=False, ssl_show_warn=False)`. 자체 서명 인증서라 `verify_certs=False`; urllib3 의 `InsecureRequestWarning` 은 pyproject 의 `filterwarnings` 로 막았다.
- 공용 픽스처 `tests/conftest.py`: `osc`(세션, 서버 없으면 skip), `index(prefix, settings=, mappings=)` → `learn-<prefix>-<uuid>` 인덱스를 만들고 테스트 뒤 지운다, `make_client(user=, password=)`(12장), 플러그인 REST 는 `osc.http.get/post/put/delete(path, body=)`.

## 핵심 개념

- **fork 배경**: 2021 년 Elastic 이 라이선스를 SSPL 로 바꾸자 AWS 가 ES 7.10.2 / Kibana 7.10.2 를 Apache 2.0 으로 fork 했다 (지금은 Linux Foundation 산하 OpenSearch Software Foundation). `info()["version"]` 에 `distribution: "opensearch"` 가 있고 번호는 1.x → 2.x → 3.x 로 따로 간다. ES 7.10 호환 API 는 그대로지만 그 뒤 추가된 ES 기능(ES|QL, ILM 등) 은 없고 대신 자기 플러그인이 있다.
- **버전 호환성**: `minimum_index_compatibility_version: 2.0.0`(2.x 인덱스를 그대로 읽음), `minimum_wire_compatibility_version: 2.19.0`(2.19 노드와 한 클러스터로 롤링 업그레이드 가능). 3.x 는 Lucene 10, Java 21.
- **보안 플러그인(security)**: TLS 전용(`http://` 는 연결 자체가 안 됨), 인증 없으면 `401 Unauthorized`(`WWW-Authenticate: Basic realm="OpenSearch Security"`). 사용자/역할/권한은 `.opendistro_security` 시스템 인덱스에 저장되고 `_plugins/_security/api` 로 관리한다 (12장). `_plugins/_security/authinfo` 가 "나는 누구인가"(사용자, backend_roles, roles=`all_access`) 를 준다. 데모 설정은 감사 로그(audit log) 도 켜서 `security-auditlog-<날짜>` 인덱스에 인증 실패 같은 이벤트를 쌓는다.
- **번들 플러그인**: `_cat/plugins` 에 25개 이상. security, knn, neural-search, ml(ml-commons), index-management(ISM), sql, alerting, notifications, job-scheduler, anomaly-detection, cross-cluster-replication, observability, performance-analyzer, query-insights 등. 이들은 각자 시스템 인덱스를 만들어서 **빈 클러스터도 처음부터 샤드가 있다** (`.opendistro_security`, `.plugins-ml-config`, `.opensearch-sap-log-types-config`). 이들은 replica 0 이라 green 이지만, ISM/alerting 을 한 번 쓰면 `.opendistro-ism-config`/`.opendistro-alerting-*` 가 **replica 1** 로 생겨 단일 노드 클러스터는 그 뒤로 계속 yellow 다 (11/15장 뒤 `_cat/indices?health=yellow` 로 확인).
- **노드 역할**: `cluster_manager, data, ingest, remote_cluster_client`. ES 의 `master` 를 2.x 에서 `cluster_manager` 로 바꿨고, API 응답은 `discovered_master` 와 `discovered_cluster_manager` 를 둘 다 준다. ES 의 `ml`/`transform` 역할은 없다.
- **인덱스 기본값**: `number_of_shards: 1`, `number_of_replicas: 1`, `index.replication.type: DOCUMENT`(08장의 SEGMENT 와 대비). 단일 노드에서 replica 1 은 미할당이라 그 인덱스는 yellow, 클러스터 상태도 yellow 가 된다 (가장 나쁜 인덱스를 따른다). `number_of_replicas: 0` 이면 green.
- **근실시간(NRT)**: `index()` 직후 `search()` 엔 안 보이고 `get()` 엔 보인다. `refresh="wait_for"` 또는 `indices.refresh()`. 01장에서 자세히.
- **클라이언트 응답**: `dict`(HEAD 계열은 `bool`). 상태 코드/헤더는 응답에 없고(필요하면 requests 로 직접), 404 는 `get()` 에서 `NotFoundError`, `exists()` 에서 `False`. Content-Type 은 평범한 `application/json; charset=UTF-8`.
- `_type` 은 사라졌다. 응답에 `_type` 키가 없고 URL 도 `/<index>/_doc/<id>` 다.

## 실습 순서

1. `cp .env.example .env` → `docker compose up -d --wait --build` → `curl -sk -u admin:$PW https://127.0.0.1:19250` 으로 버전, `/_cat/plugins` 로 플러그인 확인. `curl` 에 `-u` 를 빼면 401.
2. `OpenSearch(...)` → `info()`, `cluster.health()`, `cat.indices(expand_wildcards="all")` 로 시스템 인덱스 보기.
3. 인덱스 생성 → `index(refresh="wait_for")` → `search(body={"query": ...})` → `get`/`exists` → `delete` → `indices.delete`.
4. 없는 인덱스에 `index()` 해서 자동 생성과 동적 매핑(text) 확인.
5. (선택) `docker compose --profile dashboards up -d` → `http://127.0.0.1:15601` 에 admin 으로 로그인해 Dev Tools 로 같은 요청을 쳐 본다.

## 헷갈렸던 점 / 함정

- **opensearch-py 는 `timeout` 을 항상 HTTP 요청 타임아웃으로 가로챈다.** `cluster.health(wait_for_status="green", timeout="10s")` 도, `params={"timeout": "10s"}` 도 transport 가 `params.pop("timeout")` 해서 urllib3 에 넘기므로 `"10s"` 는 `ConnectionError(Timeout value connect was 10s ...)` 로 터진다. API 의 `timeout` 쿼리 파라미터를 꼭 주려면 `osc.http.get("/_cluster/health/idx?wait_for_status=green&timeout=10s")` 처럼 URL 에 직접 쓴다. (elasticsearch-py 는 `request_timeout` 과 `timeout` 을 구분한다.)
- `opensearch-py` 의 API 는 `body=` 로 요청 본문을 받는다 (`search(index=, body={"query": ...})`). elasticsearch-py 8+ 의 `query=`/`mappings=` 같은 풀어쓴 키워드가 없다. 인덱스 생성도 `indices.create(index=, body={"settings":..., "mappings":...})`.
- `ssl_show_warn=False` 는 opensearch-py 자체 경고만 끄고 urllib3 의 `InsecureRequestWarning` 은 그대로 나온다. pytest `filterwarnings` 또는 `urllib3.disable_warnings()` 가 따로 필요하다.
- 공식 docker 이미지의 `build_type` 은 `"tar"` 다 (ES 는 `"docker"`). docker 전용 빌드가 아니라 tar 배포본을 이미지에 넣은 것이다.
- 감사 로그 인덱스는 테스트가 인증 실패를 일으킬 때마다 자란다. 지워도 다음 이벤트에 다시 생긴다.

## 오해 → 실제

- **오해**: 인덱스를 하나도 안 만든 클러스터는 샤드가 0 개일 것이다.
  **실제**: 보안/ML/security-analytics 플러그인이 시스템 인덱스를 만들어 `active_primary_shards >= 2` 다. `test_fresh_cluster_already_has_system_indices`.
- **오해**: elasticsearch-py 처럼 응답이 `.meta`/`.body` 를 가진 래퍼 객체일 것이다.
  **실제**: `type(resp) is dict`, HEAD 는 `bool`. `test_response_is_plain_dict`.
- **오해**: docker 이미지라 `build_type` 은 `"docker"` 일 것이다.
  **실제**: `"tar"`. `test_info`.
- **오해**: `cluster.health(timeout="10s")` 의 `timeout` 은 API 쿼리 파라미터로 전달될 것이다.
  **실제**: HTTP 타임아웃으로 가로채져 `ConnectionError` 가 난다. `test_health_depends_on_replica_assignment` 의 `pytest.raises`.

## 스스로 답해볼 질문

- 서버가 뜨면 어떤 상태이고 왜인가? → 처음엔 시스템 인덱스(replica 0) 만 있어 green (ISM/alerting 을 쓴 뒤엔 그 플러그인 인덱스 때문에 yellow). 기본 설정 인덱스를 만들면 replica 1 이 미할당이라 yellow (`test_health_depends_on_replica_assignment`).
- 번들 플러그인은 무엇이 들어 있나? → `test_authinfo_and_bundled_plugins` 의 집합. ES 의 x-pack 기능 대부분이 플러그인으로, 전부 Apache 2.0.
- 인증 없이 붙으면? → 401, http 로 붙으면 연결 오류 (`test_security_plugin_requires_auth`).

## 대응 테스트

- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고

- OpenSearch 소개/역사: https://docs.opensearch.org/latest/about/
- Docker 설치 (admin 비밀번호, 데모 설정): https://docs.opensearch.org/latest/install-and-configure/install-opensearch/docker/
- 보안 플러그인 데모 설정: https://docs.opensearch.org/latest/security/configuration/demo-configuration/
- 번들 플러그인 목록: https://docs.opensearch.org/latest/install-and-configure/plugins/
- Python 저수준 클라이언트: https://docs.opensearch.org/latest/clients/python-low-level/
- 클러스터 health API: https://docs.opensearch.org/latest/api-reference/cluster-api/cluster-health/
- 호환성(버전/인덱스/wire): https://docs.opensearch.org/latest/install-and-configure/upgrade-opensearch/index/
