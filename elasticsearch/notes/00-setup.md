# 00. 환경: 단일 노드와 클라이언트

**한 줄 요약**: Elasticsearch 는 REST(JSON) 서버다. 클라이언트 `elasticsearch-py` 는 그 REST 를 그대로 메서드로 감싼 것이라, 응답은 dict 처럼 쓰는 `ObjectApiResponse` 이고 모든 개념(인덱스/문서/샤드)은 URL 에 그대로 드러난다. 빈 단일 노드는 green 이지만 기본 설정으로 인덱스를 하나 만들면 replica 를 둘 노드가 없어 yellow 가 된다.

## 환경

- 서버 `elasticsearch 9.6.0` + `analysis-nori` 플러그인, 보안(xpack.security) off, 포트 `127.0.0.1:19200`. 두 가지 방법 중 하나로 띄운다. 테스트는 URL 만 보므로 어느 쪽이든 같다.
  - `docker compose up -d --wait --build` (`Dockerfile` 이 공식 이미지에 nori 를 설치). CI 와 디스크가 넉넉한 머신용.
  - `scripts/es-local.sh up`: 공식 tar.gz 를 `.es/`(gitignore) 에 풀어 로컬 프로세스로 띄운다. 이 머신은 docker 의 루트 디스크가 꽉 차서(98%) 이미지를 못 받아 이쪽으로 진행했다. `info()["version"]["build_type"]` 이 `tar`/`docker` 로 구분된다.
- 클라이언트 `elasticsearch==9.6.2` (`uv sync`). 서버 메이저와 클라이언트 메이저를 맞춘다 (9.x ↔ 9.x).
- 공용 픽스처 `tests/conftest.py`: `es`(세션, 서버 없으면 skip), `index(prefix, settings=, mappings=)` → `learn-<prefix>-<uuid>` 인덱스를 만들고 테스트 뒤 지운다.

## 핵심 개념

- **인덱스 = 문서의 모음 + 매핑 + 설정(샤드/복제)**. RDB 의 테이블에 가깝지만 스키마(매핑)가 동적으로 자랄 수 있다. 존재하지 않는 인덱스에 `index()` 하면 자동 생성된다 (`action.auto_create_index` 기본 true). 운영에서는 오타 인덱스가 생기지 않게 이 옵션을 패턴으로 제한한다.
- **기본 설정은 `number_of_shards: 1`, `number_of_replicas: 1`** 이다 (7.x 부터. 옛 글은 5 샤드라고 한다). 단일 노드에서는 replica 를 primary 와 같은 노드에 둘 수 없어 unassigned 로 남고 상태는 **yellow** 다. `number_of_replicas: 0` 으로 바꾸면 green. yellow 는 "읽기/쓰기는 되지만 중복본이 없다" 는 뜻이다.
- **클러스터 상태 색**: green(모든 샤드 할당) / yellow(primary 는 다 있고 replica 일부 미할당) / red(primary 가 빠진 인덱스가 있음). `cluster.health(index=, wait_for_status=, timeout=)` 로 기다릴 수 있다.
- **근실시간(NRT)**: `index()` 직후 `search()` 에는 안 보이고 `get()` 에는 보인다. 검색은 refresh 된 세그먼트만 보고, get 은 translog 까지 본다. `refresh="wait_for"` 나 `indices.refresh()` 로 보이게 한다. 01장에서 자세히.
- **응답 객체**: `ObjectApiResponse` 는 `resp["hits"]` 처럼 dict 로 쓰이고, `resp.body`(순수 dict), `resp.meta.status`/`headers` 를 갖는다. HEAD 계열(`exists`)은 `HeadApiResponse` 로 bool 처럼 쓴다. 404 는 `get()` 에서는 `NotFoundError` 예외, `exists()` 에서는 falsy 다.
- 노드 역할: 단일 노드는 `master, data, ingest, ml, transform, ...` 을 모두 가진다 (`nodes.info()["nodes"][id]["roles"]`).

## 실습 순서

1. `scripts/es-local.sh up` (또는 docker compose) → `curl 127.0.0.1:19200` 으로 버전/태그라인 확인, `_cat/plugins` 로 nori 확인.
2. `Elasticsearch("http://127.0.0.1:19200")` → `info()`, `cluster.health()`.
3. 인덱스 생성 → `index(refresh="wait_for")` → `search(query={"match": ...})` → `get`/`exists` → `delete` → `indices.delete`.
4. 없는 인덱스에 `index()` 해서 자동 생성과 동적 매핑(text) 확인.

## 헷갈렸던 점 / 함정

- 이 머신은 `vm.max_map_count=65530` 이라 (ES 권장 262144) docker 에서 production 모드로 뜨면 부트스트랩 검사에 걸린다. `discovery.type=single-node` 는 검사를 건너뛰고, 로컬 tar 는 loopback 에만 바인드하므로 development 모드라 경고만 낸다. 3 노드 compose 는 `node.store.allow_mmap=false` 로 그 검사를 피하게 해 두었다.
- `es.search(index=없는이름)` 은 `NotFoundError` 지만, 와일드카드(`learn-*`) 는 아무것도 안 맞아도 빈 결과다 (`ignore_unavailable`/`allow_no_indices` 기본값 차이).
- 보안을 끄면 `http://` 로 붙는다. 9.x 기본(보안 on)은 `https://` + `elastic` 비밀번호 + CA 인증서가 필요하므로 운영 접속 코드는 다르다.

## 오해 → 실제

- **오해**: 응답 헤더의 `content-type` 은 `application/json` 일 것이다.
  **실제**: `application/vnd.elasticsearch+json;compatible-with=9` 다. 클라이언트가 `Accept`/`Content-Type` 에 벤더 미디어 타입과 호환 버전을 실어 보내고 서버가 같은 형식으로 답한다 (REST API 호환성 협상). `test_response_object` 의 마지막 assert.

## 스스로 답해볼 질문

- 서버가 뜨면 어떤 상태이고 왜인가? → 인덱스가 없으면 green. 기본 설정 인덱스를 만들면 replica 1 이 미할당이라 yellow (`test_health_depends_on_replica_assignment`).
- `index()` 직후 `search()` 로 찾으면? → 안 보인다 (refresh 전). `get()` 은 보인다 (`test_search_without_refresh_is_not_visible`).

## 대응 테스트

- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고

- 설치/실행 (tar, docker): https://www.elastic.co/docs/deploy-manage/deploy/self-managed/local-development-installation-quickstart
- 부트스트랩 검사 (development vs production 모드): https://www.elastic.co/docs/deploy-manage/deploy/self-managed/bootstrap-checks
- Python 클라이언트 시작: https://www.elastic.co/docs/reference/elasticsearch/clients/python/getting-started
- 클러스터 health API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-health
- REST API 호환성 (벤더 미디어 타입): https://www.elastic.co/docs/reference/elasticsearch/rest-apis/compatibility
