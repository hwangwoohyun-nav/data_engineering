# 02. SDK 와 REST API 동작: 페이지네이션, 에러 매핑, 재시도, 롱러닝 대기

**한 줄 요약**: `WorkspaceClient` 의 모든 메서드는 REST 호출 하나(또는 여러 개)다. `list()` 는 `next_page_token` 을 따라가는 게으른 제너레이터, 에러는 HTTP 상태/`error_code` 별 예외 클래스, 429/503 은 백오프 재시도(500/4xx 는 즉시 예외), `create()` 는 `Wait` 핸들을 돌려주고 `*_and_wait()`/`result()` 가 `get` 을 폴링한다. 전부 `MockWorkspace` 로 재현했다.

## 핵심 개념
- **클라이언트 만들기**: `WorkspaceClient(config=Config(host, token, product="learn", product_version="0.1", retry_timeout_seconds=5, http_timeout_seconds=2))`. 타임아웃/재시도 예산은 `Config` 에만 있다(`WorkspaceClient(retry_timeout_seconds=…)` 는 TypeError). 생성 시 `/.well-known/databricks-config` 를 한 번 조회한다(00장).
- **요청 헤더**: 매 요청 `Authorization: Bearer …` 와 `User-Agent: learn/0.1 databricks-sdk-py/0.180.0 python/3.12 os/linux … auth/pat` (product 를 안 주면 `unknown/0.0.0`). 운영에서 어느 도구가 호출했는지 추적하는 근거. 이 세션에선 `agent/claude-code` 도 붙었다(SDK 가 환경에서 에이전트를 감지).
- **페이지네이션**: `w.clusters.list()` 는 제너레이터 — 순회 전엔 호출 0번, 페이지마다 `page_token` 을 붙여 한 번씩 호출. `jobs.list()` 는 `has_more` 기반.
- **에러 매핑**: 404+`RESOURCE_DOES_NOT_EXIST` → `errors.ResourceDoesNotExist`(`NotFound` 의 서브클래스), 400+`INVALID_PARAMETER_VALUE` → `InvalidParameterValue`(`BadRequest`), 403 → `PermissionDenied`, 500 → `InternalError`. 전부 `errors.DatabricksError` 아래라 `e.error_code` 로 분기할 수 있다. 메시지 끝에 `Config:` 디버그 정보가 붙는다.
- **재시도**: 429(`RESOURCE_EXHAUSTED`) 와 503(`TEMPORARILY_UNAVAILABLE`) 은 1초 안팎 백오프로 재시도하고 `retry_timeout_seconds`(기본 300) 예산 안에서 성공하면 그냥 값을 돌려준다. 4xx 와 500 은 **한 번만 호출** 하고 바로 예외.
- **롱러닝 작업**: `w.clusters.create(...)` 는 서버에 만들기만 하고 `Wait` 객체(`cluster_id` 포함) 를 돌려준다. `wait.result()` 또는 `create_and_wait()` 가 `clusters/get` 을 폴링해 `RUNNING` 이면 반환, `ERROR`/`TERMINATED` 면 `errors.OperationFailed("failed to reach RUNNING, got State.ERROR: …")`, `timeout=timedelta` 를 넘기면 `TimeoutError`. 요청 본문은 JSON 으로 `None` 필드를 뺀다(`{"num_workers": 1, "spark_version": "x"}`).
- **래퍼 없는 호출**: `w.api_client.do("GET", "/api/2.0/preview/scim/v2/Me")` 는 인증/재시도를 그대로 쓰면서 dict 를 돌려준다. SDK 에 아직 없는 API 를 부를 때.

## 헷갈렸던 점 / 함정
- 탐색 스크립트에서 "500 이 8번 재시도됐다" 고 잘못 읽었다 — 같은 경로의 앞선 요청까지 센 것. 테스트는 핸들러 안 카운터로 센다.
- `mock_ws` 는 `clean_env` 위에 떠서 `~/.databrickscfg`/환경변수의 영향이 없다. 테스트마다 새 포트.
- 429 재시도 두 번에 약 2.7초. 재시도 테스트는 느릴 수밖에 없다.

## 오해 → 실제
- **오해**: `WorkspaceClient(product=…)` 와 `config=` 를 같이 주면 product 가 User-Agent 에 들어간다.
  **실제**: `config=` 를 주면 그 Config 의 product(`unknown/0.0.0`) 가 쓰인다. product 도 `Config(...)` 에 준다. (`test_every_request_carries_auth_and_a_descriptive_user_agent` — Config 에 준 값이 헤더에 보인다)
- **오해**: 500 도 일시 장애로 보고 재시도한다.
  **실제**: 호출 1번 뒤 `InternalError`. 재시도는 429/503 뿐. (`test_429_and_503_are_retried_but_500_is_not`)

## 스스로 답해볼 질문
1. `list()` 가 게으르다면 "클러스터 수" 를 세는 코드는 언제 네트워크를 타나? 긴 목록을 중간에 `break` 하면 나머지 페이지는?
2. `create_and_wait` 의 기본 timeout 은 20분이다. CI 에서 끊김 없이 기다리게 하려면 무엇을 조정해야 하나?
3. `errors.NotFound` 를 잡아 "없으면 만든다" 를 구현할 때 403 을 같이 잡으면 어떤 문제가 생기나?

## 대응 테스트
- [tests/test_02_sdk_rest.py](../tests/test_02_sdk_rest.py)

## 참고
- SDK 사용법 (페이지네이션, Wait, 에러): https://databricks-sdk-py.readthedocs.io/en/latest/
- REST API 레퍼런스: https://docs.databricks.com/api/workspace/introduction
- SDK 에러 클래스: https://github.com/databricks/databricks-sdk-py/blob/main/databricks/sdk/errors/platform.py
- Clusters API: https://docs.databricks.com/api/workspace/clusters
