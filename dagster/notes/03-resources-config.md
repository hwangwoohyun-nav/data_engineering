# 03. Resource, Config, 환경 변수

**한 줄 요약**: **리소스** 는 "환경마다 바뀌는 연결/클라이언트"(`ConfigurableResource`, 인자 타입 주석으로 주입), **config** 는 "실행마다 바뀌는 파라미터"(`Config` 클래스, `run_config` 로 전달) 다. 둘 다 pydantic 모델이라 실행 전에 검증되고, 비밀은 `EnvVar` 로 감싸 **실행 시점** 에 읽는다. Airflow 의 Connection/Variable/params 를 코드 타입으로 옮긴 것이다.

## 핵심 개념

### ConfigurableResource
- 클래스 필드 = config 스키마. `Field(gt=0, le=60, description=...)` 로 검증/설명. 생성 시 pydantic `ValidationError`, **모르는 필드는 조용히 무시**, `"80"` → `int` 같은 강제 변환은 된다.
- 주입: asset/op/sensor/schedule 함수의 **파라미터 이름 = 리소스 키**, 타입 주석이 `ConfigurableResource` 하위면 리소스로 인식. 날 파이썬 객체는 `dg.ResourceParam[Counter]` 로 표시해야 상류 asset 과 구분한다. 옛 방식 `required_resource_keys={"api"}` + `context.resources.api` 도 된다.
- 바인딩: `Definitions(resources={"api": ApiClient(...)})` (이 레포는 `defs/NN/resources.py` 의 `@definitions`). 필요한 키가 없으면 **정의 로드 시** `DagsterInvalidDefinitionError`, 남는 키는 괜찮다. op job 은 `@job(resource_defs=...)`.
- 리소스 안의 리소스: `credentials: ResourceDependency[Credentials]`. 테스트에선 그냥 생성자로 조립한다.
- 생명주기: `setup_for_execution`/`teardown_after_execution` 은 **run 당 한 번**(in-process) 돌고, **쓰는 step 이 없으면 초기화하지 않는다**. 실행은 원본이 아니라 **run 용 복사본** 에서 돈다 → `PrivateAttr` 상태는 복사본에만 생기고 원본 객체는 그대로다. 날 파이썬 객체(`ResourceParam`) 는 복사되지 않아 run 사이에 상태가 이어진다.
- `get_resource_context().instance` 로 인스턴스를 볼 수 있고, 테스트는 `build_init_resource_context(instance=)` + `with_resource_context()`.
- 실행 시점 설정: `Db.configure_at_launch()` 로 두면 `run_config` 의 `resources.db.config` 가 필수. 고정값으로 바인딩한 리소스도 `run_config={"resources": {"db": {"config": {...}}}}` 로 **덮어쓸 수 있다**.

### Config / RunConfig
- `class FetchConfig(dg.Config)` 를 `config: FetchConfig` 파라미터로 받는다. 기본값이 있으면 run config 생략 가능, 없으면 `Missing required config entry "ops"` 와 함께 예시 YAML 을 준다. `Optional` 필드는 기본 None, `= ...` 은 필수. 중첩 `Config`, `list/dict` 가능. 문자열 forward reference(`"RetryConfig"`) 는 안 되므로 먼저 정의한다.
- 전달 세 가지: `RunConfig({"<asset>": FetchConfig(...)})`, `RunConfig(ops={"<asset>": {"config": {...}}})`, 날 dict/YAML `{"ops": {"<asset>": {"config": {...}}}}` (UI Launchpad 와 `dg launch --config` 가 쓰는 형태). 키는 asset 의 **op 이름** 이다.
- 검증은 **step 실행 전** 이다: 범위 위반은 `ValidationError`, 모르는 키는 `DagsterInvalidConfigError`(허용 스키마를 보여준다).

### EnvVar
- `dg.EnvVar("NAME")` 은 `str` 하위 클래스지만 값이 아니라 "실행 때 읽어라" 는 표식. 생성은 환경 변수가 없어도 되고, 실행 때 없으면 `DagsterInvalidConfigError: ... "NAME" which is not set`. `str()` 로 값을 꺼내려 하면 `RuntimeError`(UI/로그 노출 방지). 값이 필요하면 `.get_value(default)`, 정수는 `EnvVar.int("PORT")`.
- `os.getenv` 는 코드 로드 시점에 읽혀 UI 에 보이고, `EnvVar` 는 실행 시점에 읽히고 감춰진다. YAML/dict config 에선 `{"env": "NAME"}`. 로컬에선 웹서버를 띄운 폴더의 `.env` 를 자동 로드한다 (이 레포는 `.env` 를 커밋하지 않는다).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| Connection (메타 DB/Secrets backend, Hook 이 읽음) | `ConfigurableResource` + `EnvVar` (코드에 타입이 있고 UI Resources 페이지에 표시) |
| Variable / `params` + Jinja | `Config` 클래스 + `run_config` (pydantic 검증, Launchpad 스키마 자동) |
| `dag_run.conf` | `RunRequest(run_config=...)` (06/07장) |
| Hook 인스턴스는 태스크마다 새로 만듦 | 리소스는 run 당 한 번 setup/teardown, 프로세스마다 (multiprocess 면 step 프로세스마다) |

## 헷갈렸던 점 / 함정
- run config 의 키가 asset key 가 아니라 **op 이름** 이다 (`key_prefix` 가 있으면 `ch02__warehouse__dim_customer` 처럼 `__` 로 이어진 이름).
- `ValidationError` 는 pydantic 예외라 `dg.DagsterInvalidConfigError` 로 잡히지 않는다. 둘 다 대비한다.

## 오해 → 실제
- **오해**: `setup_for_execution` 에서 `PrivateAttr` 에 넣은 토큰은 원본 리소스 객체에서도 보인다.
  **실제**: run 마다 복사본을 만들어 거기서 setup 이 돌고 원본은 비어 있다 (`test_private_state_set_in_setup_is_visible_to_assets_but_not_on_the_original_object`, `test_lifecycle_hooks_run_once_per_run_on_a_copy_and_only_if_used`).
- **오해**: 리소스 생성자에 모르는 필드를 주면 `ValidationError`.
  **실제**: 조용히 버린다. 오타는 실행해 봐야 안다 (`test_resource_is_a_pydantic_model_constructed_directly_in_tests`).
- **오해**: `str(EnvVar("X"))` 는 변수 이름을 돌려준다.
  **실제**: `RuntimeError` 로 막는다. `.get_value()` 를 써야 한다 (`test_env_var_is_resolved_at_run_time_not_at_construction`).
- **오해**: 고정값으로 바인딩한 리소스는 `run_config` 로 바꿀 수 없다 (`configure_at_launch` 만).
  **실제**: `resources.<key>.config` 를 주면 고정값도 덮인다 (`test_resource_config_can_be_given_or_overridden_at_launch`).
- **오해**: `EnvVar` 가 가리키는 변수가 없으면 리소스 생성 때 실패한다.
  **실제**: 생성은 되고 run 의 config 후처리 단계에서 실패한다 (같은 테스트).

## 대응 테스트
- [tests/test_03_resources_config.py](../tests/test_03_resources_config.py) — 정의: [src/learn_dagster/defs/03_resources_config/](../src/learn_dagster/defs/03_resources_config/)

## 참고
- 리소스 정의/설정/테스트: https://docs.dagster.io/guides/build/external-resources/defining-resources , https://docs.dagster.io/guides/build/external-resources/configuring-resources , https://docs.dagster.io/guides/build/external-resources/testing-configurable-resources
- 리소스 상태/생명주기: https://docs.dagster.io/guides/build/external-resources/managing-resource-state
- 날 파이썬 객체: https://docs.dagster.io/guides/build/external-resources/using-bare-python-objects-as-resources
- run configuration / 고급 타입: https://docs.dagster.io/guides/operate/configuration/run-configuration , https://docs.dagster.io/guides/operate/configuration/advanced-config-types
- 환경 변수와 비밀: https://docs.dagster.io/guides/operate/configuration/using-environment-variables-and-secrets
- API: https://docs.dagster.io/api/dagster/resources , https://docs.dagster.io/api/dagster/config
