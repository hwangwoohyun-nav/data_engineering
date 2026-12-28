# 01. Asset 기본: @asset, deps, key, 메타데이터, materialize

**한 줄 요약**: asset 은 "데이터 산출물 하나 + 그것을 만드는 함수" 다. `@dg.asset` 함수의 **이름이 key**, **인자 이름이 상류 key**, 반환값은 IO manager 가 저장한다. `dg.materialize([...])` 로 서버 없이 실행하면 run 하나가 돌고 asset 마다 `ASSET_MATERIALIZATION` 이벤트(메타데이터 + 버전 태그) 가 남는다. Airflow 의 task 가 "무엇을 한다" 라면 asset 은 "무엇이 존재한다" 를 선언한다.

## 핵심 개념

### 정의 재료 (`@dg.asset(...)`)
| 인자 | 뜻 | 규칙 (테스트로 확인) |
|---|---|---|
| (함수 이름) / `name` / `key` / `key_prefix` | `AssetKey` | 세그먼트 리스트. `key_prefix=["ch01","warehouse"]` → `ch01/warehouse/dim_customer`. 문자열 `key="a/b"` 는 세그먼트 하나라 이름 규칙(`^[A-Za-z0-9_]+$`) 위반으로 거부. `name="my-asset"` 은 key 는 그대로 두고 **op 이름만** `my_asset` 으로 정리 |
| `deps` | 값을 안 받는 상류 (순서만) | asset 객체, 문자열, `AssetKey`, 리스트(다중 키) 다 된다. **정의되지 않은 키** 도 되며 그래프에 non-executable 외부 asset 으로 들어간다 |
| 함수 인자 | 값을 받는 상류 | 인자 이름 == 상류 key 의 **마지막 세그먼트가 아니라 전체 키** 다. 상류가 다중 키면 `ins={"dim_customer": AssetIn(key_prefix=[...])}` 로 알려줘야 한다 |
| `group_name` | 그룹 (하나만) | 기본 `default`. `/` 로 중첩(`ch01/sub`). 하이픈 불가 |
| `kinds` | 종류 배지 | 예약 태그 `dagster/kind/<k>: ""` 로 저장. `compute_kind` 와 같이 못 쓴다. 4개 이상도 정의는 된다 (UI 가 3개까지 보여줄 뿐) |
| `owners` | 소유자 | 이메일 또는 `team:` 접두사만. `"bob"` 은 거부 |
| `tags` | 문자열 key/value | 값은 str 만, key 는 영숫자 `_ - .` 와 네임스페이스 `/` |
| `metadata` | 정의 메타데이터 | `MetadataValue.url/md/json/table_schema…` 또는 원시값. spec 에는 준 그대로, 이벤트에선 `IntMetadataValue` 등으로 정규화 |
| `description` | 설명 | 없으면 **docstring** |
| `code_version` | 코드 버전 | 없으면 materialization 마다 uuid 가 `dagster/code_version` 태그로 찍힌다 → 바뀐 코드 감지가 안 된다 (10장) |

### 실행 (`dg.materialize`)
- `dg.materialize(assets, selection=…, resources=…, run_config=…, partition_key=…, instance=…, raise_on_error=True)` → `ExecuteInProcessResult`. `instance` 를 안 주면 ephemeral 인스턴스 + 임시 디렉터리의 **파일시스템 IO manager**(`PickledObjectFilesystemIOManager`, 저장 경로가 `path` 메타데이터로 남는다).
- 결과: `.success`, `.asset_value(key)`(IO manager 에서 다시 읽음), `.get_asset_materialization_events()` → `event.event_specific_data.materialization`(`AssetMaterialization`: `metadata`, `tags`), `.get_step_success_events()`(step key = asset key 를 `__` 로 이은 것, graph asset 은 `<asset>.<op>`), `.all_events`.
- 실패: 기본은 원래 예외(`ValueError`) 를 그대로 던진다. `raise_on_error=False` 면 `STEP_FAILURE` + `PIPELINE_FAILURE`(run 실패 이벤트 이름이 아직 PIPELINE 이다) 이벤트와 `error.cls_name == DagsterExecutionStepExecutionError`.
- 반환 타입 주석은 **런타임 타입 검사** 다. `-> int` 인데 `"x"` 를 돌려주면 `DagsterTypeCheckDidNotPass`.
- `selection` 으로 부분 실행: 상류가 `deps` 면 그냥 되고, 상류를 **인자로 받으면** IO manager 에 저장된 값이 있어야 한다 (없으면 `FileNotFoundError`). 상류를 선택 안 하면 "이미 저장돼 있다" 고 가정하는 것이다.
- 외부 asset(미정의 deps) 은 step 이 없고, 하류 materialization 태그에 `dagster/input_data_version/<key>: INITIAL` 로 찍힌다.

### 값 반환 vs `MaterializeResult`
- 값을 반환하면 IO manager 가 저장하고 이벤트에 `path` 가 붙는다. 메타데이터도 남기려면 `context.add_output_metadata({...})`.
- `MaterializeResult(metadata=…)` 를 반환하면 IO manager 를 **거치지 않는다**(저장 없음). 하류가 그 asset 을 **인자로** 받으면 로드할 파일이 없어 `FileNotFoundError` → 그런 하류는 `deps=` 로 써야 한다. "외부 저장소에 직접 쓰는 asset" 의 표준 형태다.
- 메타데이터 정규화: int → `IntMetadataValue`, float → `FloatMetadataValue`, str → `TextMetadataValue`, list/dict → `JsonMetadataValue`. 숫자 메타데이터는 UI 에서 시계열로 그려진다.

### 여러 asset / 여러 op
- `@multi_asset(specs=[AssetSpec(...), ...])`: 함수 하나가 asset 여럿. `yield MaterializeResult(asset_key=…)` 로 하나씩 보고. **`can_subset=True`** 여야 일부만 선택해 돌릴 수 있고 함수 안에서 `context.selected_asset_keys` 로 분기한다 (없으면 `Failed to resolve asset job`).
- `specs` 방식에서 어떤 spec 의 결과를 **yield 하지 않아도** 그 asset 은 materialized 로 기록된다 (출력 타입이 Nothing). 반면 `outs={"a": AssetOut()}` 방식에서 `Output` 을 빠뜨리면 run 이 실패한다.
- `@graph_asset`: op 여러 개(`fetch` → `double`) 를 묶어 asset 하나. 중간 op 는 asset 이 아니고 step 만 따로 생긴다.

### 선택 문법 (`AssetSelection.from_string`, UI/CLI 와 같은 문법)
- `key:"x"`, `key:"ch01/warehouse/*"`(와일드카드는 key/group 만), `group:"g"`, `tag:"k"`/`tag:"k"="v"`, `owner:"team:x"`, `kind:"python"`, `and/or/not`, 괄호.
- 상하류: `key:"x"+`(하류 전부), `key:"x"+1`(한 단계), `1+key:"x"`, `+key:"x"+`. **외부(source) asset 은 기본 제외** 라 `1+key:"order_report"` 에 `ch01_upstream_system_table` 이 안 들어간다.
- `roots(...)`/`sinks(...)`: 선택 안에서 상류/하류가 없는 것. Python 에선 `AssetSelection.groups(...)`, `.assets(...)`, `.downstream()`, `.upstream(include_self=False)`, `|`, `-`, `&`.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| `@task` 가 XCom 으로 값 전달 (작은 값) | asset 반환값은 IO manager 가 저장 (어떤 크기든 저장소가 감당) |
| `>>` 로 순서 의존 | 인자 이름(값 의존) 또는 `deps`(순서 의존) |
| Dataset 은 "URI 문자열" 메타데이터 | asset 이 1급 객체: 그룹/소유자/태그/kind/메타데이터/코드 버전이 정의에 붙는다 |
| `airflow tasks test` | `dg.materialize([...])` (인스턴스 없이, 결과 객체로 assert) |

## 헷갈렸던 점 / 함정
- `dg.materialize` 는 DEBUG 로그를 stdout 에 쏟는다. 실험 스크립트에선 `logging.getLogger("dagster").setLevel(CRITICAL)`, pytest 는 캡처한다.
- `get_asset_materialization_events()` 의 원소는 `DagsterEvent` 고 `AssetMaterialization` 은 `event.event_specific_data.materialization` 에 있다 (`event.asset_materialization` 은 메서드가 아니라 내부 속성 참조라 쓰지 않는다).
- 정의 메타데이터는 `get_asset_spec().metadata` 에 원시 python 값 그대로 들어 있다. `MetadataValue` 로 보고 싶으면 materialization 이벤트를 본다.

## 오해 → 실제
- **오해**: `kinds` 는 최대 3개라 4개면 정의 시점에 거부된다.
  **실제**: 4개도 정의된다 (`test_definition_rules`). 제한은 UI 표시 쪽이다.
- **오해**: `@asset(name="my-asset")` 은 이름 규칙 위반으로 거부된다.
  **실제**: key 는 `my-asset` 그대로, op 이름만 `my_asset` 으로 바뀐다. 거부되는 건 `key="a/b"` 다 (`test_definition_rules`).
- **오해**: `@multi_asset(specs=[a, b])` 에서 `b` 의 `MaterializeResult` 를 yield 하지 않으면 실패한다.
  **실제**: 둘 다 materialized 로 기록되고 성공한다. `outs=` 방식만 실패한다 (`test_multi_asset_with_specs_treats_missing_results_as_materialized_but_outs_do_not`).
- **오해**: `1+key:"order_report"` 는 외부 상류 `ch01_upstream_system_table` 도 포함한다.
  **실제**: source/외부 asset 은 기본 제외 (`test_selection_syntax`).

## 대응 테스트
- [tests/test_01_assets.py](../tests/test_01_assets.py) — 정의: [src/learn_dagster/defs/01_assets/assets.py](../src/learn_dagster/defs/01_assets/assets.py)

## 참고
- asset 정의: https://docs.dagster.io/guides/build/assets/defining-assets
- 의존성: https://docs.dagster.io/guides/build/assets/defining-assets-with-asset-dependencies
- 메타데이터/태그/소유자/kind: https://docs.dagster.io/guides/build/assets/metadata-and-tags
- 선택 문법: https://docs.dagster.io/guides/build/assets/asset-selection-syntax/reference
- API (`@asset`, `@multi_asset`, `@graph_asset`, `materialize`, `MaterializeResult`, `AssetSelection`): https://docs.dagster.io/api/dagster/assets , https://docs.dagster.io/api/dagster/execution
