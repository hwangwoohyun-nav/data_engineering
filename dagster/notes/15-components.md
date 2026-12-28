# 15. Components — defs.yaml 로 정의를 조립하고, 커스텀 Component 를 만들어 등록한다

**한 줄 요약**: Component 는 "YAML(또는 파이썬) 속성 → `Definitions`" 변환기다. `defs/` 아래 폴더 하나하나가 `DefsFolderComponent` 이고, `defs.yaml` 의 `type` 이 가리키는 클래스(내장 `PythonScriptComponent`/`FunctionComponent`/…, `dagster_dbt.DbtProjectComponent`, 또는 `components/` 에 만든 내 클래스) 가 `attributes` 를 받아 `build_defs()` 로 asset/schedule 을 만든다. `dg` CLI 가 등록(`list components`)·뼈대(`scaffold`)·검증(`check yaml/defs`)·조회(`list defs`) 를 맡는다.

## 핵심 개념

### 커스텀 컴포넌트 만들기와 등록
- `dg scaffold component ShellCommand` → `src/learn_dagster/components/shell_command.py` 에 `class ShellCommand(dg.Component, dg.Model, dg.Resolvable)` 뼈대. `Model` 은 YAML 인터페이스(pydantic), `Resolvable` 이 클래스 애노테이션에서 YAML 스키마(`ShellCommand.model()` → `ShellCommandModel`) 를 만든다. `--no-model` 이면 `__init__` 기반 파이썬 전용 인터페이스.
- 필드가 곧 `attributes` 스키마: `script_path: str`, `asset_specs: Sequence[dg.ResolvedAssetSpec]`(YAML 의 key/group_name/deps/tags/kinds/partitions_def… 를 `AssetSpec` 으로 풀어 준다), 기본값 있는 필드는 선택. 그 외 `ResolvedAssetKey`/`AssetAttributesModel`/`ResolvedAssetCheckSpec`.
- `build_defs(self, context: ComponentLoadContext) -> Definitions`. `context.path` 는 그 `defs.yaml` 이 있는 폴더라 스크립트 같은 상대 경로는 `Path(context.path, self.script_path)`. `get_spec()` 으로 owners/tags 메타데이터.
- 등록은 pyproject 의 `[tool.dg.project] registry_modules = ["learn_dagster.components.*"]` 로 자동. `dg list components [--json]` 에 `learn_dagster.components.shell_command.ShellCommand` 로 뜨고 `dg utils inspect-component <type>` 이 JSON 스키마를 보여 준다. 추가 모듈 키 없이 `type` 만 맞으면 레지스트리에 없어도(인라인 컴포넌트) 로드는 된다.

### 인스턴스: defs.yaml
- `defs/<폴더>/defs.yaml`: `type` + `attributes`(+ `template_vars_module`, `post_processing`). 한 파일에 `---` 로 여러 인스턴스 → `CompositeYamlComponent.components`. 뼈대는 `dg scaffold defs <type> <이름>` (`attributes: {}` 로 생기므로 필수 필드가 있으면 채우기 전까진 `dg check yaml` 이 실패한다).
- Jinja 템플릿: `{{ env.NAME }}`(없으면 `None` 이라 필수 문자열 필드는 pydantic 오류; `{{ env.NAME or 'sh' }}` 로 기본값), 템플릿 변수(`template_vars_module: .template_vars` 의 `@dg.template_var` 함수, 인자 없거나 `context: ComponentLoadContext`), UDF(`@template_var` 가 **함수를 돌려주면** `{{ compliance_tags('internal', has_pii=true) }}` 처럼 호출해 dict 를 통째로 tags 에). 컴포넌트 클래스의 `@staticmethod @template_var` 도 된다. 로드 시점에 한 번 평가된다.
- 내장: `PythonScriptComponent`(`execution.path` 스크립트를 dagster-pipes 서브프로세스로, 13장) / `FunctionComponent`(`execution.fn: .모듈.함수` — **defs 루트** `learn_dagster.defs` 기준 상대 경로, 함수는 `context` 를 받아 `MaterializeResult` 반환) / `UvRunComponent` / `TemplatedSqlComponent` / `DefinitionsComponent` / `DefsFolderComponent`. `assets` 와 `checks` 목록을 같이 받는다.
- 파이썬 형식 인스턴스(`dg scaffold defs <type> <이름> --format python`): `component.py` 의 `@dg.component_instance def load(context) -> Component` 가 객체를 돌려준다. 한 파일에 여러 개 가능. 인라인(단일 용도) 컴포넌트는 클래스를 `defs/` 폴더 안에 두고 `type` 에 전체 경로를 적거나(`dg scaffold defs inline-component --typename X`), 모듈 이름이 식별자가 아니면 `@component_instance` 로 만든다.
- 후처리: 폴더의 `defs.yaml` 을 `type: dagster.DefsFolderComponent` 로 두고 `post_processing.assets: [{target: "key:…"(AssetSelection 문법, 기본 *), attributes: {tags, kinds, group_name, …}}]`. 하위 컴포넌트 로직을 건드리지 않고 asset 속성만 덧씌운다(현재 assets 만 지원).

### 로드와 테스트
- `dg.ComponentTree.for_project(project_root)`: `load_component("15_components/shell")` → 컴포넌트 객체(속성 검증), `build_defs_at_path("15_components")` → 그 하위만 모은 `Definitions`, `build_defs()` 전체, `to_string_representation()` 트리. 파이썬 파일 인스턴스는 폴더가 아니라 `…/component.py` 경로로 읽어야 한다(폴더는 `DefsFolderComponent`).
- 만들어진 asset 에는 `dagster/component_origin`(`DefsFolderComponent`) 과 `dagster/code_references`(인스턴스 `defs.yaml` 의 줄 + 후처리 `defs.yaml` 의 줄) 메타데이터가 붙는다. YAML `metadata` 값은 raw 그대로 들어간다.
- `dagster.components.testing.create_defs_folder_sandbox()` → 임시 프로젝트(`dg.toml` + `src/<모듈>/defs`). `sandbox.scaffold_component(component_cls=, defs_path=, defs_yaml_contents=)` 로 인스턴스를 만들고 `load_component_and_build_defs(defs_path=)` 로 `(component, defs)` 를 받아 `dg.materialize` 까지 돌린다. `build_all_defs()` 는 전부. 샌드박스 폴더에서 `dg check yaml`/`dg scaffold defs` 도 그대로 돈다.
- 검증 오류: `attributes` 에 없는 키 → `Extra inputs are not permitted`(`additionalProperties: false`), 필수 누락 → `Field required`. 둘 다 `ComponentTreeException` 에 트리와 `^^^^` 위치가 붙고 원인(`__cause__`) 이 pydantic `ValidationError` 다. `dg check yaml` 은 로드 없이 JSON 스키마만으로 잡고(`'script_path' is a required property`), `dg check defs` 는 실제로 로드한다. `dg list defs --json --path <폴더>` 로 asset/check/schedule 을 조회.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| DAG 는 파이썬 뿐 (YAML 은 dag-factory 같은 외부 도구) | `defs.yaml` 이 1급 — 스키마 검증·문서(`dg dev` Docs 탭)·scaffold 가 붙는다 |
| 재사용 단위는 Operator/Provider (task 하나) | Component 는 asset 여러 개 + 스케줄/체크까지 묶는 "정의 공장" |
| Jinja 는 실행 시점 템플릿(`{{ ds }}`) | Jinja 는 **로드 시점** 템플릿(env, 템플릿 변수, UDF) |
| DAG 속성 일괄 변경은 `default_args`/정책 | `post_processing` 으로 하위 asset 속성 덧씌우기 |

## 헷갈렸던 점 / 함정
- `type` 은 "."로 나눈 파이썬 **식별자** 여야 한다(`dg check yaml`: `Invalid component type name`). 이 레포의 `15_components` 처럼 숫자로 시작하는 폴더 안의 클래스는 YAML `type` 으로 못 가리키므로 `component.py` 의 `@component_instance` 로 만들었다.
- 없는 템플릿 변수는 오류 없이 빈 문자열이 된다(`{{ undefined_var }}_x` → key `_x`). 오타가 조용히 지나간다.
- 샌드박스 안에서 인스턴스 로드가 실패하면 예외 메시지가 트리 전체라 원인은 `exc.__cause__` 에서 본다.
- `dg scaffold component` 가 `components/__init__.py` 를 만들지만 `dg list components` 는 registry_modules 가 맞아야 보인다. `FunctionComponent` 의 함수는 `context` 외 인자를 받으면 안 된다(리소스/`config` 만 허용).

## 오해 → 실제
- **오해**: `FunctionComponent` 의 `fn: .fns.summarize` 는 그 `defs.yaml` 폴더 기준 상대 경로다.
  **실제**: defs 루트 모듈(`learn_dagster.defs`) 기준이라 `.15_components.fn.fns.summarize` 여야 한다. 폴더 기준으로 쓰면 `No resolver matched the field value` (`test_template_vars_and_udf`).
- **오해**: `{{ env.X }}` 가 없으면 빈 문자열이 들어가고 템플릿 변수가 없으면 오류가 난다.
  **실제**: 반대다. env 는 `None` 이라 필수 문자열 필드에서 pydantic 오류, 없는 템플릿 변수는 빈 문자열 (`test_env_template_without_default_fails_validation`, `test_template_vars_and_udf`).
- **오해**: `tree.load_component("15_components/pyfn")` 가 파이썬 파일의 `FunctionComponent` 를 돌려준다.
  **실제**: 폴더는 `DefsFolderComponent` 다. 파일 경로 `15_components/pyfn/component.py` 로 읽어야 한다 (`test_python_instances_and_inline_component`).
- **오해**: `dg scaffold defs` 로 만든 `defs.yaml` 은 바로 `dg check yaml` 을 통과한다.
  **실제**: `attributes: {}` 라 필수 필드가 있는 컴포넌트는 채우기 전까지 실패한다 (`test_sandbox_scaffold_and_validation`).

## 대응 테스트
- [tests/test_15_components.py](../tests/test_15_components.py) — 컴포넌트: [src/learn_dagster/components/shell_command.py](../src/learn_dagster/components/shell_command.py), 인스턴스: [src/learn_dagster/defs/15_components/](../src/learn_dagster/defs/15_components/)

## 참고
- https://docs.dagster.io/guides/build/components
- https://docs.dagster.io/guides/build/components/creating-new-components/creating-and-registering-a-component
- https://docs.dagster.io/guides/build/components/creating-new-components/creating-an-inline-component
- https://docs.dagster.io/guides/build/components/creating-new-components/testing-your-component
- https://docs.dagster.io/guides/build/components/building-pipelines-with-components/adding-component-definitions
- https://docs.dagster.io/guides/build/components/building-pipelines-with-components/using-template-variables
- https://docs.dagster.io/guides/build/components/building-pipelines-with-components/using-template-udfs
- https://docs.dagster.io/guides/build/components/building-pipelines-with-components/post-processing-components
- https://docs.dagster.io/guides/build/components/building-pipelines-with-components/testing-component-definitions
