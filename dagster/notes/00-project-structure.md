# 00. 설치, 프로젝트 구조, dg CLI, Definitions/코드 로케이션

**한 줄 요약**: Dagster 1.13 의 프로젝트는 `create-dagster project` 가 만드는 **src 레이아웃 Python 패키지** 이고, 진입점 `definitions.py` 의 `@definitions` 함수가 `defs/` 폴더를 재귀적으로 훑어 하나의 `Definitions`(= 코드 로케이션) 로 합친다. 도구는 두 벌이다: 프로젝트 중심 `dg`(list/check/scaffold/dev) 와 옛 `dagster` CLI(`-m 모듈`). 실행 상태는 인스턴스(`DAGSTER_HOME`) 에 남고, 테스트는 `DagsterInstance.ephemeral()` 로 서버 없이 돈다.

## 핵심 개념

### 프로젝트 레이아웃 (`create-dagster project`)
```
my_proj/
├── pyproject.toml          # [tool.dg] directory_type="project", [tool.dg.project] root_module="my_proj"
├── src/my_proj/
│   ├── definitions.py      # @definitions def defs(): return load_from_defs_folder(path_within_project=Path(__file__).parent)
│   └── defs/               # 여기 아래 .py / defs.yaml 을 전부 자동 로드 (하위 폴더도)
├── tests/
└── .dg/telemetry.yaml      # 익명 텔레메트리 id (gitignore 에 넣었다)
```
- 이 레포는 `dagster/` 폴더 자체를 dg 프로젝트로 만들었다 (`src/learn_dagster/defs/NN_제목/`). 장별 정의가 한 코드 로케이션에 같이 올라가므로 **asset key 가 전체에서 유일** 해야 한다 (`Duplicate asset key` 로 로드 실패, `test_duplicate_asset_key_is_rejected_at_validation`).
- `dg scaffold defs dagster.asset <경로>.py` 로 뼈대를 만든다. 경로는 `defs/` 기준이고 **`.py` 로 끝나야 한다** (`nested/daily.py` 처럼 하위 폴더도 가능). `dg scaffold defs` 만 치면 쓸 수 있는 종류(asset/asset_check/job/schedule/sensor/multi_asset/resources + 내장 Component 들) 가 나온다.
- `dg` 는 **프로젝트의 .venv** 로 코드를 로드한다. 다른 venv 의 `dg` 로 스캐폴드만 된 프로젝트에서 `dg list defs` 를 치면 `No module named 'my_proj'` (`test_dg_list_defs_fails_without_project_venv`). 이 레포는 `uv run dg …` 로 돌린다.

### Definitions 와 코드 로케이션
- `Definitions` 는 assets/asset_checks/jobs/schedules/sensors/resources(+executor/loggers) 묶음이고, 배포 단위인 **코드 로케이션** 은 "Definitions 하나 + 그것을 로드할 Python 환경" 이다. 내부적으로는 이름 없는 repository(`__repository__`) 로 감싸진다.
- `@definitions` 함수는 그냥 호출하면 `Definitions` 를 돌려주는 보통 함수다. 테스트에서 `from learn_dagster.definitions import defs; D = defs()` 로 전체를 열고 `D.resolve_all_asset_keys()`, `D.get_job_def()`, `D.get_schedule_def()`, `D.resources` 로 본다 (`test_definitions_entry_point_is_a_plain_callable`).
- 자동 로딩 규칙 (`load_from_defs_folder`):
  - 모듈의 **최상위 Dagster 객체**(asset, job, schedule, sensor…) 를 전부 줍는다. `Definitions(...)` 를 직접 만들 필요가 없다.
  - 모듈에 `@definitions` 함수가 있으면 **그 함수의 반환값만** 쓰고 같은 모듈의 최상위 객체는 무시한다. 그래서 리소스 바인딩(`Definitions(resources=…)`) 은 asset 과 **다른 모듈** 에 둔다 (`00_project/resources.py`).
  - 반대로 `load_definitions_from_module` 은 최상위 객체만 줍고 `@definitions` 를 무시한다 (preview API). 두 로더가 정반대다 (`test_defs_folder_uses_only_…`, `test_load_definitions_from_module_does_the_opposite`).
  - `defs/` 아래 모듈 하나가 import 에서 터지면 코드 로케이션 전체가 안 뜬다 (`test_import_error_in_any_defs_module_fails_the_whole_code_location`). Airflow 처럼 "DAG 파일 하나만 import error" 로 격리되지 않는다.
- `ScheduleDefinition(job=…, cron_schedule=…)` 에 이름을 안 주면 `<job 이름>_schedule` 이 된다.

### CLI 두 벌
| 할 일 | dg (프로젝트 기준, pyproject 의 [tool.dg] 를 읽음) | dagster (모듈/파일 기준) |
|---|---|---|
| 정의 목록 | `dg list defs [--json]` (assets/asset_checks/jobs/resources/schedules/sensors 섹션) | `dagster asset list -m learn_dagster.definitions`, `dagster job list -m …` |
| 로드 검증 | `dg check defs` (yaml 스키마 검사 + 로드; 실패하면 exit 1, `DAGSTER_IS_DEFS_VALIDATION_CLI=1`) | `dagster definitions validate -m …` |
| 로컬 UI+데몬 | `dg dev [-p 포트]` (임시 인스턴스, `DAGSTER_IS_DEV_CLI=1`) | `dagster dev -m …` |
| 실행 | `dg launch --assets …` | `dagster asset materialize`, `dagster job execute` |
- `dagster … -m learn_dagster.definitions` 로 열면 코드 로케이션 이름이 모듈 이름이 되어 dg 의 기본 이름(폴더 이름 `dagster`) 과 다르다는 WARNING 이 난다. `[tool.dg.project] code_location_name` 으로 맞출 수 있다.

### 인스턴스 (`DagsterInstance`)
- 실행 기록(run/event log/schedule 상태) 을 저장하는 곳. `DagsterInstance.get()` 은 `$DAGSTER_HOME` 이 없으면 `DagsterHomeNotSetError`(내부 모듈 `dagster._core.errors` 에만 있다). `DAGSTER_HOME/dagster.yaml` 이 비어 있어도 된다.
- 기본 구성 (dagster.yaml 없음): `SqliteRunStorage`(`history/runs.db`), `SqliteEventLogStorage`(`history/runs/index.db` + run 별 db), `SqliteScheduleStorage`(`schedules/schedules.db`), `DefaultRunLauncher`, **`QueuedRunCoordinator`**(런은 큐에 들어가고 데몬이 꺼내 띄운다 → 데몬 없이 UI 에서 Launch 하면 `QUEUED` 로 멈춘다, 11장), `LocalComputeLogManager`.
- `DagsterInstance.ephemeral()`: 전부 메모리(`InMemoryRunStorage`/`InMemoryEventLogStorage`/`SyncInMemoryRunLauncher`), `is_ephemeral=True`. `dg.materialize()` 가 instance 없이 호출되면 이걸 쓴다. `DagsterInstance.local_temp(dir)`: 임시 디렉터리에 sqlite 로 만든 영속 인스턴스 (테스트의 `instance` 픽스처).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| DAG 폴더를 dag-processor 가 주기적으로 파싱, 파일마다 import error 격리 | 코드 로케이션(프로세스) 을 한 번 로드, 모듈 하나가 깨지면 전체 실패. 코드 바꾸면 Reload |
| 메타데이터 DB + `airflow.cfg` | 인스턴스(`DAGSTER_HOME/dagster.yaml`) |
| `airflow standalone` | `dg dev` (웹서버 + 데몬 + 코드 서버) |
| DAG 가 최상위 단위 | asset 이 최상위, job/schedule 은 asset 선택을 감싼 것 |

## 헷갈렸던 점 / 함정
- `dg` 명령은 항상 프로젝트 루트(`pyproject.toml` 의 `[tool.dg]`) 를 찾아 올라간다. 이 레포의 루트에는 없으므로 `dagster/` 안에서 돌린다.
- `.dg/telemetry.yaml` 은 `create-dagster` 가 만드는 익명 id 다. 테스트는 `DAGSTER_TELEMETRY_ENABLED=false` 로 돌린다.
- `Definitions.validate_loadable(defs)` 는 정적 메서드다 (`defs.validate_loadable()` 이 아니다).

## 오해 → 실제
- **오해**: 한 모듈에 최상위 asset 과 `@definitions` 함수를 같이 두면 둘 다 수집된다.
  **실제**: `load_from_defs_folder` 는 `@definitions` 반환값만 쓰고 최상위 asset 은 조용히 버린다 (`dg list defs` 에 리소스만 나왔다). `load_definitions_from_module` 은 반대로 최상위만 쓴다 (`test_defs_folder_uses_only_the_definitions_function_when_a_module_has_one`, `test_load_definitions_from_module_does_the_opposite`).
- **오해**: `dg scaffold defs dagster.asset my_asset` 처럼 이름만 주면 된다.
  **실제**: `Expected a path ending in .py` 로 거부. `my_asset.py` 처럼 파일 경로를 준다 (`test_dg_scaffold_defs_needs_py_suffix_and_writes_under_defs`).
- **오해**: `ScheduleDefinition` 에 `name` 을 안 주면 오류다.
  **실제**: `hello_job_schedule` 로 자동 명명 (`test_dg_list_defs_json_shows_every_section`).
- **오해**: dagster.yaml 이 없는 인스턴스의 run coordinator 기본값은 즉시 실행(`DefaultRunCoordinator`) 이다.
  **실제**: `QueuedRunCoordinator` 다 (`test_instance_get_needs_dagster_home_but_ephemeral_and_local_temp_do_not`, `test_dagster_home_with_empty_dagster_yaml_gives_same_defaults`).

## 대응 테스트
- [tests/test_00_project_structure.py](../tests/test_00_project_structure.py)

## 참고
- 설치: https://docs.dagster.io/getting-started/installation
- 프로젝트 만들기 / 구조: https://docs.dagster.io/guides/build/projects/creating-projects , https://docs.dagster.io/guides/build/projects/project-structure/project-overview
- 개념 요약 (asset/definitions/code location): https://docs.dagster.io/getting-started/concepts
- Definitions API (`@definitions`, `load_from_defs_folder`, `load_definitions_from_module`): https://docs.dagster.io/api/dagster/definitions
- dg CLI: https://docs.dagster.io/api/clis/dg-cli/dg-cli-reference , dagster CLI: https://docs.dagster.io/api/clis/cli
- 로컬 실행과 인스턴스: https://docs.dagster.io/deployment/oss/deployment-options/running-dagster-locally , https://docs.dagster.io/deployment/oss/dagster-yaml
