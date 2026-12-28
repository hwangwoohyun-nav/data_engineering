# 12. 웹서버·GraphQL·workspace — UI 뒤의 API 와 코드 로케이션

**한 줄 요약**: `dagster-webserver` 는 UI 와 **GraphQL(`/graphql`)**, 외부 asset **REST(`/report_asset_*`)** 를 한 프로세스에서 서비스한다. 코드는 웹서버 안에 없고 **코드 로케이션**(workspace.yaml 의 `python_module`/`python_file`/`grpc_server`) 마다 별도 프로세스(gRPC 코드 서버) 에서 로드된다. `dg dev`(= `dagster dev`) 는 웹서버 + daemon 을 함께 띄운다.

## 핵심 개념

### 웹서버와 workspace
- 실행: `dagster-webserver -w workspace/workspace.yaml -h 127.0.0.1 -p 3000` (`-m`/`-f` 로 하나만 띄울 수도). `--read-only` 는 launch/terminate/REST 보고 같은 쓰기를 `UnauthorizedError`(REST 는 401) 로 막고 조회만 허용한다. `-l /prefix` 로 하위 경로에 둔다(클라이언트는 `path_prefix`).
- `workspace.yaml` `load_from:` 항목 하나가 코드 로케이션 하나. `python_module`(module_name/attribute/working_directory/executable_path/location_name), `python_file`(relative_path …), `grpc_server`(host/port/socket/location_name). Definitions 는 로케이션당 하나의 `__repository__` 로 보인다. 로케이션마다 프로세스가 다르므로 가상환경을 달리할 수 있고 asset key 는 로케이션끼리 겹쳐도 로드는 된다(UI 가 충돌 표시).
- 직접 띄우는 코드 서버: `dagster api grpc -f/-m … -p PORT --location-name NAME`. `DagsterGrpcClient(host, port)` 의 `ping/heartbeat/list_repositories/reload_code` 로 확인한다. 웹서버가 띄우는 것과 달리 재배포(이미지 교체) 는 서버 쪽 책임이고 `isReloadSupported` 는 true.
- `/server_info` 로 버전 확인, `/download_debug/<run_id>` 는 UI 의 debug 파일(gzip), `/graphql` 은 GET 이면 GraphiQL.
- 예시 workspace: [workspace/workspace.yaml](../workspace/workspace.yaml) (python_module `learn` + python_file `extra`).

### GraphQL
- 생 쿼리: `POST /graphql {"query": …, "variables": …}`. 자주 쓰는 루트: `version`, `workspaceOrError.locationEntries{name loadStatus locationOrLoadError}`, `repositoriesOrError`, `assetNodes(group: {groupName, repositoryName, repositoryLocationName})`, `assetOrError(assetKey){assetMaterializations/assetObservations}`, `assetCheckExecutions(assetKey, checkName)`, `runsOrError`, `runOrError(runId)`, 뮤테이션 `launchRun`/`terminateRun`/`reloadRepositoryLocation`. 오류는 union 타입(`… on PythonError`, `UnauthorizedError`) 으로 온다.
- `DagsterGraphQLClient(host, port_number=, path_prefix=, headers=)`: `submit_job_execution(job, repository_location_name=, repository_name=, run_config=, tags=, op_selection=, asset_selection=)` → run id (이름이 유일하면 location/repo 생략 가능), `get_run_status(run_id)` → `DagsterRunStatus`, `terminate_run(run_id)`, `reload_repository_location(name)` → `ReloadRepositoryLocationInfo(status, failure_type, message)`. 실패는 `DagsterGraphQLClientError(kind, payload)` 이고 kind 가 `JobNotFoundError`/`RunConfigValidationInvalid`(서버가 run_config 를 검증)/`TerminateRunFailure`/`UnauthorizedError`.
- `submit_job_execution` 은 run 을 run coordinator 에 넘긴다. `DefaultRunCoordinator` 면 웹서버가 바로 launch 하고(테스트), 기본 `QueuedRunCoordinator` 면 daemon 이 있어야 뜬다(11장). run 태그에 `dagster/code_location` 이 붙는다.

### 외부 asset REST
- `POST /report_asset_materialization/`, `/report_asset_observation/`, `/report_asset_check/` — JSON 본문(`asset_key`, `metadata`, `data_version`, `description`, `partition`, `check_name`, `passed`, `severity`) 또는 경로(`/report_asset_materialization/<key>`) + query param. 성공은 `200 {}`, key 없음/잘못된 content type 은 400. 정의에 없는 key 도 받는다. 기록된 이벤트는 run id 가 빈 문자열(runless) 이고 `dagster/data_version(_is_user_provided)` 태그가 붙는다. Dagster+ 는 `Dagster-Cloud-Api-Token` 헤더.
- 인스턴스 API 가 되는 곳(센서/op) 에서는 `instance.report_runless_asset_event` (10장), 밖(cron/Airflow/다른 머신) 에서는 REST.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| webserver(UI) + REST API(`/api/v2`, OpenAPI) | webserver(UI) + GraphQL + 외부 asset REST |
| DAG 파일을 scheduler/webserver 가 직접 파싱 | 코드 로케이션 프로세스(gRPC) 가 로드, 웹서버는 메타데이터만 |
| 한 환경(`PYTHONPATH`) | 로케이션마다 다른 가상환경/이미지 |
| `airflow dags trigger`, REST `dagRuns` | `dagster job launch`, GraphQL `launchRun`, `DagsterGraphQLClient.submit_job_execution` |
| Dataset 이벤트 REST(`/datasets/events`) | `/report_asset_materialization/` |

## 헷갈렸던 점 / 함정
- `AssetCheckSpec(asset=…)` 에 `AssetSpec` 객체를 주면 `CheckError`(Expected str, got AssetKey). key 문자열이나 `AssetKey` 를 준다. 로드 오류는 웹서버가 뜨긴 하지만 그 로케이션만 `PythonError` 로 표시된다.
- asset 조회 쿼리는 `assetNodes(group: {…})` 처럼 repository/location 까지 줘야 한 그룹만 나온다. 체크 이력은 `assetCheckExecutions` 이고 `evaluation.passed` 는 없다(`status`).
- GraphQL 클라이언트의 기본 timeout 은 300초라 서버가 없으면 생성 시점이 아니라 첫 호출에서 `DagsterGraphQLClientError` 가 난다.

## 오해 → 실제
- **오해**: 정의에 없는 asset key 로 REST 보고를 하면 400 이다.
  **실제**: 200 으로 받아 저장한다. 검증은 하지 않는다 (`test_external_asset_rest_api`).
- **오해**: `--read-only` 웹서버는 REST 보고는 허용한다(쓰기 GraphQL 만 막는다).
  **실제**: `/report_asset_*` 도 401 로 막는다 (`test_read_only_webserver_with_path_prefix`).

## 대응 테스트
- [tests/test_12_webserver_graphql.py](../tests/test_12_webserver_graphql.py) — 정의: [src/learn_dagster/defs/12_webserver/webserver.py](../src/learn_dagster/defs/12_webserver/webserver.py), workspace: [workspace/](../workspace/)

## 참고
- 웹서버/UI: https://docs.dagster.io/guides/operate/webserver
- GraphQL 클라이언트: https://docs.dagster.io/api/graphql/graphql-client , API: https://docs.dagster.io/api/graphql/dagster-graphql
- workspace.yaml: https://docs.dagster.io/guides/build/projects/workspaces/workspace-yaml
- 외부 asset REST: https://docs.dagster.io/api/rest-api , 인스턴스 API: https://docs.dagster.io/api/dagster/external-assets-instance-api
- 로컬 실행: https://docs.dagster.io/deployment/oss/deployment-options/running-dagster-locally
