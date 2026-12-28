# 13. Dagster Pipes — 외부 프로세스와 Dagster 를 잇는 프로토콜

**한 줄 요약**: Pipes 는 "외부 프로세스(서브프로세스, Databricks, K8s, Lambda …) 에 **컨텍스트**를 넘기고, 그 프로세스가 **메시지**(로그·materialization·check·custom) 를 돌려보내는" 얇은 JSON 프로토콜이다. 오케스트레이션 쪽은 `dagster` 의 `PipesSubprocessClient`/`open_pipes_session`, 외부 쪽은 `dagster` 의존 없이 `dagster-pipes` 의 `open_dagster_pipes()` 만 쓴다. 데이터는 넘기지 않고 **보고만** 한다.

## 핵심 개념

### 외부 프로세스 쪽 (`dagster_pipes`)
- `with open_dagster_pipes() as ctx:` (기본 `PipesEnvVarParamsLoader` + `PipesDefaultContextLoader` + `PipesDefaultMessageWriter`). 정보: `ctx.asset_key/asset_keys`, `run_id`, `job_name`, `retry_number`, `code_version`, `is_partition_step`, `partition_key/partition_key_range/partition_time_window`, `extras`/`get_extra()`, `provenance`.
- 보고: `ctx.log.info()`(이벤트 로그로 스트리밍), `ctx.report_asset_materialization(metadata=, data_version=, asset_key=)`, `ctx.report_asset_check(check_name=, passed=, asset_key=, metadata=, severity=)`, `ctx.report_custom_message(json)`. 메타데이터는 int/float/str/bool/null 은 그대로, 그 외엔 `{"type": "url"|"json"|"table"|"path"|…, "raw_value": …}` 로 쓰면 오케스트레이션 쪽에서 `UrlMetadataValue` 등으로 복원된다.
- 같은 asset key 로 `report_asset_materialization` 을 두 번 하면 `DagsterPipesError` 로 외부 프로세스가 죽는다. multi asset 은 `asset_key=` 를 명시해 각각 보고한다.
- Dagster 가 띄우지 않은 상태로 실행하면 `DagsterPipesWarning: This process was not launched by a Dagster orchestration process` 를 내고 컨텍스트는 `MagicMock` 이라 모든 보고가 no-op 이다(스크립트는 그대로 돈다). `PipesEnvVarParamsLoader().is_dagster_pipes_process()` 로 구분.

### 오케스트레이션 쪽 (`dagster`)
- `PipesSubprocessClient(env=, cwd=, forward_stdio=, forward_termination=)` 리소스. `client.run(command=[…], context=context, extras={…}, env={…})` → `PipesClientCompletedInvocation`: `get_materialize_result()`, `get_results()`(multi asset), `get_asset_check_result()`, `get_custom_messages()`. asset check 에서는 `context.op_execution_context` 를 넘긴다.
- bootstrap: 환경 변수 `DAGSTER_PIPES_CONTEXT`/`DAGSTER_PIPES_MESSAGES`(zlib+base64 JSON; `dagster_pipes.decode_param`) 두 개. 기본 injector/reader 는 임시 파일(`{"path": …}`, messages 쪽엔 `include_stdio_in_messages`) 이고, 컨텍스트 payload 키는 `asset_keys, code_version_by_asset_key, extras, job_name, partition_key, partition_key_range, partition_time_window, provenance_by_asset_key, retry_number, run_id`. `PipesEnvContextInjector` 는 payload 자체를 env var 에 넣고, 클라우드용은 S3/DBFS/GCS 등 blob store reader/writer.
- 직접 제어하려면 `with open_pipes_session(context=, extras=, context_injector=, message_reader=) as session:` 에서 `session.get_bootstrap_env_vars()`(또는 `get_bootstrap_cli_arguments()`) 를 외부 프로세스에 넘기고 `yield from session.get_results()` 로 결과를 흘린다(블록이 닫힌 뒤 한 번 더). `context_injector`/`message_reader` 는 필수이고 실제 실행 컨텍스트가 필요하다(`build_asset_context()` 로는 안 된다).
- 외부 프로세스의 `print` 는 compute log(stdout) 로만 가고 이벤트 로그엔 없다. 외부 예외는 stderr 로만 보이고 step 실패 메시지는 `DagsterPipesExecutionError: External execution process failed with code 1` 뿐이다. 보고가 전혀 없어도 `get_materialize_result()` 는 빈 `MaterializeResult` 를 만들어 성공으로 기록된다.

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| `BashOperator`/`PythonVirtualenvOperator`/`KubernetesPodOperator` 가 외부 코드를 띄우고 결과는 XCom(JSON) | Pipes client 가 띄우고 외부 코드가 materialization/check/log 를 구조화해 보고 |
| 외부 코드는 Airflow 를 모른다(로그는 stdout 뿐) | 외부 코드가 `dagster-pipes`(의존성 거의 없음) 로 파티션/run id/extras 를 읽고 로그를 스트리밍 |
| Dataset 이벤트는 operator 가 outlets 로 | 외부 프로세스가 직접 asset key 별 materialization 보고 |

## 헷갈렸던 점 / 함정
- `dg.file_relative_path(__file__, "external_code.py")` 로 스크립트 경로를 잡고 파이썬은 `sys.executable` 로 띄운다(가상환경).
- `open_pipes_session` 의 `yield from session.get_results()` 를 블록 안과 밖에서 모두 호출해야 늦게 온 메시지를 놓치지 않지만, 같은 결과를 두 번 yield 하면 `returned an output "result" multiple times` 가 난다(버퍼는 한 번만 비워진다 → 바깥 호출만으로 충분했다).
- `AssetCheckExecutionContext` 는 `op_execution_context` 로 바꿔 넘긴다.

## 오해 → 실제
- **오해**: 외부 프로세스가 아무것도 보고하지 않으면 asset 은 실패/미기록이다.
  **실제**: 빈 metadata 의 materialization 이 기록되고 성공이다 (`test_external_failures`).
- **오해**: 외부 예외 메시지(`RuntimeError: external code failed`) 가 step 실패 이벤트에 들어온다.
  **실제**: exit code 1 만 온다. 원인은 compute log(stderr) 로 본다 (`test_external_failures`).
- **오해**: temp file message reader 의 bootstrap 은 `path` 하나다.
  **실제**: `include_stdio_in_messages` 도 같이 간다 (`test_open_pipes_session_manually`).

## 대응 테스트
- [tests/test_13_pipes.py](../tests/test_13_pipes.py) — 정의: [src/learn_dagster/defs/13_pipes/pipes.py](../src/learn_dagster/defs/13_pipes/pipes.py), 외부 코드: [external_code.py](../src/learn_dagster/defs/13_pipes/external_code.py)

## 참고
- 튜토리얼: https://docs.dagster.io/integrations/external-pipelines/using-dagster-pipes (subprocess asset / modify external code / reference)
- 상세·커스터마이즈: https://docs.dagster.io/integrations/external-pipelines/dagster-pipes-details-and-customization
- API: https://docs.dagster.io/api/dagster/pipes , 외부 라이브러리: https://docs.dagster.io/integrations/libraries/pipes/dagster-pipes
