# 07. 런타임 컨텍스트, 로깅, 아티팩트

**한 줄 요약**: `prefect.runtime` 으로 "지금 어느 런인가" 를 읽고, `get_run_logger()` 로그와 `print`(log_prints) 는 flow_run_id/task_run_id 가 붙어 API 에 저장되며, 아티팩트(markdown/table/link/image/progress) 는 런에 붙는 사람용 출력물로 key 가 있으면 버전이 쌓인다.

## 핵심 개념

### 런타임 컨텍스트 (`prefect.runtime`)
| 모듈 | 속성 |
|---|---|
| `flow_run` | id, name, flow_name, flow_version(md5), parameters, run_count, tags, scheduled_start_time, parent_flow_run_id, root_flow_run_id, parent_deployment_id, job_variables, api_url, ui_url |
| `task_run` | id, name, task_name, parameters, run_count, tags, api_url, ui_url |
| `deployment` | id, name, version, parameters, flow_run_id |
- 런 밖에서는 기본값(`None`/`0`/`[]`/`{}`), 예외 없음. 태스크 안에서는 `task_run.*` 과 `flow_run.*` 둘 다 보인다(ThreadPool 에서도 FlowRunContext 가 전파된다). 서브플로우는 `parent_flow_run_id`/`root_flow_run_id` 가 부모 id.
- `PREFECT__RUNTIME__FLOW_RUN__<KEY>=값` 환경 변수로 값을 흉내 낼 수 있다(테스트용). 기존 속성은 같은 타입으로 캐스팅(run_count → int) 되고 없는 키도 문자열로 생긴다. **런 안에서도 환경 변수가 이긴다.**
- `get_run_context()` 는 태스크 안이면 `TaskRunContext`, 플로우 안이면 `FlowRunContext`(실제 클래스 이름 `EngineContext` 의 별칭), 밖이면 `MissingContextError`. `FlowRunContext.get()`/`TaskRunContext.get()` 은 없으면 `None`.

### 로깅
- `get_run_logger()` → 플로우 안 `prefect.flow_runs`, 태스크 안 `prefect.task_runs` 로거. 레코드에 `flow_run_id`(+태스크면 `task_run_id`) 가 붙어 배치(`PREFECT_LOGGING_TO_API_BATCH_INTERVAL`, 이 주제 0.5초) 로 API(`/logs/filter`) 에 저장된다. 엔진 로그("Beginning flow run", "Finished in state") 도 같은 곳에 쌓인다.
- 기본 레벨 INFO → `debug` 는 안 간다. `PREFECT_LOGGING_LEVEL=DEBUG` 면 사용자 debug 와 엔진 debug("Executing task …", heartbeat) 까지 간다.
- `log_prints=True` 면 `print` 가 INFO 로그가 되고 하위 태스크/서브플로우에 상속된다. 태스크에 `log_prints=False` 로 빼기. 전체 기본은 `PREFECT_LOGGING_LOG_PRINTS`.
- `logger.info(msg, extra={"send_to_api": False})` 는 콘솔만. `PREFECT_LOGGING_TO_API_ENABLED=false` 면 아무것도 안 보낸다.
- 다른 라이브러리 로거는 기본으로 안 간다. `PREFECT_LOGGING_EXTRA_LOGGERS=lib1,lib2` 로 포함시키되, 그 로거의 유효 레벨(루트 WARNING) 은 그대로라 info 는 빠진다(로거 레벨을 따로 낮춰야 한다).
- 런 밖에서 `get_run_logger()` 는 `MissingContextError`. 태스크 함수를 `.fn()` 으로 단위 테스트할 땐 `with disable_run_logger():`. 스레드/프로세스를 직접 만들면 컨텍스트가 안 넘어가므로 `contextvars.copy_context()` / `prefect.context.with_context`.
- 설정 전체는 `logging.yml` (`PREFECT_HOME/logging.yml` 또는 `PREFECT_LOGGING_CONFIG_PATH`), 키 하나는 `PREFECT_LOGGING_<PATH>_<TO>_<KEY>` (예: `PREFECT_LOGGING_LOGGERS_PREFECT_FLOW_RUNS_LEVEL`).

### 아티팩트 (`prefect.artifacts`)
- `create_markdown_artifact / create_table_artifact / create_link_artifact / create_image_artifact / create_progress_artifact(+update_progress_artifact)`. 런 안에서 부르면 flow_run_id(태스크면 task_run_id 도) 가 붙고, 런 밖에서도 만들 수 있다(둘 다 None).
- `key` 는 소문자/숫자/대시만(대문자·밑줄은 422). key 가 있으면 같은 key 로 만들 때마다 **새 버전(별도 id)** 이 쌓이고 `Artifact.get(key)`/`/artifacts/latest/filter`/`prefect artifact ls` 는 최신만, `prefect artifact inspect <key>` 는 모든 버전. key 없는 아티팩트는 latest 목록에 없고 런의 아티팩트 탭/`/artifacts/filter` 에만 있다.
- 저장 모양: link 는 `type=markdown`, data `[text](url)`; table 은 data 가 JSON **문자열**; image 는 URL 문자열; progress 는 숫자(0~100) 이고 update 는 제자리 갱신(같은 id).
- `prefect artifact delete <key>` 는 그 key 의 모든 버전을 지운다.

## 헷갈렸던 점 / 함정
- 로깅 설정(레벨, extra loggers, to_api) 은 프로세스가 로거를 구성할 때 읽히므로 `temporary_settings` 로는 바뀌지 않는다. 환경 변수를 준 새 프로세스로 확인했다.
- 로그는 비동기 배치라 API 조회는 `wait_for` 로 기다린다. 테스트 헬퍼 `logs_for(flow_run_id, n)`.
- `/logs/filter` 에 UUID 객체를 그대로 넣으면 JSON 직렬화 실패 → `str()`.
- `Artifact.get(key)` 는 런 안에서도 동기 호출로 된다(sync/async 자동 디스패치).

## 오해 → 실제
- **오해**: 플로우 안의 `get_run_context()` 타입 이름은 `FlowRunContext`.
  **실제**: `FlowRunContext` 는 `EngineContext` 의 별칭이라 `type(ctx).__name__ == "EngineContext"` (`test_runtime_inside_flow_and_task`).
- **오해**: 링크 아티팩트의 `type` 은 `link`, 테이블 data 는 리스트.
  **실제**: 링크는 `markdown` 타입(data 가 마크다운 링크), 테이블 data 는 JSON 문자열 (`test_artifacts_versions_and_lookup`).
- **오해**: `temporary_settings({PREFECT_LOGGING_LEVEL: "DEBUG"})` 로 debug 로그가 API 에 간다.
  **실제**: 이미 구성된 로거는 안 바뀐다. 새 프로세스 + 환경 변수로만 된다 (`test_logging_settings_apply_at_process_start`).
- **오해**: `PREFECT_LOGGING_EXTRA_LOGGERS` 에 넣은 로거의 info 도 간다.
  **실제**: 핸들러만 붙고 로거 레벨은 루트(WARNING) 를 따라 info 는 빠진다 (`test_logging_settings_apply_at_process_start`).

## 대응 테스트
- [tests/test_07_runtime_logging_artifacts.py](../tests/test_07_runtime_logging_artifacts.py), 플로우 정의 [flows/07_runtime_logging_artifacts.py](../flows/07_runtime_logging_artifacts.py)

## 참고
- Runtime context: https://docs.prefect.io/v3/concepts/runtime-context , https://docs.prefect.io/v3/how-to-guides/workflows/access-runtime-info
- Logging: https://docs.prefect.io/v3/how-to-guides/workflows/add-logging , https://docs.prefect.io/v3/advanced/logging-customization
- Artifacts: https://docs.prefect.io/v3/concepts/artifacts , https://docs.prefect.io/v3/how-to-guides/workflows/artifacts
