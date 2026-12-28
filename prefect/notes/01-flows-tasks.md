# 01. Flow 와 Task 기본: 호출 방식, 파라미터, 서브플로우

**한 줄 요약**: `@flow`/`@task` 는 함수를 감싸 호출마다 flow run / task run 을 서버에 기록하는 객체(`Flow`/`Task`) 로 바꾼다. 그래프는 미리 선언하지 않고 **호출하면서** 생기며, 상류 추적은 future 를 넘길 때만 기록된다.

## 핵심 개념

### Flow / Task 객체
| 항목 | Flow | Task |
|---|---|---|
| 이름 기본값 | 함수 이름의 `_` → `-` (`learn_sum_flow` → `learn-sum-flow`) | 함수 이름 그대로 (`outer_task`) |
| description | docstring | docstring |
| version | 파일 내용 해시(md5, 32자). `version="1.2.3"` 로 고정 가능. 런의 `flow_version` 에 기록 | - |
| 식별 | `flow` 레코드(이름) | `task_key` = `<함수 qualname>-<코드 객체 해시 8자>` (`add-6cfbcfc7`). **태스크 `name` 이 아니라 함수 기준** |
| 런 이름 | `flow_run_name="named-{who}"` (파라미터 템플릿 또는 함수), 없으면 `adjective-animal` | `task_run_name="scale-{x}-by-{factor}"`, 없으면 `<이름>-<dynamic key 앞 3자>` (`add-b4c`) |
| 원본 함수 | `.fn` | `.fn` |
| 변형 | `.with_options(name=…, …)` 는 새 객체, 원본은 그대로 | 같음 (`task_key` 는 함수 기준이라 안 바뀜) |

### 태스크를 부르는 세 가지 방법
- `task(x)` : 블로킹, 결과 값을 돌려준다.
- `task.submit(x)` : task runner(기본 `ThreadPoolTaskRunner`) 에 넘기고 `PrefectConcurrentFuture` 를 바로 돌려준다. `.result()`/`.wait()`.
- `task.map([..], y)` : 요소마다 submit, `PrefectFutureList` (`.result()` 로 리스트). `unmapped()` 로 고정 인자 (06장).
- (`task.delay()` : 백그라운드 태스크 워커가 실행, 15장.)

future 를 다른 태스크/서브플로우 인자로 주면 **값으로 해석**되고(컨테이너 안까지 뒤진다) task run 의 `task_inputs` 에 상류 task run id 가 기록된다. `quote(obj)` 로 감싸면 뒤지지 않고 그대로 넘긴다.

### 파라미터
타입 힌트로 pydantic 검증·강제 변환(`"7"` → `7`, dict → `BaseModel`). 실패하면 `ParameterTypeError` 이고 flow run 은 `PENDING → FAILED` (Running 없음, 메시지 "Validation of flow parameters failed…"). `validate_parameters=False` 면 그대로 통과. `flow.parameters` 가 OpenAPI 스키마(`properties`/`required`/`definitions`, 각 속성에 `position`) 다 — 배포 UI 폼과 API 호출 검증에 쓰인다. API 로 런을 만들 땐 키워드만 가능하고 파라미터 크기 기본 512KB 제한.

### 서브플로우와 중첩
- 플로우가 플로우를 부르면 자식 flow run 이 따로 생기고, 부모 쪽엔 자식 플로우 이름의 task run(`learn-child-flow-0`, `task_key=learn_child_flow-<hash>`) 하나가 링크 역할을 한다: 그 task run 의 `state_details.child_flow_run_id` ↔ 자식의 `parent_task_run_id`.
- 서브플로우는 부모를 블로킹한다(비동기 플로우는 `asyncio.gather` 로 동시 실행 가능). 자식에겐 새 task runner 가 생긴다.
- 태스크는 플로우 밖에서도 부를 수 있고(`flow_run_id` 가 없는 task run), 태스크가 태스크를 불러도 된다(같은 flow run 에 둘 다 기록).
- 지원 함수: 동기/비동기, 인스턴스/클래스/정적 메서드, 제너레이터.

## 헷갈렸던 점 / 함정
- **독립 태스크 런(플로우 밖 호출) 의 서버 기록에 엉뚱한 flow_run_id 가 붙는다(3.9.9)**: 클라이언트 쪽 `state.state_details.flow_run_id` 는 None 이지만, 같은 프로세스에서 앞서 플로우가 한 번이라도 돌았으면 태스크 런 이벤트의 related 에 그 flow-run 이 캐시로 붙고(12장 참고) 서버의 TaskRunRecorder 가 거기서 flow_run_id 를 채운다. "플로우 없는 런" 을 서버 기록으로 판정하지 말 것.
- **task run 기록은 최종 일관성**이다. 클라이언트가 이벤트로 보내고 서버의 `TaskRunRecorder` 가 적으므로 플로우가 끝난 직후 `/task_runs/filter` 가 비어 있을 수 있다. 테스트 헬퍼 `task_runs(id, n=…)`/`task_run(id)` 는 보일 때까지 기다린다. flow run 은 동기 API 호출이라 바로 보인다.
- 태스크를 **직접 호출**해 받은 값(평범한 int) 을 다음 태스크에 넘기면 `task_inputs` 가 비어 lineage 가 없다. UI 의 태스크 그래프 의존선을 원하면 `.submit()` 의 future 를 넘기거나 `wait_for=` 를 쓴다.
- 서브플로우에 future 를 넘기면 실행엔 값이 들어가지만 서버에 기록된 자식 런의 `parameters` 는 `{"x": "<PrefectConcurrentFuture>"}` 처럼 해석 전 표현이다.
- 플로우 밖에서 태스크를 부르면 "attempted to send logs to the API without a flow run id" 경고가 난다(`PREFECT_LOGGING_TO_API_WHEN_MISSING_FLOW=ignore`).

## 오해 → 실제
- **오해**: task run 이름은 `add-0`, `add-1` 처럼 호출 순번이 붙을 것이다.
  **실제**: dynamic key 가 uuid4 이고 이름은 그 앞 3자(`add-b4c`). 순번(`-0`) 은 서브플로우 링크 task run 에만 쓰인다 (`test_direct_call_records_flow_and_task_runs`, `test_subflow_is_linked_through_a_task_run`).
- **오해**: `with_options(name="add-v2")` 하면 `task_key` 도 바뀐다.
  **실제**: `task_key` 는 함수 qualname + 코드 해시라 그대로다 (`test_with_options_makes_a_variant`).
- **오해**: 직접 호출로 받은 값을 다음 태스크에 넘겨도 상류가 기록된다.
  **실제**: 기록되지 않는다(`task_inputs` 빈 리스트). future 를 넘겨야 한다 (`test_submit_and_map_return_futures`).
- **오해**: 제너레이터를 `return` 하면 문서대로 소비된 리스트가 돌아온다.
  **실제**: `return_state=True` 로 얻은 상태의 `.result()` 는 `[1, 2, 3]` 이지만, 그냥 호출한 반환값은 **이미 소비된 원래 제너레이터 객체**(`list(g) == []`) 다 (`test_generators_methods_async`).
- **오해**: 파라미터 검증 실패 런은 `start_time` 이 비어 있을 것이다.
  **실제**: 상태 이력은 `PENDING → FAILED` 로 Running 이 없지만 `start_time` 은 채워진다 (`test_parameter_validation_and_coercion`).
- **오해**: 플로우 version 해시는 8자다.
  **실제**: 32자 md5 (`test_flow_metadata_defaults`).

## 대응 테스트
- [tests/test_01_flows_tasks.py](../tests/test_01_flows_tasks.py), 플로우 정의 [flows/01_flows_tasks.py](../flows/01_flows_tasks.py)

## 참고
- Flows: https://docs.prefect.io/v3/concepts/flows
- Tasks: https://docs.prefect.io/v3/concepts/tasks
- 워크플로 작성/실행: https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run
- 입력 전달/검증: https://docs.prefect.io/v3/how-to-guides/workflows/pass-inputs
- 메타데이터(이름/런 이름): https://docs.prefect.io/v3/how-to-guides/workflows/custom-metadata
