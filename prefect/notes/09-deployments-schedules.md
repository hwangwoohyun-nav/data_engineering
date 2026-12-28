# 09. 배포와 스케줄: to_deployment/serve, run_deployment, 스케줄, 동시성

**한 줄 요약**: 배포(deployment) 는 "어느 플로우를 어디서(entrypoint/path) 어떤 기본값으로 언제(schedules) 돌릴지" 를 서버에 등록한 것이다. `flow.serve()`/`serve(*to_deployment)` 는 배포를 등록하고 같은 프로세스가 런을 집어 **서브프로세스**로 돌린다(워커 없는 정적 인프라). 스케줄러 서비스는 배포의 스케줄로 SCHEDULED 런을 미리 만든다.

## 핵심 개념

### 배포 스키마와 등록
- 필수: `name`, `flow_id`, `entrypoint`(`파일.py:함수` 또는 모듈 경로). `path` 는 런타임 작업 디렉터리(serve 는 `"."`). 고유 이름은 `<flow-name>/<deployment-name>`.
- `flow.to_deployment(name, parameters, tags, description, version, schedules/cron/interval/rrule, concurrency_limit, paused, …)` 는 서버에 아무것도 안 만드는 `RunnerDeployment` 객체. `.apply()` 또는 `serve()` 가 등록한다. 같은 flow/이름이면 갱신(id 유지, 빠진 필드는 기본값으로 되돌아간다).
- 기본값: `description` = 플로우 docstring, `version` = git 레포 안이면 HEAD 커밋 해시 앞 8자(아니면 플로우 파일 해시), `enforce_parameter_schema=True`(타입이 틀린 파라미터는 런 생성 때 422), `parameter_openapi_schema` 는 함수 시그니처에서, `work_pool_name=None`(serve 방식).
- CLI: `prefect deployment ls | inspect <flow>/<name> | run | delete | schedule …`.

### 스케줄
| 종류 | 예 | 비고 |
|---|---|---|
| `Cron("0 9 * * MON-FRI", timezone=, day_or=)` | 시계 시각 기준 | croniter |
| `Interval(60 \| timedelta, anchor_date=, timezone=)` | 일정 간격 | anchor 는 시작점이 아니라 간격 계산 기준 |
| `RRule("FREQ=MONTHLY;BYDAY=-1FR")` | iCal 규칙 | 저장될 때 `DTSTART:…\n` 이 앞에 붙는다 |
- 한 배포에 여러 개. 각 스케줄은 `slug`, `active`, `parameters`(배포 기본값 위에 덮인다) 를 가진다. `prefect deployment schedule ls|create(--cron/--interval/--rrule, --replace)|pause|resume|delete|clear`.
- 스케줄러(`server.services.scheduler`, 이 주제 loop 5s/min_runs 3) 는 "최대 100개, 100일, 최소 3개, 최소 1시간" 규칙으로 `auto_scheduled=True` SCHEDULED 런을 만든다. 스케줄을 바꾸거나 끄면 **예정 런을 전부 지우고** 다시 만든다(다른 스케줄의 런도 잠시 사라졌다가 돌아온다).
- 잘못된 cron 은 422.

### serve 와 run_deployment
- `serve(*deployments, limit=, pause_on_shutdown=True)`: 등록 후 `PREFECT_RUNNER_POLL_FREQUENCY`(기본 10s) 마다 SCHEDULED 런을 폴링해 서브프로세스로 실행(pid 다름). 10초 앞까지 prefetch.
- 내릴 때(SIGTERM) 배포를 `paused=True` 로 만든다(스케줄의 `active` 는 그대로). 다음 serve 가 등록하며 `paused=False` 로 되살린다(명시적으로 `paused=` 를 준 경우 제외). 배포 자체는 남는다.
- 런의 상태 전이: Scheduled → Pending(runner 가 집음) → Submitting(PENDING 타입, 프로세스 띄우는 중) → Running → Completed. `infrastructure_pid` 는 serve 에선 None.
- `run_deployment("flow/name", parameters=, timeout=(None=끝까지 대기, 0=바로 반환), scheduled_time=, flow_run_name=, tags=, idempotency_key=, as_subflow=True)`: 런은 배포의 parameters/tags 를 물려받고(호출 파라미터가 덮음) `runtime.deployment.name/id/version` 으로 자기 배포를 안다. 같은 `idempotency_key` 는 같은 런을 돌려준다. 플로우 안에서 부르면 자식 런이 부모의 서브플로우로 연결된다(`parent_task_run_id`), `as_subflow=False` 면 독립.
- CLI `prefect deployment run flow/name --param k=v --flow-run-name "run-{param}" --watch | --start-in "2 hours" | --tag`.
- 아무도 집지 않는 SCHEDULED 런은 예정 시각 + `late_runs.after_seconds`(이 주제 5s, 기본 5s, 루프 60s→5s) 뒤 상태 이름 `Late`(타입 SCHEDULED).

### 배포 동시성 제한
- `concurrency_limit=N` 또는 `ConcurrencyLimitConfig(limit, collision_strategy=ENQUEUE|CANCEL_NEW, grace_period_seconds)`. 내부적으로 06장의 전역 제한 `deployment:<id>` 가 만들어진다(API 의 `global_concurrency_limit`, 옛 `concurrency_limit` 필드는 None).
- 슬롯은 Pending 에 들어갈 때 잡고 Pending/Running/Cancelling 을 벗어날 때 놓는다. ENQUEUE(기본) 면 두 번째 런이 `AwaitingConcurrencySlot`(SCHEDULED) 으로 기다렸다 돌고, CANCEL_NEW 면 취소된다.

## 헷갈렸던 점 / 함정
- serve 가 내려가면 배포가 `paused` 되므로 스케줄 런이 안 만들어진다. "스케줄이 멈췄다" 면 `prefect deployment ls` 의 paused 를 본다.
- `runtime.deployment.parameters` 는 배포의 기본값이 아니라 **이 런의 실제 파라미터**(기본값+호출값).
- 결과는 기본으로 영속화되지 않으므로 `run_deployment` 로 받은 `fr.state.result()` 를 읽으려면 플로우에 `persist_result=True` 가 필요하다(같은 머신의 로컬 저장소).
- `prefect deployment schedule create --replace` 와 `clear`, `deployment delete` 는 확인 프롬프트를 띄운다(테스트는 stdin 으로 `y`).
- 다른 세션이 같은 레포에 커밋하면 배포 version(HEAD 앞 8자) 이 바뀐다. 테스트는 최근 커밋 5개 중 하나인지로 확인한다.

## 오해 → 실제
- **오해**: 배포 `path` 는 cwd 절대 경로.
  **실제**: `"."` (`test_to_deployment_builds_object_and_apply_registers`).
- **오해**: serve 를 내리면 각 스케줄의 `active` 가 False 가 된다.
  **실제**: 배포 `paused=True` 가 되고 스케줄 active 는 그대로. 다음 serve 가 paused=False 로 되돌린다 (`test_late_runs_and_serve_shutdown_pauses_schedules`).
- **오해**: 런 상태 전이는 Scheduled→Pending→Running→Completed.
  **실제**: Pending 과 Running 사이에 `Submitting`(PENDING 타입) 이 하나 더 있다. `infrastructure_pid` 는 serve 에선 비어 있다 (`test_run_deployment_executes_in_serve_subprocess`).
- **오해**: `runtime.deployment.parameters` 는 배포 기본값.
  **실제**: 런의 실제 파라미터 (`test_run_deployment_executes_in_serve_subprocess`).
- **오해**: API 응답의 `concurrency_limit` 필드에 1 이 들어 있다.
  **실제**: None 이고 `global_concurrency_limit.limit` 이 1 (`test_deployment_concurrency_limit_enqueue_vs_cancel_new`).
- **오해**: 스케줄 하나를 pause 해도 다른 스케줄의 예정 런은 그대로다.
  **실제**: 예정 런이 전부 지워졌다가 스케줄러가 다시 만든다 (`test_schedules_cron_interval_rrule_and_scheduler_creates_runs`).

## 대응 테스트
- [tests/test_09_deployments_schedules.py](../tests/test_09_deployments_schedules.py), 플로우/serve 스크립트 [flows/09_deployments_schedules.py](../flows/09_deployments_schedules.py)

## 참고
- Deployments: https://docs.prefect.io/v3/concepts/deployments , https://docs.prefect.io/v3/how-to-guides/deployments/create-deployments
- serve: https://docs.prefect.io/v3/how-to-guides/deployment_infra/run-flows-in-local-processes
- Schedules: https://docs.prefect.io/v3/concepts/schedules , https://docs.prefect.io/v3/how-to-guides/deployments/create-schedules
- run_deployment: https://docs.prefect.io/v3/how-to-guides/deployments/run-deployments
