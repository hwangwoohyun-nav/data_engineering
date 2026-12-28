# 12. 이벤트와 자동화, 일시정지/중단

**한 줄 요약**: 서버에서 일어나는 모든 일(상태 전이, 워커 하트비트, 블록 호출, 내가 낸 커스텀 이벤트) 은 **이벤트**로 쌓이고, **자동화**는 "트리거(이벤트가 있거나/없거나) → 액션(배포 실행, 런 취소, 일시정지, 알림…)" 규칙이다. `pause_flow_run`/`suspend_flow_run` 은 사람이 개입할 때까지 런을 멈춘다.

## 핵심 개념

### 이벤트
- 스키마: `occurred, event(이름), resource(기본 자원, 라벨 dict), related(관련 자원 목록, role 라벨), payload, id, follows, received`. 조회 `POST /events/filter {filter:{event:{name:[…]}, resource:{id:[…]}}, limit ≤ 50}`, CLI `prefect event stream|emit`.
- 엔진이 내는 것: `prefect.flow-run.<StateName>`/`prefect.task-run.<StateName>` (resource 에 `prefect.state-type/name/timestamp`, `prefect.run-count`; related 에 flow(role `flow`), deployment, work-pool, tag; payload 에 `initial_state/validated_state`). 상태 전이 이벤트는 직전 전이 이벤트를 `follows` 로 가리킨다.
- 커스텀: `emit_event(event, resource={"prefect.resource.id": …, 기타 라벨}, payload=, related=, follows=)` → Event 객체(id) 를 즉시 돌려주고 백그라운드 워커가 보낸다. 런 안에서 내면 flow-run/flow(배포면 deployment 등) 가 related 로 자동으로 붙는다. 이름은 `acme.order.created` 처럼 "자원.동작" 문법을 권장. `prefect.` 접두사는 예약이라지만 실제로 거부되진 않는다.
- `follows`: 같은 인과 사슬의 두 이벤트 순서를 선언(5분 안). 트리거의 `after`/`expect` 순서 판정에 쓰인다.

### 자동화 (`prefect.automations.Automation`, `prefect automation create -f/-j | ls | inspect | pause | resume | delete`)
트리거 하나 + 액션 여러 개. `Automation(name, trigger, actions).create()`, `.read(id|name)`, `.update()/.disable()/.enable()/.delete()`.
- **EventTrigger**(`prefect.events.schemas.automations`): `match`(resource 라벨, 끝 `*` 와일드카드, `!` 부정), `match_related`(dict 또는 dict 목록), `expect`(세는 이벤트 이름), `after`(먼저 봐야 하는 이벤트), `for_each`(라벨 값마다 따로 평가, 예 `prefect.resource.id`), `threshold`, `within`(timedelta), `posture`:
  - `Reactive`: `within` 안에 `expect` 가 `threshold` 개 모이면 fire. `within=0` 이면 1개마다.
  - `Proactive`: `after` 를 본 뒤 `within`(10초 이상) 안에 `expect` 가 안 오면 fire (예: Running 뒤 Completed 가 없으면 → "멈춘 런").
- **CompoundTrigger**(`require="all"|"any"|N`, `within`, 자식 트리거들) 은 순서 무관, **SequenceTrigger** 는 자식이 **순서대로** fire 해야 한다. **MetricTrigger** 는 successes/duration/lateness 지표.
- 액션(`prefect.events.actions`): `RunDeployment(source="selected"|"inferred", deployment_id, parameters(Jinja), job_variables, schedule_after)`, `CancelFlowRun`, `ChangeFlowRunState`, `SuspendFlowRun/ResumeFlowRun`, `Pause/ResumeDeployment`, `Pause/ResumeWorkPool/WorkQueue`, `Pause/ResumeAutomation`, `SendNotification(block_document_id, subject, body)`, `CallWebhook`, `DoNothing`. inferred 는 트리거 이벤트의 자원(런/배포/풀) 을 대상으로 삼는다.
- Jinja 템플릿: `{{ event.payload.x }}`, `{{ event.resource.id }}`, `{{ automation.name }}`, `{{ flow_run.name }}`, `{{ flow_run | tojson }}` 등.
- 자동화도 이벤트를 낸다: `prefect.automation.triggered`(payload 에 `triggering_event`, `triggering_labels`) → `prefect.automation.action.triggered` → `action.executed|failed`(related 에 `triggering-event`, `automation-triggered-event`). 추적은 이걸로.
- 비활성(`enabled=false`) 이면 평가하지 않는다. 자동화가 만든 런은 `auto_scheduled=False`, `idempotency_key` 가 있다(5xx 재시도 때 중복 방지).

### 배포 트리거
- `to_deployment/serve/deploy(triggers=[DeploymentEventTrigger(expect, match, parameters={…Jinja…}, job_variables, schedule_after)])` 또는 prefect.yaml `triggers:`. 등록 때 `<deployment>__automation_N` 이름의 자동화(action run-deployment, selected) 가 만들어진다. **배포를 지워도 자동화는 남는다.**

### 일시정지와 중단 (사람 개입)
- `pause_flow_run(timeout=3600, poll_interval=10, wait_for_input=)`: 런이 `Paused`(PAUSED 타입, `pause_timeout`) 가 되고 **같은 프로세스가 기다린다**. `resume_flow_run(id)`/`POST /flow_runs/{id}/resume` 로 이어가면 같은 pid 에서 계속, run_count 그대로. 전이: Running → Paused → Running → Completed. 배포 없이도 된다.
- `suspend_flow_run()`: 프로세스를 끝내고 `Suspended`(PAUSED 타입) 로 둔다. resume 하면 Resuming → Pending → … 으로 **처음부터 다시** 돈다(Running 두 번, run_count 는 1 그대로). 두 번째 실행이 같은 `suspend_flow_run` 에 닿으면 이미 resume 된 pause key 라 지나간다. 배포 런에서만 가능(아니면 RuntimeError).
- 취소: 서버가 `Cancelling` 으로 바꾸면 serve/worker 가 서브프로세스를 죽이고 `Cancelled` 로 만든다.

## 헷갈렸던 점 / 함정
- `/events/filter` 의 `limit` 최대 50. 이벤트 저장(EventPersister) 은 비동기라 조회는 `wait_for`.
- **같은 프로세스에서 플로우가 한 번 돌고 나면 런 밖에서 낸 이벤트에도 그 런이 related 로 붙는다** (이벤트 워커가 컨텍스트를 복사·캐시). 테스트/스크립트에서 "런 밖 이벤트" 를 확인하려면 새 프로세스에서.
- Reactive 트리거는 `after` 이벤트를 본 뒤에 온 `expect` 만 센다. 같은 초에 낸 이벤트는 도착 순서가 뒤집힐 수 있으니 `follows` 를 단다.
- Proactive 의 `within` 최소 10초. 멈춘 런 취소 자동화는 그 배포의 런만 보도록 `match_related` 로 deployment 를 묶는다(아니면 다른 런도 취소된다).

## 오해 → 실제
- **오해**: 상태 전이 이벤트의 `follows` 는 None.
  **실제**: 직전 전이 이벤트 id (`test_flow_run_state_events_are_emitted`).
- **오해**: 런 밖 `emit_event` 의 related 는 비어 있다.
  **실제**: 같은 프로세스에서 방금 돈 런이 붙는다 (`test_custom_events_emit_event_and_cli`).
- **오해**: `prefect.` 접두사 이벤트는 거부된다.
  **실제**: 저장된다 (`test_custom_events_emit_event_and_cli`).
- **오해**: 배포 트리거 자동화 이름은 `<flow>/<deployment>__automation_0` 이고 배포 삭제 때 같이 지워진다.
  **실제**: `<deployment>__automation_N` 이고 배포를 지워도 남는다 (`test_deployment_trigger_creates_linked_automation`).
- **오해**: suspend 뒤 resume 하면 run_count 가 2.
  **실제**: 1 그대로(재시도가 아님), 상태 이름에 `Resuming` 이 끼고 Running 이 두 번 (`test_suspend_and_resume_via_deployment`).

## 대응 테스트
- [tests/test_12_events_automations.py](../tests/test_12_events_automations.py), 플로우/serve 스크립트 [flows/12_events_automations.py](../flows/12_events_automations.py)

## 참고
- Events: https://docs.prefect.io/v3/concepts/events
- Automations: https://docs.prefect.io/v3/concepts/automations , https://docs.prefect.io/v3/how-to-guides/automations/creating-automations
- Event triggers: https://docs.prefect.io/v3/concepts/event-triggers
- Deployment triggers: https://docs.prefect.io/v3/how-to-guides/automations/creating-deployment-triggers
- 상호작용(pause/suspend): https://docs.prefect.io/v3/advanced/interactive
