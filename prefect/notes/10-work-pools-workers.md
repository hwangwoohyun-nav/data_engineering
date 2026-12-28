# 10. 워크 풀과 워커, prefect.yaml

**한 줄 요약**: 워크 풀은 "런을 어떤 인프라에서 어떻게 띄울지" 의 템플릿(base job template) 이고, 워커는 그 풀을 폴링해 인프라(process 워커는 서브프로세스) 를 만들어 런을 실행하는 클라이언트 프로세스다. 배포는 `work_pool_name`/`work_queue_name`/`job_variables`/`pull_steps` 로 풀에 붙고, `prefect.yaml` + `prefect deploy` 는 그 정의를 선언적으로 관리한다.

## 핵심 개념

### 워크 풀
- `prefect work-pool create <name> --type process|docker|kubernetes|…` (API `POST /work_pools/`, 타입 생략 시 `prefect-agent` 가 아니라 process). 같은 이름은 409("already exists", `--overwrite` 로 갱신).
- 풀 필드: `type`, `base_job_template`(= `get-default-base-job-template --type <t>`: `job_configuration` 템플릿 + `variables` JSON 스키마; process 는 command/env/labels/name/stream_output/working_dir), `is_paused`, `concurrency_limit`(풀 전체 동시 실행 상한), `status` NOT_READY(워커 없음)/READY/PAUSED, `default_queue_id`.
- CLI: `ls | inspect | pause | resume | delete | set-concurrency-limit | clear-concurrency-limit | preview --hours | update --base-job-template`.
- 풀을 pause 하면 워커가 런을 집지 않아 런이 `Late` 로 남고 resume 하면 집힌다.

### 워크 큐
- 풀마다 `default` 큐(priority 1). `prefect work-queue create <q> --pool <p> --priority N --limit M`: 새 큐를 priority 1 로 만들면 default 가 2 로 밀린다(우선순위는 유일한 양의 정수, 1 이 최고). 배포가 없는 큐 이름을 쓰면 자동 생성(가장 낮은 우선순위).
- 큐 `concurrency_limit` 은 그 큐 안의 동시 실행 상한(풀 상한에도 종속). 큐 pause/resume 도 풀과 같은 효과.

### 워커
- `prefect worker start --pool <p> [--name] [--work-queue q …] [--limit N] [--prefetch-seconds] [--run-once] [--type t]`. 풀 타입에서 워커 타입을 추론하고, `--type` 을 주면 풀이 없을 때 만든다.
- 폴링 `PREFECT_WORKER_QUERY_SECONDS`(기본 10s, 테스트 1s), 하트비트 `PREFECT_WORKER_HEARTBEAT_SECONDS`(기본 30s), prefetch `PREFECT_WORKER_PREFETCH_SECONDS`(기본 10s). 하트비트 3번 놓치면 OFFLINE(기본 최대 90초), 풀은 NOT_READY 로 돌아간다. `/work_pools/<p>/workers/filter` 로 본다.
- process 워커는 런마다 서브프로세스를 띄운다. 런 전이는 serve 와 같이 Scheduled → Pending → Submitting → Running → Completed. `flow_run.infrastructure_pid` 에 pid(문자열) 가 남고 `work_pool_name`/`work_queue_name`/`worker_id` 가 기록된다.
- 서브프로세스를 밖에서 SIGKILL 하면 워커가 종료 코드를 보고 `Crashed`("Process exited with status code: -9 … SIGKILL") 로 만든다.

### 배포를 풀에 붙이기
- `flow.deploy(name, work_pool_name)` 은 **이미지나 원격 저장소(from_source) 가 없으면 거부**한다 (`ValueError: Either an image or remote storage location must be provided`) — process 풀이어도. 로컬 코드는 `flow.from_source(source=<디렉터리>, entrypoint="파일.py:함수").deploy(...)`: `pull_steps=[set_working_directory(source 디렉터리)]`, `entrypoint` 는 source 기준 상대 경로, `path` 는 None, 런의 cwd 는 그 디렉터리.
- `job_variables`(예: `{"env": {...}}`) 는 풀 템플릿의 변수를 배포 단위로 덮고, `run_deployment(job_variables=)` 가 런 단위로 또 덮는다. 런타임 `flow_run.job_variables` 는 **런에서 덮은 것만**(배포 값은 안 보인다).
- 워커가 띄운 프로세스에는 `PREFECT__FLOW_RUN_ID` 등 환경 변수가 들어간다.

### prefect.yaml + prefect deploy
- `prefect init --recipe local` 이 골격을 만든다(`pull: set_working_directory`). 구조: `name/prefect-version`, `build/push/pull` 스텝 목록, `deployments:[{name, entrypoint, parameters, tags, description, work_pool:{name, work_queue_name, job_variables}, schedules, concurrency_limit, …}]`.
- 템플릿: 스텝 출력 `{{ step-id.field }}`, 블록 `{{ prefect.blocks.<type>.<slug> }}`, 변수 `{{ prefect.variables.<name> }}`, 환경 변수 `{{ $VAR }}`. `definitions:` 아래 YAML 앵커(`&x`/`*x`/`<<: *x`) 로 재사용.
- `prefect --no-prompt deploy --prefect-file <경로> -n <이름> [-n …|--all]`. 풀은 미리 있어야 하고, 큐는 없으면 만들어진다. pull 스텝은 배포의 `pull_steps` 에 그대로 저장되고 워커가 런마다 실행한다. 없는 이름은 실패.

## 헷갈렸던 점 / 함정
- `prefect.yaml` 의 풀 이름은 고정이라 테스트가 같은 이름의 풀을 지우고 다시 만든다(배포가 남아 있으면 풀 삭제가 같이 지운다).
- 워커/풀 정리: 배포 삭제 → 풀 삭제 순. `/deployments/filter` 의 풀 조건은 `work_pools.name`(`deployments.work_pool_name` 은 422).
- `work-pool preview` 는 예정 런을 표로 보여 주지만 당장 예정 런이 없으면 비어 있다.

## 오해 → 실제
- **오해**: process 풀이면 `flow.deploy(name, work_pool_name)` 만으로 로컬 코드를 배포할 수 있다.
  **실제**: image 나 from_source 가 없으면 ValueError. `flow.from_source(로컬 경로, entrypoint).deploy()` 를 쓴다 (`test_deploy_without_source_and_with_from_source`).
- **오해**: 워커는 serve 와 달리 Submitting 상태 없이 Pending→Running 이고 `infrastructure_pid` 는 `host:pid`.
  **실제**: Submitting 도 거치고 pid 는 숫자 문자열만 (`test_deploy_without_source_and_with_from_source`).
- **오해**: 런타임 `flow_run.job_variables` 에 배포의 job_variables 가 보인다.
  **실제**: 런 생성 때 넘긴 것만 보이고 배포 값은 `{}` (`test_deploy_without_source_and_with_from_source`).
- **오해**: Crashed 메시지에 "exit code" 가 들어 있다.
  **실제**: "Process exited with status code: -9 … SIGKILL" (`test_killed_subprocess_is_marked_crashed`).

## 대응 테스트
- [tests/test_10_work_pools_workers.py](../tests/test_10_work_pools_workers.py), 플로우 [flows/10_work_pools.py](../flows/10_work_pools.py), YAML [deploy/10-work-pools/prefect.yaml](../deploy/10-work-pools/prefect.yaml)

## 참고
- Work pools: https://docs.prefect.io/v3/concepts/work-pools , https://docs.prefect.io/v3/how-to-guides/deployment_infra/manage-work-pools
- Workers: https://docs.prefect.io/v3/concepts/workers
- Job variables: https://docs.prefect.io/v3/how-to-guides/deployments/customize-job-variables
- prefect.yaml: https://docs.prefect.io/v3/how-to-guides/deployments/prefect-yaml , 코드 저장: https://docs.prefect.io/v3/how-to-guides/deployments/store-flow-code
- deploy via Python: https://docs.prefect.io/v3/how-to-guides/deployments/deploy-via-python
