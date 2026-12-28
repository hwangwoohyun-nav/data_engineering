# 14. Docker / Kubernetes 워크 풀

**한 줄 요약**: 코드를 이미지에 굽고(`flow.deploy(image=…)`) Docker/Kubernetes 타입 워크 풀을 만들면, 로컬 워커가 flow run 마다 **컨테이너/Job** 을 만들어 `prefect flow-run execute` 를 돌린다. 워커가 컨테이너에 API 주소·flow run id 를 환경 변수로 넘기고 종료 코드로 Crashed 를 판단한다.

## 핵심 개념

### 이미지 굽기 (`prefect-docker`)
- `flow.deploy(name, work_pool_name, image=DockerImage(name, tag, context=…, dockerfile="auto"), push=False)`: `context` 에 임시 Dockerfile 을 만들어 빌드하고 지운다. 생성 내용: `FROM prefecthq/prefect:3.9.9-python3.12`(설치된 버전·파이썬에 맞춤) → (`requirements.txt` 가 있으면 `uv pip install`) → `COPY . /opt/prefect/<컨텍스트 디렉터리 이름>/` → `WORKDIR` 그 디렉터리 → `LABEL io.prefect.version`. `.dockerignore` 로 복사 범위를 줄인다(여기선 `flows/` 만).
- 배포의 `entrypoint` 는 deploy 를 실행한 cwd 기준 상대 경로(`flows/14_….py:where_am_i`), `path "."`, `pull_steps []`, `job_variables.image` 에 이미지. 컨테이너의 WORKDIR 에서 같은 상대 경로로 찾는다.
- 플로우는 **파일에서 import 된 모듈** 이어야 한다(`sys.modules` 에 없으면 `Flows defined interactively cannot be deployed`). `build=False` 면 이미 있는 이미지를 쓴다. `push=False` 면 레지스트리에 올리지 않는다(로컬 docker / `kind load docker-image` 로 노드에 넣는다).
- `prefect flow-run execute` 는 임시 작업 디렉터리(`/tmp/prefect-flow-run-*`) 를 만들어 거기서 엔진을 돌린다. pull step 이 없으니 cwd 가 코드 디렉터리가 아니다.

### Docker 워크 풀 (`prefect work-pool create --type docker`, 워커는 로컬 docker 소켓)
- job variables: `image, image_pull_policy, env, labels, name, command, network_mode, networks, volumes, mem_limit, memswap_limit, privileged, auto_remove(기본 False), stream_output, registry_credentials, container_wait_timeout, container_create_kwargs`.
- 컨테이너 이름 = flow run 이름, 라벨 `io.prefect.flow-run-id`, `io.prefect.version` + 내 `labels`. `infrastructure_pid` = `<docker base_url>:<container id>` (예 `http+docker://localhost:<id>`).
- 환경 변수: 워커 설정(`PREFECT_API_URL`, `PREFECT_LOCAL_STORAGE_PATH` 등) + `PREFECT__FLOW_RUN_ID` + 내 `env`(내 것이 우선). **bridge 모드면 `PREFECT_API_URL` 의 `127.0.0.1`/`localhost` 를 `host.docker.internal` 로 바꾸고 `extra_hosts host.docker.internal:host-gateway` 를 넣는다**(서버가 127.0.0.1 에만 바인딩되어 있으면 못 붙는다). `network_mode: host` 면 그대로.
- 컨테이너 stdout 이 워커 로그로 스트리밍되고, 런 로그는 컨테이너가 API 로 직접 보낸다. 종료 코드 ≠ 0 → 워커가 Crashed 로 보고(137 = OOM/kill: "Process was killed, likely due to an out-of-memory (OOM) condition"). `mem_limit` 초과 → OOMKilled 137.
- 취소: Cancelling → 컨테이너 안 런이 "Flow run was cancelled" 로 끝나고 워커 `cancellation_manager` 가 Cancelled 확정.

### Kubernetes 워크 풀 (`--type kubernetes`, 워커는 kubeconfig 또는 `cluster_config` 블록)
- job variables: `namespace, image, image_pull_policy, env, labels, annotations, command, service_account_name, cpu/memory request/limit, finished_job_ttl, backoff_limit(0), job_watch_timeout_seconds, pod_watch_timeout_seconds, cluster_config, registry_credentials, stream_output`.
- flow run 마다 **Job**(이름 = flow run 이름 + 접미사, 라벨 `prefect.io/flow-run-id`, `prefect.io/flow-run-name`, `prefect.io/version`, `app.kubernetes.io/name`) 을 만든다. 컨테이너 args `["prefect","flow-run","execute"]`, env 에 `PREFECT__FLOW_RUN_ID`, `PREFECT_API_URL`, `PREFECT_FLOW_RUN_EXECUTE_SIGTERM_BEHAVIOR=reschedule`(backoff_limit 0 일 때 워커가 넣음: 파드가 SIGTERM 을 받으면 AwaitingRetry 로 재스케줄). `infrastructure_pid` = `<namespace>:<job 이름>`.
- 런이 Completed 가 된 뒤에도 파드는 잠시 더 살다 끝난다(Job `succeeded` 는 `wait_for`). `finished_job_ttl` 로 Job 자동 정리.
- 취소: 파드 안 런이 스스로 끝나(exit 0) Job 은 **Complete 로 남고** Cancelled 가 된다(워커가 Job 을 지우지 않는다).
- `memory_limit` 초과 → exit 137(kind/cgroup v2 는 reason 이 `Error` 로도 보인다) → `backoffLimit 0` 이라 Job `Failed/BackoffLimitExceeded` → 워커가 Crashed("No active or succeeded pods found for any job").
- 파드가 API 에 닿아야 한다: 여기선 클러스터 안에 Prefect 서버를 띄우고(`manifests/14-docker-kubernetes/prefect-server.yaml`) job `env.PREFECT_API_URL` 을 `http://prefect-server.<ns>.svc:4200/api` 로 덮었다. 호스트의 워커/테스트는 `kubectl port-forward` 로 같은 서버에 붙는다 (port-forward 는 "lost connection to pod" 로 죽을 수 있어 테스트가 되살린다).

## 헷갈렸던 점 / 함정
- **결과(persist_result) 파일은 컨테이너/파드 안 로컬 스토리지에 남는다**. 호스트에서 `State.result()` 하면 `Path … does not exist`. 공유 스토리지(볼륨/S3 블록) 를 쓰거나, 여기처럼 아티팩트로 남긴다.
- `runtime.flow_run.job_variables` 는 런 수준 override 만 보여 준다(배포의 job_variables 는 `{}`) — 10장과 같다.
- 빌드 컨텍스트를 프로젝트 루트로 주면 `.venv` 까지 복사된다 → `.dockerignore`.
- 서버를 0.0.0.0 에 바인딩하지 않으면 bridge 컨테이너/파드는 호스트 서버에 못 붙는다. 이 장은 host 네트워크(도커) 와 클러스터 안 서버(k8s) 로 피했다.

## 오해 → 실제
- **오해**: 컨테이너 cwd 는 이미지 WORKDIR(`/opt/prefect/prefect`).
  **실제**: `prefect flow-run execute` 가 만든 `/tmp/prefect-flow-run-*` (`test_docker_worker_runs_flow_in_container`).
- **오해**: Kubernetes `infrastructure_pid` 는 `<cluster uid>:<ns>:<job>`.
  **실제**: `<ns>:<job>` (`test_kubernetes_worker_runs_flow_as_job`).
- **오해**: 취소하면 워커가 Job 을 지운다.
  **실제**: 런 프로세스가 스스로 끝나고 Job 은 Complete 로 남는다 (`test_kubernetes_cancel_and_memory_limit`).
- **오해**: OOM 파드의 reason 은 항상 `OOMKilled`.
  **실제**: kind 에선 `Error`(exit 137) 로 보고됐다 (`test_kubernetes_cancel_and_memory_limit`).

## 대응 테스트
- [tests/test_14_docker_kubernetes.py](../tests/test_14_docker_kubernetes.py) (docker 없으면 전체 skip, kind 없으면 k8s 부분 skip), 플로우 [flows/14_docker_kubernetes.py](../flows/14_docker_kubernetes.py), 매니페스트 [manifests/14-docker-kubernetes/prefect-server.yaml](../manifests/14-docker-kubernetes/prefect-server.yaml)

## 참고
- Docker: https://docs.prefect.io/v3/how-to-guides/deployment_infra/docker
- Kubernetes: https://docs.prefect.io/v3/how-to-guides/deployment_infra/kubernetes
- 워크 풀/워커: https://docs.prefect.io/v3/concepts/work-pools , https://docs.prefect.io/v3/concepts/workers
