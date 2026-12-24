# 06. YARN 구조: ResourceManager, NodeManager, ApplicationMaster, 컨테이너

**한 줄 요약**: YARN 은 "클러스터 자원을 컨테이너(메모리+vcore 묶음) 로 나눠 주는 OS" 다. 앱마다 **ApplicationMaster(AM)** 라는 첫 컨테이너가 떠서 RM 에게 추가 컨테이너를 요청하고, 실제 일은 NodeManager 가 띄운 컨테이너에서 돈다. 셸 명령 하나를 컨테이너 2 개에서 돌리면 컨테이너는 **3 개** (AM + 2) 다.

## 핵심 개념

| 구성 요소 | 하는 일 | 확인한 방법 |
|---|---|---|
| ResourceManager | 앱 제출 받기, 큐/스케줄링, AM 띄우기, 노드 관리 | REST `/ws/v1/cluster/{nodes,apps,metrics}`, `yarn node -list`, `yarn application -list/-kill` |
| NodeManager | 노드 자원(4096MB/4 vcores) 보고, 컨테이너 실행·감시, 로그 집계 | NM REST `:8042/ws/v1/node/{info,containers}` (컨테이너 IP 로 직접) |
| ApplicationMaster | 앱마다 하나. 컨테이너를 요청하고 결과를 모아 RM 에 최종 상태 보고 | app attempt 의 `containerId` 가 `…_000001`, `amHostHttpAddress` |
| 컨테이너 | NM 이 `launch_container.sh` 로 띄우는 프로세스 + 자원 한도 | `yarn logs` 의 `Container: container_<app>_<attempt>_<n> on <nm>` |

- **분산 셸** (`hadoop-yarn-applications-distributedshell`) 은 "컨테이너에서 셸 명령을 돌리는" 가장 작은 YARN 앱이다. `yarn jar <jar> -jar <jar> -shell_command hostname -num_containers 2 -container_memory 256`. 작업 컨테이너의 stdout 에 노드매니저 hostname 이 찍힌다 → 명령은 제출한 곳이 아니라 **노드매니저에서** 돈다.
- **앱 상태 전이**: `NEW → NEW_SAVING → SUBMITTED → ACCEPTED → RUNNING → FINISHED/FAILED/KILLED`. REST 를 0.2 초마다 봐도 `ACCEPTED`(큐에 들어가 AM 컨테이너 기다림) → `RUNNING`(AM 이 RM 에 등록) → `FINISHED` 만 잡힌다. 앞 단계는 밀리초다.
- **`state` 와 `finalStatus` 는 다르다.** `state` 는 YARN 이 보는 생애주기, `finalStatus` 는 AM 이 보고한 결과다. 명령이 `exit 3` 으로 끝나면 `state=FINISHED, finalStatus=FAILED` 이고 `diagnostics` 에 `desired = 1, completed = 1, allocated = 1, failed = 1 … Exit code: 3` 이 남는다. `-kill` 하면 둘 다 `KILLED`, diagnostics 는 `was killed by user hadoop at <ip>`.
- **로그 집계** (`yarn.log-aggregation-enable=true`): 컨테이너가 끝나면 NM 이 로컬 로그를 HDFS `yarn.nodemanager.remote-app-log-dir`(`/tmp/yarn-logs/<유저>/bucket-logs-tfile/<버킷>/<appid>/<nm>`) 로 **노드매니저마다 파일 하나로** 올린다. `yarn logs -applicationId <id> [-log_files stdout]` 가 그걸 읽어 컨테이너별로 보여준다. 컨테이너마다 `stdout`, `stderr`, `prelaunch.out/err`, `launch_container.sh`, `directory.info` 가 있고, AM 은 `AppMaster.stdout/stderr` 다.
- 앱의 자원 사용은 `memorySeconds`/`vcoreSeconds` 로 누적된다 (과금/큐 공정성의 단위). 돌고 있는 동안 `runningContainers` 와 NM 의 `/containers` 에 `RUNNING` 컨테이너가 보인다.
- `yarn application -kill` 은 RM 이 AM 과 컨테이너를 모두 죽이고, 폴링하던 클라이언트도 실패로 끝난다.

## 헷갈렸던 점 / 함정

- `yarn logs` 는 로그 파일마다 `Container: … on …` 머리글을 반복한다. 컨테이너 수는 **집합**으로 센다. 또 노드매니저마다 따로 올리므로 어떤 NM 의 로그는 먼저, 다른 NM 은 몇 초 뒤에 보인다. 기다릴 땐 "컨테이너 N 개가 보일 때까지".
- `-log_files stdout` 으로 거르면 AM 은 빠진다 (파일 이름이 `AppMaster.stdout`).
- 작업 컨테이너 2 개가 같은 노드매니저에 몰릴 수 있다 (자원이 남으면 한 노드에 배치). 분산을 가정하지 않는다.
- `yarn node -list` 출력에는 RM 연결 INFO 로그가 섞인다. 공백을 지우고 비교하면 `Total Nodes:2` 도 깨지니 그대로 찾는다.

## 오해 → 실제
- **오해**: `yarn logs` 출력에서 `Container:` 줄을 세면 컨테이너 수(3) 가 나온다.
  **실제**: 로그 파일마다 반복돼 6 줄, 게다가 처음엔 한 NM 의 로그만 올라와 컨테이너 1 개만 보였다. 집합으로 세고 3 개까지 기다려야 한다 (`test_distributed_shell_runs_command_in_containers_on_nodemanagers`).
- **오해**: kill 의 diagnostics 는 `Application killed by user` 다.
  **실제**: `Application <id> was killed by user hadoop at 10.77.0.10` (`test_kill_a_running_application`).

## 대응 테스트
- [tests/test_06_yarn_architecture.py](../tests/test_06_yarn_architecture.py)

## 참고
- YARN 아키텍처: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YARN.html
- RM REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html , NM REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/NodeManagerRest.html
- YARN 명령(`yarn application`, `yarn logs`, `yarn node`): https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YarnCommands.html
- 분산 셸: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/WritingYarnApplications.html
