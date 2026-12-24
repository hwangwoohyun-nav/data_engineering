# 08. 자원 요청과 컨테이너 크기

**한 줄 요약**: 컨테이너 요청은 **최소 할당 단위(256MB) 로 올림**되고(1000 → 1024), 최대 할당(2048MB/4 vcores) 을 넘는 요청은 앱 종류에 따라 잘리거나(분산 셸) 잡이 스스로 죽거나(MapReduce) 제출이 거부된다(AM). 할당받은 메모리를 실제로 넘으면 NodeManager 가 죽이는데, 그 전제 조건(`memory.enforced=false`) 이 있다. 클러스터가 꽉 차기 전에 **큐의 유저 한도**가 먼저 걸린다.

## 핵심 개념

- **단위와 범위**: `yarn.scheduler.minimum-allocation-mb=256`, `maximum-allocation-mb=2048`, `maximum-allocation-vcores=4`(기본). 요청은 최소 단위의 배수로 올림된다 (100 → 256, 1000 → 1024). AM 도 컨테이너다: 분산 셸 AM 은 100MB 를 요청해 256 을 받는다.
- **vcore 도 자원이다** (DominantResourceCalculator). `-container_vcores 3` 짜리 2 개면 `allocatedVCores` = 1(AM) + 6. 큐 용량과 노드 자원은 메모리와 vcore 둘 다로 계산된다.
- **최대 할당 초과**: 세 가지 반응을 봤다.
  - 분산 셸 `-container_memory 3000 -container_vcores 9` → 오류 없이 **2048MB/4 vcores 로 잘려(normalize)** 성공.
  - MapReduce `mapreduce.map.memory.mb=3000` → MR AM 이 `The required MAP capability is more than the supported max container capability in the cluster. Killing the Job.` 로 **스스로 잡을 죽인다** (state FINISHED, finalStatus KILLED).
  - MapReduce `yarn.app.mapreduce.am.resource.mb=3000` → AM 컨테이너 자체가 너무 커서 RM 이 **제출 단계에서** `InvalidResourceRequestException … greater than maximum allowed allocation` 으로 거부.
- 잡에 준 메모리 설정은 JobHistory 의 잡 설정 REST(`/ws/v1/history/mapreduce/jobs/<id>/conf`) 에서 그대로 확인된다 (값은 JSON 숫자).
- **물리 메모리 초과 kill**: 256MB 컨테이너에서 600MB 를 잡으면 NM 의 ContainersMonitor(3 초 간격) 가 `Container [pid=…] is running … beyond the 'PHYSICAL' memory limit. Current usage: 615.6 MB of 256 MB physical memory used` 를 남기고 SIGTERM 으로 죽인다 (`Container killed on request. Exit code is 143`). 앱은 finalStatus FAILED. 사용량이 한도의 2 배를 넘으면 즉시, 아니면 "한 바퀴 이상 산 프로세스" 기준으로 판단한다.
- **클러스터가 차면 기다린다**: 256MB 컨테이너 40 개를 요청하면 동시에 도는 수는 먼저 **큐의 유저 한도**(default 60% × user-limit-factor 1 = 4915MB → 컨테이너 하나 넘겨 20 개) 에서 멈추고, factor 를 2 로 올리면 클러스터 한도 8192MB / 256MB = **32 개**(AM 포함) 가 된다. 나머지는 앞 컨테이너가 끝나야 들어가므로 전체 시간은 두 바퀴 이상이다. 스케줄러는 노드 heartbeat(1 초) 마다 배정하므로 꽉 차는 데도 십수 초가 걸린다.

## 헷갈렸던 점 / 함정

- **`yarn.nodemanager.resource.memory.enforced` 의 기본값 true 는 "cgroups 가 강제한다" 는 뜻**이라, cgroups 없는 DefaultContainerExecutor 에선 NM 모니터가 초과를 **측정만 하고 죽이지 않는다** (DEBUG 로 `615.3 MB of 256 MB physical memory used` 가 찍히는데도 컨테이너가 30 초 다 살았다). `hadoop.env` 에 `memory.enforced=false` 를 넣어야 모니터가 죽인다. `pmem-check-enabled=true` 만 보고 "켜져 있다" 고 믿으면 안 된다.
- `hadoop jar <examples> pi -D k=v 1 1` 처럼 `-D` 는 **프로그램 이름 뒤**에 온다 (앞에 두면 `Unknown program '-D'`).
- 분산 셸 `-shell_command` 에 따옴표가 섞인 명령을 넘기면 셸을 두 번 거치며 깨진다. 스크립트 파일을 `-shell_script` 로 넘기면 HDFS 를 거쳐 컨테이너에 배포된다 (`ExecScript.sh`).
- `yarn daemonlog -setlevel nodemanager1:8042 <클래스> DEBUG` 로 재시작 없이 데몬 로그 레벨을 바꿀 수 있다. 모니터의 측정값은 `audit` 로거의 DEBUG 에 나온다.

## 오해 → 실제
- **오해**: 최대 할당을 넘는 분산 셸 요청은 클라이언트가 경고와 함께 잘라 보낸다.
  **실제**: 경고 없이 RM/AM 쪽에서 최대값으로 정규화돼 성공한다 (`test_vcores_are_a_resource_too`).
- **오해**: MapReduce 맵 메모리 3000 은 RM 의 `InvalidResourceRequestException` 으로 FAILED 가 된다.
  **실제**: MR AM 이 먼저 알아채고 잡을 KILLED 로 끝낸다. RM 예외는 AM 컨테이너 크기가 넘을 때 제출 단계에서만 본다 (`test_mapreduce_request_above_maximum_allocation_is_rejected`).
- **오해**: `pmem-check-enabled=true` 면 초과 컨테이너가 바로 죽는다 (종료 코드 -104).
  **실제**: `memory.enforced` 기본값 때문에 안 죽었고, false 로 바꾼 뒤엔 SIGTERM 143 으로 죽는다 (`test_container_exceeding_physical_memory_is_killed`).
- **오해**: 256MB 컨테이너 40 개를 요청하면 클러스터 한도 32 개까지 동시에 돈다.
  **실제**: 유저 한도 때문에 20 개에서 멈추고, user-limit-factor 를 올려야 32 (`test_when_the_cluster_is_full_containers_wait`).

## 대응 테스트
- [tests/test_08_resource_requests.py](../tests/test_08_resource_requests.py) (약 4 분)

## 참고
- yarn-default.xml (`minimum/maximum-allocation-*`, `pmem-check-enabled`, `resource.memory.enforced`, `container-monitor.interval-ms`): https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-common/yarn-default.xml
- NodeManager 메모리/cgroups: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/NodeManagerCgroups.html
- MapReduce 메모리 설정(`mapreduce.map.memory.mb`, `yarn.app.mapreduce.am.resource.mb`): https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/mapred-default.xml
- JobHistory REST: https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-hs/HistoryServerRest.html
