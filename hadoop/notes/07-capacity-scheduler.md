# 07. Capacity Scheduler: 큐와 용량

**한 줄 요약**: 큐마다 **보장 용량(capacity)** 과 **상한(maximum-capacity)** 을 퍼센트로 주고, 상한까지는 남는 자원을 빌려 쓴다(탄력). adhoc 처럼 `maximum-capacity=capacity` 로 두면 클러스터가 비어 있어도 10% 만 쓴다. 그런데 상한을 올려도 한 유저는 **user-limit-factor** 에 다시 걸리므로 "큐 설정은 세 겹(capacity, maximum-capacity, user-limit-factor)" 으로 읽어야 한다.

## 핵심 개념

- 설정은 `capacity-scheduler.xml` 의 `yarn.scheduler.capacity.<큐 경로>.*`. 여기선 `root.queues=default,batch,adhoc`, capacity 60/30/10, maximum-capacity 100/100/10. 형제 큐의 capacity 합은 반드시 100 이어야 하고, 아니면 `refreshQueues` 가 `Illegal capacity` 로 거부돼 이전 설정이 유지된다.
- **`yarn rmadmin -refreshQueues`** 로 RM 재시작 없이 반영한다. 파일만 고치면 아무 일도 없다. 돌고 있는 앱에도 새 한도가 즉시 적용된다 (user-limit-factor 를 올리자 기다리던 컨테이너가 바로 할당됐다).
- 제출은 `-queue <이름>` (MapReduce 는 `mapreduce.job.queuename`). 앱의 `queue` 는 경로 `root.batch` 로 보고된다. 없는 큐는 분산 셸 클라이언트가 제출 전에 `Queue nope not present in scheduler configuration` 으로 거른다 (RM 까지 가면 `submitted by user … to unknown queue`).
- **DominantResourceCalculator** (`yarn.scheduler.capacity.resource-calculator`): 메모리와 vcore 중 **지배적인 비율**로 용량을 센다. adhoc 10% 의 실효 상한(`maxEffectiveCapacity`) 은 819MB, 3 vcores (32 의 10% 를 내림). AM(256MB/1 vcore) + 컨테이너 2 개 = 768MB/3 vcores 가 둘 다 10% 이하라 여기서 멈추고, 나머지 2 개는 `pendingMB` 로 기다린다. 큐의 `usedCapacity` 는 자기 capacity 기준(94%), `absoluteUsedCapacity` 는 클러스터 기준(9.4%).
- 같은 요청을 default(60%, 상한 100%) 에 내면 AM + 4 = 1280MB 가 다 할당된다 (`absoluteUsedCapacity` 15.6%, `usedCapacity` 26%).
- **user-limit-factor** (기본 1): 유저 하나가 쓸 수 있는 양 = `capacity × factor` (= adhoc 819MB). 상한을 50% 로 올려도 유저 한도는 그대로라 1280 이 아니라 **1024MB** (한도는 컨테이너 하나만큼 넘길 수 있다) 에서 멈춘다. factor 를 5 로 올려야 1280 이 된다. 큐를 여러 유저가 나눠 쓰라는 설계(`minimum-user-limit-percent` 와 짝) 라서, 한 유저에게 큐를 다 주려면 factor 를 올리거나 상한보다 큰 값으로 둔다.
- **큐 상태**: `state=STOPPED` 로 refresh 하면 새 제출은 `Queue root.adhoc is STOPPED` 로 거부되지만, 돌고 있는 앱이 있는 동안은 상태가 **DRAINING** 이고 앱이 다 끝나야 STOPPED 가 된다. 큐를 지우려면 먼저 STOPPED 로 비워야 한다.
- `maximum-am-resource-percent`(여기선 0.5): 큐 용량 중 AM 이 차지할 수 있는 비율. 작은 큐에서 기본값 0.1 이면 AM 하나도 못 띄울 수 있다 (`AMResourceLimit` 로 확인).

## 헷갈렸던 점 / 함정

- 노드매니저 vcore 를 4 로 두면 adhoc 10% 의 실효 vcore 가 0 이 되고(0.8 내림) DRC 가 vcore 를 지배 자원으로 잡아 "AM + 컨테이너 1 개, usedCapacity 200%" 같은 혼란스러운 숫자가 나온다. 메모리 4096MB 와 비율을 맞추려고 vcore 를 16 으로 올렸다 (메모리 256MB 당 1 vcore).
- 테스트가 실패해도 큐에 앱이 남으면 다음 테스트(STOPPED, 복원) 가 꼬인다. 앱은 `try/finally` 로 반드시 kill 하고, 모듈 종료 픽스처가 설정을 되돌린 뒤 REST 로 확인한다.
- RM 컨테이너의 XML 은 한 줄 `<property><name>…</name><value>…</value></property>` 형식이라 `sed` 로 바꾼다.

## 오해 → 실제
- **오해**: `maximum-capacity` 를 10 → 50 으로 올리면 같은 앱(AM + 4 컨테이너) 이 1280MB 를 다 받는다.
  **실제**: 1024MB 에서 멈춘다. `user-limit-factor=1` 이 유저당 819MB 로 막고 컨테이너 하나만큼만 넘긴다. factor 를 5 로 올리면 1280 (`test_refresh_queues_changes_limits_without_restart`).
- **오해**: `state=STOPPED` 로 refresh 하면 바로 STOPPED 다.
  **실제**: 앱이 돌고 있으면 DRAINING, 앱이 끝나야 STOPPED (`test_stopped_queue_rejects_new_submissions`).
- **오해**: 없는 큐에 제출하면 RM 이 `unknown queue` 로 거부한다.
  **실제**: 분산 셸 클라이언트가 먼저 `Queue nope not present in scheduler configuration` 으로 거른다 (`test_submit_to_a_queue_and_to_an_unknown_queue`).

## 대응 테스트
- [tests/test_07_capacity_scheduler.py](../tests/test_07_capacity_scheduler.py)

## 참고
- Capacity Scheduler: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html
- 스케줄러 REST (`/ws/v1/cluster/scheduler`): https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Scheduler_API
- `yarn rmadmin -refreshQueues`, `yarn queue -status`: https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/YarnCommands.html
