# 10. 메모리, spill, 리소스 그룹

**한 줄 요약**: 쿼리는 노드당 메모리(`query_max_memory_per_node`), 실행 시간, CPU 시간 한도를 넘는 순간 죽는다. spill 은 정렬/집계의 일부를 디스크로 내려 보내지만 spill 못 하는 부분(PagesIndex) 은 여전히 메모리를 쓰므로 만능이 아니다. 리소스 그룹은 코디네이터가 쿼리를 **큐에 세우거나(QUEUED) 거절(QUERY_QUEUE_FULL)** 하는 장치이고, 큐에 있는 쿼리는 `system.runtime.queries` 에 안 보인다.

## 핵심 개념
- **메모리 풀**: 각 노드의 JVM(-Xmx3G) 에서 headroom 등을 뺀 general pool 약 1.1GB (`jmx.current."com.facebook.presto.memory:type=MemoryPool,name=general"` 의 `maxbytes`). 클러스터 풀(`ClusterMemoryPool`) 의 `nodes` 는 1 — coordinator 는 `node-scheduler.include-coordinator=false` 라 빠진다.
- **쿼리 한도** (config 기본값 → 세션 속성으로 더 줄일 수만 있다): `query.max-memory-per-node`(512MB, 세션 `query_max_memory_per_node`), `query.max-total-memory-per-node`(1GB), `query.max-memory`(클러스터 합). 넘으면 `EXCEEDED_LOCAL_MEMORY_LIMIT: Query exceeded per-node user memory limit of 64MB [Allocated: …, Delta: … (HashAggregationOperator), Top Consumers: {…}]` — `verbose_exceeded_memory_limit_errors_enabled`(기본 true) 덕에 어떤 연산자가 먹었는지 보인다.
- **시간/CPU 한도**: `query_max_execution_time`(기본 100일) → `EXCEEDED_TIME_LIMIT`, `query_max_cpu_time`(기본 10억 일) → `EXCEEDED_CPU_LIMIT`. `query_max_run_time` 은 큐 대기 시간까지 포함한다.
- **spill 설정**: `experimental.spiller-spill-path` 가 없으면 세션 `spill_enabled=true` 자체가 거부된다(`no spill paths configured`). 켜도 spill 은 **메모리 풀이 `experimental.memory-revoking-threshold`(기본 0.9) 를 넘을 때** 만 시작된다. 이 실습은 0.3 으로 낮췄고 `experimental.query-limit-spill-enabled=true` 도 줬다.
- **spill 의 효과와 한계** (sf2 lineitem 6M→12M 행 `row_number() OVER (ORDER BY comment)`):
  | | spill off | spill on |
  |---|---|---|
  | 결과 | 0.9초 만에 `EXCEEDED_LOCAL_MEMORY_LIMIT` (512MB, `PagesToPagesIndexes`) | 22초 뒤 같은 오류 (`SpillablePagesToPagesIndexes` 220MB + `PagesToPagesIndexes` 289MB) |
  | `spilledDataSize` | 0B | 211MB |
  정렬된 run 은 디스크로 나갔지만(spilledDataSize) 최종 병합/PagesIndex 가 다시 user 메모리를 요구해 한도를 넘었다. sf1(261MB 피크) 은 풀 임계(약 350MB) 에 못 미쳐 spill 없이 끝난다 (`spilledDataSize = 0B`).
- **리소스 그룹** (`etc/resource-groups.properties` + `resource-groups.json`, coordinator 만, 바꾸면 재시작): 트리 구조 `global` → `queue`(hardConcurrencyLimit 1, maxQueued 2) / `adhoc`. selector 는 위에서부터 첫 매치 — `source = learn-queue` 면 `global.queue`, 나머지는 `global.adhoc`. 소스는 클라이언트의 `X-Presto-Source` 헤더(`prestodb.dbapi.connect(source=...)`, 기본 `presto-python-client`).
- **큐 동작**: 같은 그룹에 4개를 넣으면 1 RUNNING + 2 QUEUED, 4번째는 즉시 `QUERY_QUEUE_FULL: Too many queued queries for "global.queue"`. 앞 쿼리가 끝나면 큐 순서대로 실행된다.
- **관찰 창구**: REST `/v1/queryState`(QUEUED 포함), `/v1/query`, `/v1/resourceGroupState/global/queue`(경로는 `/` 로 구분, `.` 은 404; `state: FULL`, `numQueuedQueries`). SQL `system.runtime.queries` 는 **큐 상태의 쿼리를 안 보여준다** (RUNNING 만). 열 `resource_group_id` 는 `[ "global", "adhoc" ]` 문자열.

## 헷갈렸던 점 / 함정
- 메모리 초과 에러는 "user" 와 "total" 두 종류다. spill 을 켜면 집계가 system 메모리 대신 user + revocable 메모리로 잡히고 에러 문구도 `per-node user memory limit` 으로 바뀐다.
- `ORDER BY` 하나짜리 윈도우는 파티션이 없어 단일 태스크(`taskId 0.0.0`) 로 돈다. spill 경로를 coordinator 에도 줘야 하는 이유.
- `/v1/resourceGroupState/global` 은 첫 쿼리가 그룹을 만들기 전엔 404 다 (그룹은 지연 생성).
- `query_max_output_positions=10` 을 줘도 25행이 그대로 나왔다 (검사가 주기적이라 짧은 쿼리에는 안 걸린다). 노트엔 시간/CPU 한도만 적었다.

## 오해 → 실제
- **오해**: spill 을 켜면 메모리 한도를 넘는 정렬도 끝까지 간다.
  **실제**: 211MB 를 spill 하고도 같은 한도 오류로 죽었다. spill 안 되는 부분(PagesIndex 병합) 이 남는다 (`test_spill_writes_to_disk_but_cannot_save_everything`).
- **오해**: 큐에 선 쿼리는 `system.runtime.queries` 에 `QUEUED` 로 보인다.
  **실제**: 안 보인다. `/v1/queryState` REST 로 봐야 한다 (`test_resource_group_queues_and_rejects`).
- **오해**: spill 은 세션 속성만 켜면 된다.
  **실제**: spill 경로 config 가 먼저 있어야 하고, 풀 사용량이 임계를 넘어야 시작된다. 기본 0.9 는 1GB 쿼리 한도보다 커서 한도 초과가 먼저 온다 (설정 과정에서 확인, 테스트는 0.3 설정 기준).
- 맞은 예측: 노드당 한도 초과 오류와 Top Consumers, 시간/CPU 한도 오류 이름, 큐 1+2 와 4번째 거절.

## 대응 테스트
- [tests/test_10_memory_spill_resource_groups.py](../tests/test_10_memory_spill_resource_groups.py)

## 참고
- Spill to Disk: https://prestodb.io/docs/current/admin/spill.html
- 튜닝 속성(spill/메모리): https://prestodb.io/docs/current/admin/properties.html#spilling-properties , https://prestodb.io/docs/current/admin/properties.html#memory-management-properties
- 리소스 그룹: https://prestodb.io/docs/current/admin/resource-groups.html
- 세션 속성: https://prestodb.io/docs/current/admin/properties-session.html
