# 10. 메모리와 리소스 그룹

**한 줄 요약**: 쿼리 메모리 한도는 **노드당**(`query.max-memory-per-node`, 여기선 512MB) 과 클러스터 합계(`query.max-memory`) 둘이고, 넘으면 `EXCEEDED_LOCAL_MEMORY_LIMIT` 로 죽으며 어떤 연산자가 먹었는지 알려준다. spill 은 "한도 넘기 직전" 이 아니라 **노드 메모리 풀 점유율**(`memory-revoking-threshold`) 로 시작되고, **spill 할 수 있는 연산자**(final aggregation, 정렬, 윈도우)가 먹고 있을 때만 살린다. 리소스 그룹은 동시 실행 수와 대기열을 제한한다.

## 핵심 개념
- **한도와 오류**(`test_per_node_memory_limit_and_time_limit`): sf3 lineitem 의 comment(1,800 만 고유값) GROUP BY 는 512MB 를 넘겨 `EXCEEDED_LOCAL_MEMORY_LIMIT` 이고, 메시지에 `Top Consumers: {HashAggregationOperator=411MB, TableScanOperator-ConnectorPageSource=54MB, ...}` 가 있다. `query_max_execution_time = '1s'` 는 `EXCEEDED_TIME_LIMIT`.
- **spill 이 되는 조건**(`test_spill_needs_a_spillable_operator`):
  1. 서버 설정 `spill-enabled=true` + `spiller-spill-path` (세션 `spill_enabled` 만으로는 안 된다).
  2. 풀 점유율이 `memory-revoking-threshold`(기본 0.9) 를 넘어야 revoke 가 시작된다. 풀이 2.4GB 라 쿼리 한도 512MB 보다 훨씬 커서 기본값으론 한도에 먼저 걸린다. 실습에선 0.1 로 낮췄다.
  3. **메모리를 먹는 연산자가 spill 을 지원해야** 한다. 기본 플랜은 스캔 단계의 partial aggregation(48 split × 드라이버 하나씩 각자 해시 테이블, adaptive 판단 전 10 만 행씩) 이 ~470MB 를 먹는데 partial aggregation 은 spill 하지 않는다. 그래서 spill 을 켜도 똑같이 죽는다. `prefer_partial_aggregation = false` 로 final aggregation 만 남기면 revocable 메모리로 잡고(`peakRevocableMemoryReservation > 0`) 594MB 를 디스크에 쓰며(`spilledDataSize`, JMX `trino.spiller:name=spillerstats` 의 `totalspilledbytes` 가 워커에서 그만큼 는다) 성공한다. 같은 플랜도 `spill_enabled=false` 면 죽는다.
- **조인 build 는 spill 하지 않았다**(`test_join_build_side_does_not_spill_by_default`): sf10 orders 를 build 로 하는 조인은 spill 을 켜도 `HashBuilderOperator=511MB` 로 죽는다 (484 기본 설정 기준).
- **메모리 풀은 노드마다**(`test_memory_pool_is_per_node`): `jmx.current."trino.memory:type=memorypool,name=general"` 에 coordinator/worker 각각 같은 크기(힙의 일부, 여기선 2.25GiB) 로 보인다. coordinator 는 작업을 안 받아도 풀은 갖는다.
- **리소스 그룹**(`test_resource_group_queue_and_rejection`): `etc/coordinator/resource-groups.json` 의 `global.limited`(hardConcurrencyLimit 1, maxQueued 3) 에 `source =~ learn-limited.*` 선택자. 5 개를 동시에 보내면 1 RUNNING + 3 QUEUED, 5 번째는 즉시 `QUERY_QUEUE_FULL`("Too many queued queries for "global.limited""). `system.runtime.queries.resource_group_id` 가 `['global','limited']`, 기본은 `['global','adhoc']`. QUEUED 상태도 `kill_query` 로 죽일 수 있다(`ADMINISTRATIVELY_KILLED`).

## 헷갈렸던 점 / 함정
- `query_max_memory`(클러스터 합) 를 세션에서 50MB 로 줄여도 노드당 한도가 먼저 걸렸다. 합계 검사는 coordinator 가 주기적으로 하고 노드당 검사는 할당 즉시 한다.
- spill 설정 세 가지(서버 켜기, revoking 임계값, 연산자 종류) 중 하나만 빠져도 "켰는데 왜 안 되지" 가 된다. 확인은 `/v1/query/{id}` 의 `peakRevocableMemoryReservation`/`spilledDataSize`.
- 48 코어 노드에서 tpch 커넥터는 노드당 48 split 을 내므로 스캔 단계 연산자는 48 개가 동시에 산다. "작은" partial aggregation 도 ×48 이면 수백 MB 다.
- 리소스 그룹 REST(`/v1/resourceGroupState/...`) 는 404 였다. `system.runtime.queries` 로 본다.

## 오해 → 실제
- **오해**: 세션 `spill_enabled = true` 만 주면 메모리 한도에 걸릴 때 디스크로 넘어간다.
  **실제**: 서버 설정·revoking 임계값·연산자 종류가 모두 맞아야 한다. 기본 플랜은 partial aggregation 이 먹어서 spill 을 켜도 죽는다. (`test_spill_needs_a_spillable_operator`)
- **오해**: `query_max_memory = '50MB'` 면 `EXCEEDED_GLOBAL_MEMORY_LIMIT` 가 난다.
  **실제**: 노드당 한도(즉시 검사)가 먼저 걸린다. 노트에만 적고 테스트엔 넣지 않았다.
- **예측 (맞음)**: 노드당 한도 초과 오류와 Top Consumers, 리소스 그룹 1/3/1, QUEUED kill 가능, 조인 build 가 Top Consumer.

## 대응 테스트
- [tests/test_10_memory_resource_groups.py](../tests/test_10_memory_resource_groups.py)

## 참고
- 메모리 설정: https://trino.io/docs/current/admin/properties-resource-management.html
- spill: https://trino.io/docs/current/admin/spill.html, https://trino.io/docs/current/admin/properties-spilling.html
- 리소스 그룹: https://trino.io/docs/current/admin/resource-groups.html
- 세션 속성: https://trino.io/docs/current/admin/session-properties.html
