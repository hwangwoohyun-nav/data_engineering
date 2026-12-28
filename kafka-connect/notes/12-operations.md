# 12. 운영: 다중 워커, 리밸런스, 메트릭, 로그 레벨

**한 줄 요약**: 같은 `group.id` 의 워커들은 하나의 Connect 클러스터다. 태스크는 워커들에 분배되고(`status.tasks[].worker_id`), 어느 워커의 REST 에 물어도 같은 답이 온다. 워커가 죽으면 `scheduled.rebalance.max.delay.ms`(기본 **5분**, 이 스택 10초) 뒤에 그 태스크가 남은 워커로 옮겨 가고 오프셋/슬롯을 이어받는다. 관측은 JMX: Connect 의 `connect-worker-metrics`/`source-task-metrics` 와 Debezium 의 `debezium.postgres:type=connector-metrics,context=streaming|snapshot,server=<prefix>`(`MilliSecondsBehindSource`, `QueueRemainingCapacity`, `Connected`…) 를 Jolokia 로 읽는다. 메트릭은 **태스크를 도는 워커의 JVM** 에만 있다. 로그 레벨은 `PUT /admin/loggers/<logger>?scope=cluster` 로 재시작 없이 바꾼다.

## 핵심 개념

### 워커 클러스터와 분배
- 두 워커(`connect` :18083, `connect-2` :18084, `--profile scale`) 는 같은 `GROUP_ID=learn-connect` 와 같은 내부 토픽 3개를 쓴다. `GET /` 의 `kafka_cluster_id` 가 같다.
- 커넥터 4개(각 태스크 1) 를 만들면 `worker_id`(`<컨테이너 IP>:8083`, REST advertised 주소) 가 두 워커에 나뉜다. 리더(`connect-worker-rebalance-metrics.leader-name` = 리더 REST URL) 가 배정을 결정하고, 비리더 워커의 쓰기 요청은 리더로 포워딩된다. 상태는 status 토픽을 통해 공유되어 어느 워커에 물어도 같다.
- 프로토콜 `connect.protocol=sessioned`(기본; incremental cooperative + 세션 키). 워커별 `task-count`/`connector-count` 메트릭.

### 워커 장애와 리밸런스
- `docker stop connect-2` → 리더가 그 워커의 태스크를 바로 옮기지 않고 **`scheduled.rebalance.max.delay.ms` 동안 기다린다**(워커가 금방 돌아오면 재배치 비용을 아끼려고). 기본 300000ms = 5분! 이 스택은 10초라 1분 안에 4개가 모두 worker 1 로 갔다. 옮겨 간 커넥터는 오프셋 토픽과 PG 슬롯을 그대로 이어받아 다음 INSERT 를 스트리밍했다.
- 워커가 돌아오면 리밸런스가 다시 일어나 일부 태스크가 넘어간다(revocation → 재배정). 이때 그 태스크는 재시작된다(짧은 중단, 중복 가능).
- 운영: 기본 5분이 "워커 한 대 죽었는데 5분간 CDC 가 멈춤" 의 원인이다. 롤링 재시작이 빠르면 길게, 장애 복구가 중요하면 짧게.

### Connect 메트릭 (Jolokia `:18778`/`:18779`)
| MBean | 주요 속성 |
|---|---|
| `kafka.connect:type=connect-worker-metrics` | `connector-count`, `task-count`, `connector-startup-failure-total`, `task-startup-failure-total` |
| `kafka.connect:type=connect-worker-rebalance-metrics` | `completed-rebalances-total`, `rebalance-avg-time-ms`, `leader-name`, `epoch`, `connect-protocol=SESSIONED` |
| `kafka.connect:type=connector-metrics,connector=<n>` | `status=running`, `connector-class`, `connector-type` |
| `kafka.connect:type=connector-task-metrics,connector=<n>,task=0` | `status`, `batch-size-avg`, `offset-commit-success-percentage` |
| `kafka.connect:type=source-task-metrics,connector=<n>,task=0` | `source-record-poll-total`(커넥터가 넘긴 수), `source-record-write-total`(SMT 뒤 Kafka 에 쓴 수), `source-record-active-count`(커밋 대기) , `poll-batch-avg-time-ms` |
| `kafka.connect:type=sink-task-metrics,...` | `sink-record-read-total`, `sink-record-send-total`, `put-batch-avg-time-ms`, `partition-count` |

### Debezium 메트릭
- `debezium.postgres:type=connector-metrics,context=streaming,server=<topic.prefix>`: `Connected`, `MilliSecondsBehindSource`(원천 커밋 시각 − 처리 시각; **지연의 핵심 지표**), `MilliSecondsSinceLastEvent`, `TotalNumberOfEventsSeen`, `NumberOfCommittedTransactions`, `LastEvent`, `CapturedTables`, `QueueTotalCapacity`(=`max.queue.size` 8192)/`QueueRemainingCapacity`(0 에 가까우면 Kafka 쓰기가 병목), `CurrentQueueSizeInBytes`, `LastTransactionId`.
- `context=snapshot`: `SnapshotRunning/Paused/Completed/Aborted`, `TotalTableCount`, `RemainingTableCount`, `RowsScanned`, `ChunkId/From/To`(증분 스냅샷). **메트릭은 태스크 인스턴스의 것**: 오프셋이 있어 스냅샷을 건너뛴 인스턴스(재시작/이동 뒤) 는 `SnapshotCompleted=false, TotalTableCount=0, CapturedTables=[]` 다. 태스크를 `stop` 하면 MBean 이 사라지고, 다른 워커의 Jolokia 엔 애초에 없다 → 모니터링은 모든 워커를 긁어야 하고(Prometheus JMX exporter 를 워커마다), 대시보드는 "커넥터별 max()" 로 묶는다.
- MySQL 은 `debezium.mysql:...`, `context=schema-history`(`Status`, `ChangesApplied`) 가 추가된다.

### 동적 로그 레벨 (`/admin/loggers`)
- `GET /admin/loggers` 는 **명시적으로 레벨을 준 로거만** 나열한다. 부모 레벨을 상속받는 `io.debezium.connector.postgresql` 은 404.
- `PUT /admin/loggers/<logger> {"level":"DEBUG"}`: 기본 `scope=worker` 는 그 워커만 바꾸고 바뀐 로거 목록(200) 을 돌려준다. `?scope=cluster`(KIP-976, 3.7+) 는 config 토픽으로 전파해 모든 워커가 바뀌며 204 를 돌려준다. `GET` 에 `last_modified` 가 붙는다. 재시작 없이 되돌릴 수 있어(`INFO`) 장애 분석에 쓴다.

### PG 쪽 복제 지연 관측
- `pg_stat_replication`(application_name `Debezium Streaming`, `state=streaming`, `sent/write/flush_lsn`, `*_lag`) 과 `pg_replication_slots` 의 `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)`(슬롯이 붙잡은 바이트), `wal_status`(`reserved`→`extended`→`unreserved`→`lost`), `safe_wal_size`(`max_slot_wal_keep_size` 까지 남은 여유).
- 슬롯 수 vs `max_replication_slots`(10). 11장 테스트 정리가 실패해 슬롯 6개가 남자 다음 실행의 커넥터가 뜨지 못했다 — 슬롯은 반드시 세어 본다.

### 상태 API
- `GET /connectors?expand=status&expand=info`: 한 번에 전체 상태+설정. `GET /connectors/{n}/tasks/{id}/status`. `GET /health`(KIP-1017, 3.9+) 는 워커 헬스(`status: healthy`) — 컨테이너 헬스체크에 쓴다.

## 헷갈렸던 점 / 함정
- `POST /restart` 는 202 비동기라 바로 메트릭을 읽으면 옛 인스턴스 값이다. 새 인스턴스를 확실히 보려면 `stop` → tasks 0 확인 → `resume`.
- `leader-name` 은 `connect-<ip>:8083` 같은 멤버 id 가 아니라 `http://<ip>:8083/` REST URL 이고, `connect-protocol` 은 대문자 `SESSIONED`.
- 워커를 멈추면 그 워커의 Jolokia 도 사라진다. 메트릭 수집기는 워커 재기동을 견뎌야 한다.

## 오해 → 실제
- **오해**: `leader-name` 은 `connect-` 로 시작하는 멤버 id, `connect-protocol` 은 소문자 `sessioned`. **실제**: REST URL(`http://172.28.0.6:8083/`) 과 `SESSIONED` (`test_tasks_are_spread_over_workers_and_any_worker_answers`).
- **오해**: `GET /admin/loggers/io.debezium.connector.postgresql` 은 상속 레벨 INFO 를 돌려준다. **실제**: 명시적으로 설정한 적 없는 로거는 404 (`test_dynamic_log_level_cluster_scope`).
- **오해**: 스냅샷 메트릭(`SnapshotCompleted`, `CapturedTables`) 은 커넥터 수명 동안 유지된다. **실제**: 태스크 인스턴스마다 초기화되어 이동/재시작 뒤엔 false/빈 목록. `restart` 직후 읽으면 옛 값 (`test_debezium_and_connect_task_metrics_via_jmx`).
- 나머지(두 워커 분배·어느 REST 든 같은 답·task-count, 10초 지연 뒤 재배치와 스트리밍 계속·복귀 뒤 재분배, streaming 메트릭들·다른 워커엔 없음, scope=cluster 전파·worker scope 는 로컬, pg_stat_replication/슬롯 지표, expand/health) 는 예측대로.

## 대응 테스트
- [tests/test_12_operations.py](../tests/test_12_operations.py) (약 1분, `docker compose --profile scale up -d connect-2` 필요, 없으면 skip; 테스트가 worker 2 를 멈췄다 되살린다)

## 참고
- Connect 모니터링(워커/태스크 메트릭 목록): https://kafka.apache.org/documentation/#connect_monitoring , 리밸런스 지연 `scheduled.rebalance.max.delay.ms`: https://kafka.apache.org/documentation/#connectconfigs_scheduled.rebalance.max.delay.ms , incremental cooperative rebalancing(KIP-415): https://cwiki.apache.org/confluence/display/KAFKA/KIP-415%3A+Incremental+Cooperative+Rebalancing+in+Kafka+Connect
- 동적 로그 레벨(KIP-495, cluster scope KIP-976): https://kafka.apache.org/documentation/#connect_rest , https://cwiki.apache.org/confluence/display/KAFKA/KIP-976%3A+Cluster-wide+dynamic+log+adjustment+for+Kafka+Connect ; 헬스(KIP-1017): https://cwiki.apache.org/confluence/display/KAFKA/KIP-1017%3A+Health+check+endpoint+for+Kafka+Connect
- Debezium PG 커넥터 모니터링(snapshot/streaming 메트릭): https://debezium.io/documentation/reference/3.8/connectors/postgresql.html#postgresql-monitoring ; JMX 노출/Jolokia(`ENABLE_JOLOKIA`): https://debezium.io/documentation/reference/3.8/operations/monitoring.html
- PG `pg_stat_replication`/`pg_replication_slots`: https://www.postgresql.org/docs/19/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW , https://www.postgresql.org/docs/19/view-pg-replication-slots.html
