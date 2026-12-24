# 07. 체크포인트와 내결함성: 설정, 재시작 전략, exactly-once 상태, 세이브포인트, state backend

**한 줄 요약**: 체크포인트는 "소스 오프셋 + 모든 연산자 상태" 의 일관된 스냅샷이다. 장애가 나면 마지막 체크포인트로 되감아 다시 돌리므로 **상태는 정확히 한 번** 반영되지만, 그 사이에 외부로 나간 부수효과(파일 append 등)는 중복될 수 있다. 세이브포인트는 사람이 트리거하는 체크포인트로, `uid` 로 연산자를 맞춰 다른 잡에서 복원한다.

## 핵심 개념
- **켜기**: `env.enable_checkpointing(interval_ms[, CheckpointingMode])` 또는 `execution.checkpointing.interval`. 기본은 꺼짐(`interval=-1`). 켜면 모드 `EXACTLY_ONCE`, 동시 1개, 타임아웃 10분, 허용 실패 0.
- **저장소**: `execution.checkpointing.storage=filesystem` + `execution.checkpointing.dir=file:///…`. 레이아웃은 `<dir>/<job id>/chk-N/_metadata` 와 `shared/`, `taskowned/`. 완료된 체크포인트는 마지막 1개만 유지(`num-retained`).
- **복구 동작** (`test_checkpoint_restores_state_and_source_offset`): 60개 원소를 세다 30번째에서 예외 → 마지막 체크포인트의 소스 오프셋·카운터로 되감아 재개. 파일 싱크에는 체크포인트~장애 사이 원소가 **다시 쓰이지만**, 모든 줄에서 `count == id` 다. 즉 상태는 exactly-once, 부수효과는 at-least-once. 싱크까지 exactly-once 는 트랜잭션 싱크(09장)가 필요하다.
- **재시작 전략**: 체크포인트가 꺼져 있고 전략도 없으면 `Recovery is suppressed by NoRestartBackoffTimeStrategy` 로 잡이 죽는다. 체크포인트를 켜면 전략을 안 줘도 기본 전략(2.x: exponential-delay)으로 재시작한다. `restart-strategy.type=fixed-delay` 등으로 명시 가능.
- **체크포인트 없는 재시작**: 소스가 처음부터 다시 읽고 상태도 비어서 `(1,1)` 부터 다시 센다. 60개 입력에 89줄(29줄 중복). `execute_and_collect()` 의 collect 싱크는 이 경우 `Job restarted` 예외를 낸다 (체크포인트가 있으면 재시작을 넘기고 결과도 중복 없이 60개).
- **세이브포인트**: `client.stop_with_savepoint(...)` 는 PyFlink 2.4 에서 Java 시그니처(`SavepointFormatType` 필요)와 안 맞아 `Py4JError`. 게이트웨이로 직접 `client._j_job_client.stopWithSavepoint(False, "file:///…", SavepointFormatType.CANONICAL).get()` → `file:/…/savepoint-<id>` 경로(`_metadata` 포함), 잡은 `FINISHED`.
- **복원**: 새 env 의 설정에 `execution.state-recovery.path=<savepoint 경로>`. 연산자에 `.uid("count")` 를 붙여 두면 소스 오프셋과 카운터가 이어진다(`(38,38)` 다음 `(39,39)`). uid 가 다르면 `JobInitializationException: Could not start the JobMaster`(상태를 매핑할 수 없음). `execution.state-recovery.ignore-unclaimed-state=true` 면 매핑 안 되는 상태를 버리고 시작: 자동 uid 가 같은 소스는 이어지고 카운터는 1 부터.
- **state backend**: `state.backend.type` = `hashmap`(기본, JVM 힙), `rocksdb`(디스크, 큰 상태), `forst`(2.x 의 분산/비동기 backend). 셋 다 PyFlink 휠에 포함돼 설정만 바꾸면 된다. API 는 동일.

## 헷갈렸던 점 / 함정
- **소스 선택이 체크포인트 실험을 좌우한다**: `from_collection`(레거시 SourceFunction)과 `datagen` 테이블 소스 → `to_data_stream` 경로는 로컬 MiniCluster 에서 첫 체크포인트만 완료되고 다음 것은 영원히 IN_PROGRESS 였다(REST `/jobs/<id>/checkpoints` 로 확인). `NumberSequenceSource`(FLIP-27) + Python `map(sleep)` 조합은 3.5초에 29개 완료. 테스트는 이 조합을 쓴다. 실전 소스(Kafka)는 FLIP-27 이라 문제 없다.
- **MiniCluster 는 잡이 끝나면 내려간다**: 체크포인트 파일의 비동기 정리(`DELETE_ON_CANCELLATION`)가 끝나기 전에 클러스터가 종료돼, 취소 뒤에도 `chk-N` 이 남는다. 기본값(`NO_EXTERNALIZED_CHECKPOINTS`)에서도 마찬가지라 "정리됐는지" 는 로컬에서 검증할 수 없다. 정상 종료(FINISHED) 뒤 `chk-N` 이 남는지도 타이밍에 따라 달랐다.
- **MiniCluster REST**: `rest.port` 를 고정하면 `http://localhost:<port>/jobs/<id>/checkpoints` 로 체크포인트 통계·실패 메시지를 볼 수 있다. 디버깅에 유용.
- 세이브포인트 경로는 `file:/tmp/…` (슬래시 하나) 로 돌아온다. `path[len("file:"):]` 로 잘라야 로컬 경로.
- 복원 테스트는 무한 소스 + `execute_async` + `cancel` 로 돌린다. `cancel()` 뒤 Beam worker 의 gRPC `CANCELLED` 스택이 찍히지만 정상.

## 오해 → 실제
- **오해**: 체크포인트를 켜면 파일 싱크에도 중복 없이 정확히 60줄이 남는다.
  **실제**: 체크포인트 이후~장애 사이 원소가 다시 쓰여 60줄보다 많을 수 있다(최대 몇 줄). 다만 모든 줄에서 `count == id` 로 **상태** 는 정확히 한 번이다. 체크포인트가 없으면 `(1,1)` 부터 다시 세서 29줄이 통째로 중복된다. (`test_checkpoint_restores_state_and_source_offset`, `test_restart_without_checkpoint_recomputes_from_scratch`)
- **오해**: 재시작 전략을 지정하지 않으면 체크포인트가 있어도 장애 시 잡이 죽는다.
  **실제**: 체크포인트가 켜져 있으면 기본 전략으로 재시작한다. 죽는 건 둘 다 없을 때. (`test_failure_without_checkpointing_and_without_restart_strategy_kills_the_job`)
- **오해**: `execute_and_collect()` 는 재시작과 무관하게 결과를 모은다.
  **실제**: 체크포인트 없는 재시작에서는 `Job restarted` 로 실패한다. (`test_restart_without_checkpoint_recomputes_from_scratch`)
- **오해**: PyFlink 의 `JobClient.stop_with_savepoint` 가 동작한다.
  **실제**: 2.4 에서 `Py4JError`(메서드 시그니처 불일치). Java 객체를 직접 호출해야 한다. (`test_stop_with_savepoint_and_restore`)
- **오해**: uid 없이도 같은 코드면 세이브포인트에서 복원된다.
  **실제**: 저장할 때 `uid("count")` 를 줬으면 복원 그래프도 같아야 한다. 다르면 JobMaster 가 못 뜨고, `ignore-unclaimed-state` 로 무시하면 그 연산자 상태만 날아간다. (`test_stop_with_savepoint_and_restore`)

## 스스로 답해볼 질문
1. 체크포인트 간격을 100ms 에서 1분으로 늘리면 복구 시간과 중복 부수효과는 어떻게 달라지나? 그 trade-off 를 운영에서 어떻게 정하나?
2. "파일 append 싱크" 를 exactly-once 로 만들려면 어떤 구조가 필요한가? (09장 2PC / 멱등 쓰기)
3. 세이브포인트로 병렬도를 바꿔 복원할 때 keyed state 는 어떻게 재분배되나? `max_parallelism` 을 미리 정해 두어야 하는 이유는?

## 대응 테스트
- [tests/test_07_checkpoint.py](../tests/test_07_checkpoint.py)

## 참고
- 체크포인팅 개요/설정: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/fault-tolerance/checkpointing/
- 체크포인트 vs 세이브포인트: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/checkpoints_vs_savepoints/
- 세이브포인트 (uid 할당, 복원): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/savepoints/
- State backend: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/state_backends/
- 재시작 전략: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/task_failure_recovery/
- REST API (checkpoints): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/rest_api/
- 설정 키 (execution.checkpointing.*, execution.state-recovery.*): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/config/
