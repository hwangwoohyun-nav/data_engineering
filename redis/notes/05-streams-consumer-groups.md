# 05. Streams 컨슈머 그룹 (Kafka 와 비교)

**한 줄 요약**: 컨슈머 그룹은 "스트림 하나를 여러 소비자가 나눠 먹되(그룹 안 분배), 그룹끼리는 각자 전부 받는(fan-out)" 구조다. 핵심 상태는 그룹의 `last-delivered-id` 와 **PEL(Pending Entries List, 전달됐지만 ack 안 된 ID·소유자·전달 횟수)** 둘뿐이고, 죽은 소비자의 메시지는 `XCLAIM`/`XAUTOCLAIM`(idle 기준) 또는 8.8 `XNACK`(즉시 반납) 으로 다른 소비자가 가져간다. Kafka 와 용어만 같고 구현은 전혀 다르다: 파티션·오프셋 커밋이 아니라 **메시지 단위 소유권**이다.

## 핵심 개념

### 그룹 만들기
- `XGROUP CREATE key group <id|$> [MKSTREAM] [ENTRIESREAD n]`: 키가 없으면 에러(`MKSTREAM` 으로 길이 0 스트림 생성), 같은 이름이면 `BUSYGROUP`. `$` 는 생성 시점 이후, `0` 은 처음부터, 임의 ID 는 그 다음부터.
- `XINFO GROUPS`: `last-delivered-id`, `entries-read`, `lag`(아직 전달 안 된 수), `pending`, `consumers`. **임의 ID 로 만든 그룹은 `entries-read`/`lag` 가 NULL** 이다(읽은 수를 알 수 없음). 끝까지 읽고 나면 다시 계산된다.

### 읽기: `>` 와 숫자 ID
- `XREADGROUP GROUP g c [COUNT] [BLOCK] [NOACK] STREAMS key >`: 그룹에 **아직 전달되지 않은** 메시지. 전달되는 순간 그 소비자의 PEL 에 들어간다. 소비자는 처음 보이면 자동 생성, 이름이 곧 소유자(대소문자 구분).
- `STREAMS key 0`(숫자 ID): **내 PEL 히스토리** 중 그 ID 보다 큰 것. 새 메시지는 안 온다. `BLOCK`/`NOACK`/`CLAIM` 은 무시된다. 재시작 복구 루프는 "0 으로 읽어 비면 `>` 로 전환".
- 다시 받으면 PEL 의 delivery count 가 +1 된다(히스토리 읽기도 포함).
- `NOACK`: PEL 에 넣지 않음(읽자마자 ack 한 셈, at-most-once).
- 블로킹 `XREADGROUP` 에 두 소비자가 대기하면 `XADD` 두 번에 하나씩 간다(04장의 `XREAD` 는 둘 다 받았다).
- 같은 스트림에 `XREAD` 는 그룹과 무관하게 전부 읽는다. 그룹 둘이면 각 그룹이 전부 받는다.

### ack 와 PEL
- `XACK key g id…` 는 **실제 PEL 에 있던 ID 수**만 돌려준다(중복·미전달·없는 ID 는 0).
- `XPENDING key g` 요약: 수·최소·최대 ID·소비자별 수. `XPENDING key g [IDLE ms] start end count [consumer]` 상세: ID·소유자·idle ms·전달 횟수. `(id` 배타 커서로 페이징.
- `XINFO CONSUMERS`: `pending`, `idle`(마지막 시도), `inactive`(마지막 성공).

### 죽은 소비자 복구
- `XCLAIM key g me min-idle id… [JUSTID]`: idle 이 min-idle 이상인 것만 가져오고 idle 을 리셋한다 → 같은 순간 둘이 가져갈 수 없다. delivery +1, `JUSTID` 면 +0.
- `XAUTOCLAIM key g me min-idle start [COUNT n] [JUSTID]` = XPENDING+XCLAIM 을 SCAN 처럼. 반환 `[다음 커서, claimed, 스트림에서 사라진 ID]`. 커서 `0-0` 이면 한 바퀴. 스트림에서 삭제된 PEL 항목은 claim 하지 않고 PEL 에서 치우며 3 번째 요소로 알려 준다(7.0). **min-idle 0 이면 자기 것도 다시 claim** 된다. redis-py: `JUSTID` 면 ID 리스트만 돌려준다.
- 삭제된 엔트리가 PEL 에 남아 있으면 히스토리 읽기에서 필드가 nil(redis-py `{}`) 로 온다.
- 소비자는 삭제돼도(`XGROUP DELCONSUMER`, 반환값 = 버려진 pending 수. ack 가 아니라 **소멸**) 그 메시지는 다시 안 온다. 죽은 소비자의 메시지를 살리려면 claim 먼저.
- delivery count 가 계속 오르는 메시지 = poison. 임계치 넘으면 DLQ 스트림으로 옮기고 ack (수동 패턴). 8.8 `XNACK … FATAL` 은 카운터를 LLONG_MAX 로 박아 "영구 실패" 표시.

### 8.8 `XNACK key g SILENT|FAIL|FATAL IDS n id…`
- 소유권을 그룹에 **즉시** 반납: 소유자 `""`, delivery time 0 → `XPENDING` 의 idle 이 `-1`, PEL 머리의 NACK 구역(FIFO) 에 놓인다. `XINFO STREAM FULL` 의 `nacked-count`.
- `SILENT` -1 (전달이 없던 걸로), `FAIL` 그대로, `FATAL` 2^63-1. PEL 에 없는 ID 는 0.
- 되찾는 쪽: 8.4 **`XREADGROUP … CLAIM min-idle … STREAMS key >`** 가 "idle 한 pending 먼저(NACK 된 것 최우선, 그 다음 idle 긴 순), 그 뒤 새 메시지" 로 한 호출에 준다. claim 된 항목은 `(id, fields, idle, 이전 delivery 수)` 4-tuple, 새 메시지는 `(…, 0, 0)`. NACK 된 항목의 idle 은 epoch ms 만큼 크다. 이후 PEL 의 delivery 는 +1. 숫자 ID 와 함께면 `CLAIM` 무시.

### 8.2 삭제와 PEL 참조: `KEEPREF | DELREF | ACKED`
- `XACKDEL key g [policy] IDS n id…` = XACK+XDEL. ID 별 `1` 삭제 / `-1` 없음 / `2` ack 는 했지만 다른 그룹 참조가 남아 삭제 안 함(ACKED).
- `ACKED`: **모든 그룹이 ack 한 것만** 지운다(그룹이 여럿이면 `XACK`+`XDEL` 대신 이걸 쓰라고 권장). `KEEPREF`(기본): 지우되 다른 그룹 PEL 참조는 남긴다 → 매달린 참조(필드 `{}`). `DELREF`: 모든 그룹 PEL 에서 참조까지 지운다(이미 삭제된 ID 의 매달린 참조 정리에도 `XDELEX … DELREF` → `-1` 이지만 PEL 은 정리됨).
- `XTRIM`/`XADD MAXLEN` 도 같은 옵션. 기본 `KEEPREF` 는 PEL 을 무시하고 지우므로(04장) 미처리 메시지가 사라질 수 있다. `ACKED` 면 안 지워진 건 남는다(단 MAXLEN 한도에서 멈춤).

### 관리
- `XGROUP SETID key g <id|$> [ENTRIESREAD]` 되감기(재처리). PEL 은 유지된다.
- `XGROUP CREATECONSUMER` 1/0, `DELCONSUMER` 버려진 pending 수, `DESTROY` 1/0 — PEL·소비자 전부 소멸, 스트림은 그대로.

### Kafka 와 비교 (문서 + 이 장의 관찰)
| | Redis Streams 컨슈머 그룹 | Kafka 컨슈머 그룹 |
|---|---|---|
| 병렬 단위 | 메시지 1 건씩 소비자에게 분배(스트림 = 파티션 1 개짜리). 병렬은 키를 여러 개 두고 클라이언트가 샤딩 | 파티션. 그룹 안 소비자 수 ≤ 파티션 수 |
| 진행 상태 | 그룹의 `last-delivered-id` + **메시지별 PEL(소유자·idle·delivery count)** | 파티션별 커밋 오프셋 하나 |
| ack | `XACK` 메시지 단위, 순서 무관(건너뛰기 가능) | 오프셋 커밋 = 그 앞 전부 처리 (개별 건너뛰기 없음) |
| 순서 | 스트림 안 전순서. 그룹 분배 뒤엔 소비자별 순서만 | 파티션 안 순서 |
| 재전달 | idle 기반 claim(`XCLAIM`/`XAUTOCLAIM`/`CLAIM`), 8.8 `XNACK` 즉시 반납, delivery count 로 poison 감지 | 리밸런스로 파티션 이동. 재시도/DLQ 는 클라이언트·커넥터 몫 |
| 보존 | `MAXLEN`/`MINID` trim, 시간 기반 보존 없음. 8.2 `ACKED` trim 으로 "모두 처리된 것만" | 시간/크기 retention, 컴팩션 |
| 중복 생산 방지 | 8.6 `IDMP`(04장) | idempotent producer(PID+seq)·트랜잭션 |
| 내구성 | 단일 노드 메모리 + AOF/RDB·비동기 복제(유실 가능, 10장) | 파티션 복제·ISR·acks=all |
| 상태 위치 | 서버(스트림 키 안, 복제·RDB 에 포함) | `__consumer_offsets` 토픽 |

## 헷갈렸던 점 / 함정
- 히스토리(`0`) 읽기도 delivery count 를 올리고 idle 을 리셋한다. 복구 코드에서 `XAUTOCLAIM min-idle` 직전에 히스토리를 읽으면 아무것도 못 가져온다(테스트에서 겪음).
- `DELCONSUMER` 는 pending 을 ack 하지 않고 버린다. 메시지는 다른 소비자에게 다시 가지 않는다.
- 기본 trim 은 PEL 을 보지 않는다. 그룹 쓰면 `XTRIM … ACKED` 또는 `XACKDEL ACKED`.
- `XPENDING` 의 idle `-1` 과 소유자 `""` 는 NACK 된 메시지.
- `XREADGROUP CLAIM` 의 4 번째 값은 "이전" delivery 수. PEL 은 그 뒤 +1.

## 오해 → 실제
- 오해: 임의 ID 로 만든 그룹도 `lag` 를 계산해 준다 → 실제: `entries-read` 와 `lag` 모두 NULL. 끝까지 읽으면 채워진다.
- 오해: `XREADGROUP CLAIM` 으로 가져온 항목의 4 번째 값은 claim 포함 delivery 수 → 실제: 이전 값. PEL 을 다시 보면 +1.
- 오해: 삭제된 엔트리의 PEL 히스토리는 redis-py 에서 `None` → 실제: `{}`.
- 오해: `XAUTOCLAIM … JUSTID` 도 `[cursor, ids, deleted]` → 실제: redis-py 는 ID 리스트만 돌려준다.

## 대응 테스트
- [tests/test_05_streams_consumer_groups.py](../tests/test_05_streams_consumer_groups.py)

## 참고
- https://redis.io/docs/latest/develop/data-types/streams/ (Consumer groups, Recovering from permanent failures, Claiming and the delivery counter)
- https://redis.io/docs/latest/commands/xreadgroup/ , https://redis.io/docs/latest/commands/xpending/ , https://redis.io/docs/latest/commands/xautoclaim/
- https://redis.io/docs/latest/commands/xnack/ , https://redis.io/docs/latest/commands/xackdel/ , https://redis.io/docs/latest/commands/xgroup-create/
