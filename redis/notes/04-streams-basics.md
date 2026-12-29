# 04. Streams 기초

**한 줄 요약**: 스트림은 `<ms>-<seq>` ID 로 전순서가 보장되는 append-only 로그다. 100 개 단위 매크로 노드(listpack) 를 radix tree 에 매단 구조라 trimming/삭제는 노드 단위로 생각해야 하고, `XREAD BLOCK` 은 pop 이 아니라 **모든 대기 클라이언트에게 fan-out** 한다. 8.6 의 IDMP 로 producer 재전송 중복을 서버가 걸러 준다.

## 핵심 개념

### ID
- `XADD key * field value …` 는 `<Unix ms>-<seq>` 를 만든다. 시계가 뒤로 가도 마지막 ID 의 ms 를 재사용하고 seq 만 올려 **항상 증가** 한다.
- 명시적 ID 는 마지막보다 커야 한다(`ERR … equal or smaller`). 최소는 `0-1`. `<ms>-*` 는 seq 만 자동. ms 만 주면 seq 0.
- 필드 순서는 넣은 그대로 보존된다. `NOMKSTREAM` 은 키가 없으면 만들지 않는다(nil).
- `XINFO STREAM`: `length`, `radix-tree-keys`(매크로 노드 수), `entries-added`(평생 추가 수), `last-generated-id`, `max-deleted-entry-id`, `recorded-first-entry-id`, `first-entry`/`last-entry`, (IDMP 쓰면) `pids-tracked`/`iids-*`. `FULL [COUNT n]` 은 엔트리와 그룹 PEL 까지.

### 읽기
- `XRANGE key start end [COUNT n]`: `-`/`+` 는 최소/최대, `(id` 는 배타. 페이징은 마지막 ID 를 `(` 로 넘기면 중복 없이 끝까지 돈다. `XREVRANGE key + - COUNT 1` 이 "마지막 엔트리".
- `XREAD [COUNT n] [BLOCK ms] STREAMS key… id…`: 각 스트림에서 **그 ID 보다 큰** 엔트리. `0` 처음부터, `$` 지금 이후(첫 호출에만 쓰고 이후엔 받은 ID), 7.4 `+` 마지막 하나. 타임아웃은 nil(redis-py 는 `[]`).
- 블로킹 XREAD 는 `XADD` 가 같은 이벤트 루프 안에서 대기 중인 **모든** 클라이언트의 출력 버퍼에 결과를 넣는다(push). 리스트 `BLPOP` 은 한 명만 받지만 스트림은 전부 받는다. 엔트리는 소비돼도 남는다.
- **8.10 `MAXCOUNT`/`MAXSIZE`**: `COUNT` 는 스트림별 상한이라 N 스트림이면 N×COUNT 가 올 수 있다. `MAXCOUNT` 는 전체 누적 개수(≥ COUNT 여야 함), `MAXSIZE` 는 전체 바이트 예산이고 최소 한 건은 준다(한 건이 예산보다 커도).

### 매크로 노드와 trimming
- `stream-node-max-entries 100`/`stream-node-max-bytes 4096`: 350 개를 넣으면 `radix-tree-keys` 4 (100/100/100/50).
- `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT n]`, `XADD … MAXLEN ~ 1000 *`: `~` 는 **노드 통째로만** 지우므로 150 이 남을 수 있다(350 → MAXLEN ~ 100 이면 200 삭제, 150 잔류). `=` 는 정확하지만 노드를 쪼갠다. redis-py `xadd(maxlen=)` 의 기본은 `approximate=True`. `LIMIT` 기본은 100 × 노드 엔트리 수.
- `entries-added` 는 trimming 해도 유지된다.
- 다른 타입과 달리 **길이 0 스트림은 키가 남는다**(그룹 상태 보존 목적). 비어도 `last-generated-id` 를 기억해 새 ID 는 그보다 크다.

### 삭제
- `XDEL` 은 엔트리에 삭제 표시만 한다. 노드 안 50 개를 지워도 `MEMORY USAGE` 가 그대로이고, 노드의 엔트리가 전부 지워져야 노드가 해제된다. `max-deleted-entry-id` 가 갱신된다.
- **8.2 `XDELEX key [KEEPREF|DELREF|ACKED] IDS n id…`**: ID 별로 `-1`(없음)/`1`(삭제)/`2`(참조가 남아 삭제 안 함). 그룹이 없을 때 `ACKED` 도 그냥 지운다(1). `XTRIM`/`XADD` 의 같은 옵션은 선택이며 기본 `KEEPREF`(05장에서 그룹과 함께).

### 8.6 IDMP (idempotent producer)
- `XADD key IDMP pid iid * …` 또는 `IDMPAUTO pid *`: 같은 (pid, iid) 가 오면 **원래 엔트리 ID 를 돌려주고 추가하지 않는다**(내용이 달라도). `IDMPAUTO` 는 필드-값 해시를 iid 로 쓴다. pid 가 다르면 독립. `*` 가 아닌 ID 와는 못 쓴다.
- `XCFGSET key IDMP-DURATION 초 IDMP-MAXSIZE n`(서버 기본 `stream-idmp-duration 100`, `stream-idmp-maxsize 100`). MAXSIZE 는 pid 당 상한이라 오래된 iid 부터 밀려나고(DURATION 보다 강함), DURATION 이 지나면 중복으로 안 본다. **값을 바꾸면 그 키의 IDMP 맵이 비워진다.** 맵은 RDB/AOF/복제에 포함된다.
- `iids-added` 는 새 iid 만, `iids-duplicates` 는 걸러낸 수.

### 영속성·복제 (문서)
- 스트림과 그룹 상태는 다른 타입과 같은 방식으로 AOF/RDB/복제된다. 메시지 안전이 중요하면 AOF + 강한 fsync, 복제는 비동기라 failover 때 유실 가능(`WAIT` 로 완화, 10장).

## 헷갈렸던 점 / 함정
- `XREAD … $` 를 매번 쓰면 블로킹 사이에 들어온 엔트리를 놓친다. 첫 호출만 `$`, 이후는 받은 마지막 ID.
- `MAXLEN ~` 뒤 `XLEN` 이 threshold 와 다르다고 놀라지 않기. 정확해야 하면 `=`(비용).
- `XDEL` 로 지워도 메모리가 안 줄 수 있다. 오래된 구간은 `XTRIM MINID` 로 노드째 지우는 게 맞다.
- redis-py 가 서버보다 먼저 거르는 것: `max_count < count`, `idmp`+명시적 ID → `DataError`.
- `key()` 픽스처는 호출마다 새 이름이다(03장 메모와 같음).

## 오해 → 실제
- 오해: `XREAD BLOCK` 타임아웃은 redis-py 에서 `None` → 실제: 와이어는 null 이지만 redis-py 는 `[]` 로 바꾼다.
- 오해: `iids-added` 는 IDMP 를 붙인 XADD 호출 수 → 실제: 새로 등록된 iid 수(중복은 `iids-duplicates` 에만).
- 오해: 그룹이 없을 때 `XDELEX … ACKED` 는 문서대로 `2` → 실제: `1`(삭제된다).

## 대응 테스트
- [tests/test_04_streams_basics.py](../tests/test_04_streams_basics.py)

## 참고
- https://redis.io/docs/latest/develop/data-types/streams/
- https://redis.io/docs/latest/commands/xadd/ , https://redis.io/docs/latest/commands/xread/ , https://redis.io/docs/latest/commands/xtrim/
- https://redis.io/docs/latest/commands/xdelex/ , https://redis.io/docs/latest/commands/xinfo-stream/
- https://redis.io/docs/latest/develop/data-types/streams/idempotency
