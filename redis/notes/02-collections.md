# 02. Hash, List, Set, Sorted Set 과 인코딩

**한 줄 요약**: 네 컬렉션 타입은 모두 "작을 땐 listpack(연속 바이트열), 커지면 본래 자료구조(hashtable/quicklist/B+tree)" 로 자동 전환되며, 전환 임계는 `CONFIG GET *max*` 로 보고 `OBJECT ENCODING` 으로 확인한다. 7.4+ 해시 필드, 8.12+ 셋 멤버에는 개별 TTL 을 줄 수 있다.

## 핵심 개념

### 인코딩 전환 (8.12.2 기본값)

| 타입 | 작을 때 | 임계 (CONFIG) | 커지면 |
|---|---|---|---|
| Hash | `listpack` | `hash-max-listpack-entries 512`, `-value 64` | `hashtable` |
| Hash (필드 TTL) | `listpackex` | 같음 | `hashtable` |
| List | `listpack` | `list-max-listpack-size -2` (노드 8 KiB) | `quicklist` (listpack 노드 연결) |
| Set (정수만) | `intset` | `set-max-intset-entries 512` | `hashtable` |
| Set (문자열) | `listpack` | `set-max-listpack-entries 128`, `-value 64` | `hashtable` |
| Set (멤버 TTL) | `listpackex` | 같음 | `hashtable` |
| Sorted Set | `listpack` | `zset-max-listpack-entries 128`, `-value 64` | `btree` (8.12, 이전엔 `skiplist`) |

- 전환은 한 방향이다: 큰 값을 넣어 `hashtable` 이 되면 그 값을 지워도 돌아오지 않는다.
- 같은 100 필드 해시가 listpack 1 KB vs hashtable 3.9 KB. 작은 객체가 수백만 개인 워크로드에선 임계 튜닝이 메모리를 크게 좌우한다.
- 옛 이름 `*-max-ziplist-*` 는 alias 로 남아 있다.
- List 는 개수가 아니라 **노드 크기** 기준이다: 300 개 정수는 listpack 하나, 100 바이트 × 100 개는 quicklist.
- 작은 인코딩에서는 `HSCAN/SSCAN/ZSCAN` 이 `COUNT` 를 무시하고 전부 한 번에 돌려주며 커서가 0 이다. `hashtable` 이 되어야 나눠서 온다.

### Hash
- `HSET` 은 새 필드 수를 돌려준다(덮어쓰기 0). `HSETNX` 는 redis-py 에서 int.
- **필드 만료 (7.4+)**: `HEXPIRE key sec [NX|XX|GT|LT] FIELDS n f…` → 필드마다 `1`(설정) / `0`(조건 불충족) / `-2`(없음) / `2`(TTL 0 → 즉시 삭제). `HTTL` 은 `-1`(TTL 없음)/`-2`(없음). `HPERSIST` 로 해제.
- **8.0 HSETEX/HGETEX/HGETDEL**: 값과 TTL 을 한 번에. `FNX`(전부 없을 때만)/`FXX`(전부 있을 때만) 는 전부-아니면-전무로 `0`/`1` 하나만 돌려준다. `KEEPTTL` 로 TTL 보존.
- 평범한 `HSET` 으로 덮어쓰면 필드 TTL 이 사라진다. 모든 필드가 만료되면 키 자체가 사라진다.
- 만료된 필드는 리클레임 전에도 `HGET/HEXISTS` 에서 바로 안 보인다.

### List
- `LPOS`(없으면 nil), `LINSERT BEFORE|AFTER`, `LSET`, `LTRIM`, `LPOP key count`. 비면 키가 삭제된다.
- `BLPOP key timeout` 은 다른 클라이언트가 push 할 때까지 블로킹하고 `(키, 값)` 을 돌려준다(타임아웃 nil). 작업 큐의 기본 형태.
- `LMOVE src dst LEFT|RIGHT LEFT|RIGHT` 는 원자적 이동(reliable queue). **8.10 `LMOVEM`** 은 여러 개: `COUNT n` 은 있는 만큼, `EXACTLY n` 은 부족하면 nil 로 아무것도 안 옮긴다. `OBO` 는 하나씩 옮겨 순서가 뒤집히고 `BULK` 는 블록으로 옮겨 순서를 유지한다.

### Set
- `SMISMEMBER`, `SINTERCARD numkeys … LIMIT`(7.0), **8.10 `SUNIONCARD`/`SDIFFCARD`** 는 결과 집합을 만들지 않고 개수만 센다(redis-py 는 `numkeys` 를 첫 인자로 받는다).
- `SRANDMEMBER count` 양수는 중복 없이 최대 cardinality, 음수는 중복 허용 정확히 |count| 개.
- **8.12 멤버 만료**: `SEXPIRE key sec [NX|XX|GT|LT] MEMBERS n m…`(반환 코드는 HEXPIRE 와 같음), `STTL`, `SPERSIST`, `SADDEX key [MNX|MXX] [EX|PX|EXAT|PXAT|KEEPTTL] MEMBERS n m…`(0/1). `SADD` 는 기존 멤버 TTL 을 건드리지 않지만 옵션 없는 `SADDEX` 는 TTL 을 지운다. 만료된 멤버는 `SMEMBERS/SISMEMBER` 에서 바로 빠진다(`SCARD` 만 아직 셀 수 있다).
- TTL 을 붙이면 `intset`/`listpack` 셋이 `listpackex` 로 바뀐다.

### Sorted Set
- 같은 점수는 멤버를 바이트열로 비교해 정렬한다(`c:0, a:1, b:1`). 점수는 double 이라 2^53 을 넘는 정수는 정밀도를 잃는다.
- `ZADD` 옵션: `NX`(추가만)/`XX`(갱신만), `GT`/`LT`(더 큰/작은 점수일 때만 갱신, 추가는 막지 않음), `CH`(추가+갱신 수), `INCR`(ZINCRBY, 새 점수 반환). NX+XX 조건 충돌이면 nil.
- `ZRANGE … BYSCORE|BYLEX [REV] [LIMIT off cnt]` 가 `ZRANGEBYSCORE/ZREVRANGE` 를 대체, `ZRANGESTORE`, `ZRANK WITHSCORE`(7.2).
- `ZUNION/ZINTER` 는 `WEIGHTS`, `AGGREGATE SUM|MIN|MAX`, **8.8 `AGGREGATE COUNT`**(멤버가 몇 개 셋에 있는지).
- **8.12 `ZMOVE src dst MIN|MAX|BYSCORE min max [COUNT n]`**: 점수를 유지한 채 원자적으로 옮기고 `[[member, score], …]` 를 돌려준다(src 없으면 nil). `BZMOVE`/`ZMOVEMEMBER` 도 있다.

## 헷갈렸던 점 / 함정
- 인코딩 임계 문서의 `hash-max-listpack-entries 128` 은 옛 값이다. 8.x 기본은 512 (`CONFIG GET` 으로 확인).
- `COUNT` 를 줘도 작은 컬렉션의 SCAN 은 전부 한 번에 온다. "COUNT 5 인데 50 개가 왔다" 는 버그가 아니다.
- redis-py 의 `SUNIONCARD/SDIFFCARD/SINTERCARD` 는 `(numkeys, [keys])` 시그니처다.
- `LMOVEM … OBO` 는 같은 키에 쓰면 그 자리에서 뒤집힌다(reverse). 순서를 지켜 옮기려면 `BULK`.

## 오해 → 실제
- 오해: `HSETNX` 는 redis-py 에서 bool 을 돌려준다 → 실제: int `0`/`1` (`SETNX` 와 다르게 bool 변환이 없다).

## 대응 테스트
- [tests/test_02_collections.py](../tests/test_02_collections.py)

## 참고
- https://redis.io/docs/latest/develop/data-types/hashes/
- https://redis.io/docs/latest/commands/hexpire/ , https://redis.io/docs/latest/commands/hsetex/ , https://redis.io/docs/latest/commands/hgetex/
- https://redis.io/docs/latest/commands/sexpire/ , https://redis.io/docs/latest/commands/saddex/
- https://redis.io/docs/latest/commands/zadd/ , https://redis.io/docs/latest/commands/zmove/
- https://redis.io/docs/latest/commands/lmovem/ , https://redis.io/docs/latest/commands/sunioncard/
- https://redis.io/docs/latest/commands/object-encoding/
