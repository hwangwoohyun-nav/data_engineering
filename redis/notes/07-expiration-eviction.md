# 07. 만료와 eviction

**한 줄 요약**: 만료는 "TTL 이 0 이 되는 순간 삭제" 가 아니라 **접근 시(lazy) 또는 active expire cycle 이 돌 때** 삭제다. 복제본은 스스로 지우지 않고 마스터의 `DEL` 을 기다린다(읽기엔 만료로 답함). `maxmemory` 에 닿으면 정책이 결정한다: `noeviction` 은 쓰기만 OOM, `volatile-*` 는 TTL 키가 없으면 noeviction 과 같고, LRU/LFU 는 **표본 기반 근사**다. 8.12 `BLESS` 로 키를 eviction 에서 제외할 수 있고, 그러면 `maxmemory` 의 1.25 배까지는 쓰기를 허용한다.

## 핵심 개념

### EXPIRE 패밀리
- `EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT key t [NX|XX|GT|LT]`(7.0): 반환 1/0. `NX` TTL 없을 때만, `XX` 있을 때만, `GT`/`LT` 는 현재 TTL 과 비교 — **비휘발 키는 TTL 무한 취급**이라 `LT` 는 되고 `GT` 는 안 된다. `TTL -1` 없음 / `-2` 키 없음. `EXPIRETIME` 은 절대 Unix 초(저장도 절대 시각이라 서버가 꺼져 있어도 시간은 흐른다).
- TTL 을 지우는 것: 값을 **교체**하는 `SET`(단 `KEEPTTL`), `GETSET`, `*STORE`, `DEL`, `PERSIST`. 유지하는 것: `INCR`, `LPUSH`, `HSET` 처럼 값을 **바꾸는** 명령. `RENAME` 은 TTL 을 새 이름으로 옮긴다. 과거/음수 TTL 은 즉시 삭제(이벤트 `del`, `expired` 아님).

### 어떻게 지워지나
- **lazy**: 키를 조회하는 명령(`GET`/`EXISTS`/`SCAN`/`TYPE`…) 이 만료를 발견하면 그때 삭제(`expired_keys` +1). **`KEYS` 는 숨기기만 하고 지우진 않는다**(`DBSIZE`/`INFO keyspace` 는 그대로).
- **active**: `serverCron`(`hz 10`, 초당 10 회) + 이벤트 루프 앞의 fast cycle 이 TTL 키 표본을 뽑아 지운다. CPU 25% 상한, `active-expire-effort 1~10`. 접근 없는 5 만 개(100 ms TTL) 가 0.3 초 안에 사라졌다. `INFO stats`: `expired_keys_active`, `expired_stale_perc`(표본 중 만료 비율 추정), `expired_time_cap_reached_count`, `expire_cycle_cpu_milliseconds`.
- 실험은 `DEBUG SET-ACTIVE-EXPIRE 0`(`enable-debug-command yes` 필요) 으로 active 를 끄고 했다.
- 해시 필드/셋 멤버 TTL 도 같은 구조(`expired_subkeys`, `expired_subkeys_active`).

### 복제와 영속성
- 복제본은 키를 스스로 만료시키지 않는다. 읽으면 nil/`-2` 로 **논리적으로** 만료 처리하지만 `DBSIZE`/`INFO keyspace` 엔 남고 `expired_keys` 도 안 오른다. 마스터가 지울 때 합성된 `DEL` 이 복제 스트림/AOF 로 온다. 승격되면 그때부터 스스로 만료.
- 복제본 쓰기는 `READONLY You can't write against a read only replica`(10장).

### maxmemory 와 정책
- `maxmemory 0`(64-bit 기본, 무제한). 한도 초과 시 **명령 처리 직전**에 `performEvictions` 가 한도 아래로 내려갈 때까지 지운다 — `CONFIG SET maxmemory` 자체는 안 지우고 다음 명령(`INFO` 도 명령!) 앞에서 지운다. 복제 버퍼/AOF 버퍼는 계산에서 제외(`mem_not_counted_for_evict`).
- `noeviction`: 쓰기(`denyoom` 명령) 만 `OOM command not allowed when used memory > 'maxmemory'`. 읽기·`DEL`·`EXPIRE` 는 된다(EXPIRE 는 denyoom 이 아님 → OOM 중에도 TTL 을 붙여 제물을 만들 수 있다).
- `allkeys-lru|lfu|lrm|random`, `volatile-lru|lfu|lrm|random|ttl`. `volatile-*` 는 **TTL 키가 없으면 noeviction 과 같다**(그리고 TTL 키를 다 지워도 부족하면 OOM). `evicted_keys` 카운터, keyspace 이벤트 `evicted`(`e` 클래스).
- **근사 LRU**: `maxmemory-samples 5` 개를 뽑아 가장 오래 안 쓴 것 + 후보 풀(3.0). LRU 시계 해상도가 **1 초**라 같은 초에 만든 키는 구분 못 한다(1.5 초 간격을 두니 최근 읽은 1000 개 중 990+ 생존, 안 읽은 쪽은 250). `samples 10` 이면 진짜 LRU 에 더 가깝다(1000/250). `OBJECT IDLETIME` 초 단위, `TOUCH` 로 갱신.
- `volatile-ttl`: 표본 중 남은 TTL 이 가장 짧은 키. 영구 키는 후보가 아니다.
- **LFU**: 8-bit Morris 카운터, 새 키 `5`(LFU_INIT_VAL), 로그 증가(`lfu-log-factor 10`: 100 회 ≈ 10, 1000 회 ≈ 18 — 확률적이라 실측 11~13/16~27), `lfu-log-factor 0` 이면 선형(100 회 → 105). `lfu-decay-time 1`(분) 마다 감쇠. `OBJECT FREQ` 는 LFU 정책에서만, `OBJECT IDLETIME` 은 LFU 에선 에러("정책을 바꾸면 기존 값이 적응하는 데 시간이 걸린다"는 안내 포함).
- **8.6 LRM**(Least Recently Modified): 쓰기만 시계를 갱신. 읽기 많은 키라도 안 바뀌면 evict.
- `maxmemory-eviction-tenacity 10`(0 최소 지연 ~ 100 지연 무시), `lazyfree-lazy-eviction no`, `replica-ignore-maxmemory yes`(복제본은 마스터가 보낸 DEL 만 따라감).

### 8.12 BLESS
- `BLESS SET key NO-EVICT`(1/0, 없는 키 `no such key`), `BLESS GET key`(`["NO-EVICT"]`/`[]`), `BLESS CLEAR key NO-EVICT`, `BLESS SCAN cursor NO-EVICT [COUNT n]`, `INFO stats` `blessed_keys`. 어떤 정책에서도 후보 제외. 영속/복제되지만 `DUMP`/`RESTORE` 엔 안 실린다.
- 후보가 전부 bless 라 evict 로 못 줄이면 `used_memory` 가 **`maxmemory` × 1.25** 까지 쓰기를 허용하고 그 뒤 OOM(실측 정확히 1.25). `BLESS CLEAR` 는 OOM 중에도 된다. 단 `noeviction` 에선 1.25 배 여유 없이 바로 OOM(evict 를 시도하지 않으므로).
- `SET` 직후 `BLESS SET` 사이에 evict 될 수 있다 — MULTI 로 묶어야 한다.

## 헷갈렸던 점 / 함정
- "만료된 키는 TTL 이 지나면 즉시 사라지나?" → 아니다. 메모리와 `DBSIZE` 엔 남아 있다가 접근하거나 active cycle 이 돌 때 사라진다. 복제본은 아예 마스터를 기다린다.
- `INFO` 로 `evicted_keys` 기준값을 읽는 순간 이미 evict 가 돌아 버린다. 조건을 만들기 **전에** 읽어 둘 것.
- LRU 실험에서 키를 만들고 바로 읽으면 전부 같은 초라 무작위처럼 보인다(첫 시도에서 최근 읽은 쪽이 더 많이 지워졌다).
- `SET … EX` 는 denyoom 이라 OOM 중엔 안 되지만 `EXPIRE` 는 된다.
- `BLESS HELP` 는 "unknown subcommand 'HELP'. Try BLESS HELP." 를 돌려준다(8.12.2 버그).
- **fork 자식(BGSAVE/AOF rewrite) 이 살아 있는 동안엔 읽기가 LRU 시계/LFU 카운터를 갱신하지 않는다** (COW 페이지 복사를 피하려고 `lookupKey` 가 건너뛴다). 수천 키를 넣으면 `save 60 10000` 규칙이 BGSAVE 를 띄워서 "방금 읽은 키의 idletime 이 2" "100 번 읽어도 FREQ 5" 가 간헐적으로 나왔다. 실험 땐 `save ""` 로 끄고 `rdb_bgsave_in_progress` 를 확인한다. 운영에서도 스냅샷 중엔 LRU/LFU 가 잠시 멈춘다는 뜻.

## 오해 → 실제
- 오해: `KEYS` 도 만료 키를 만나면 lazy 삭제한다 → 실제: `KEYS` 는 숨기기만, `SCAN`/`EXISTS`/`GET`/`TYPE` 은 삭제.
- 오해: LFU 새 키 카운터는 `OBJECT FREQ` 에서 1 로 보인다(첫 탐침) → 실제: 5. 첫 탐침은 다른 정책에서 만든 키를 덮어쓴 경우라 LRU 비트가 해석된 것.
- 오해: `volatile-lru` 로 TTL 키 하나만 만들면 그걸 지우고 쓰기가 된다 → 실제: 한도 아래로 내려갈 만큼 지울 수 없으면 OOM. 제물이 충분해야 한다.
- 오해: `noeviction` 에서도 bless 된 키가 있으면 1.25 배 여유가 생긴다 → 실제: 바로 OOM. 여유는 "evict 를 시도했지만 후보가 없을 때" 만.
- 오해: `SET` 뒤 `BLESS SET` 을 따로 보내도 된다 → 실제: 사이에 evict 되어 `no such key`. MULTI 로.

## 대응 테스트
- [tests/test_07_expiration_eviction.py](../tests/test_07_expiration_eviction.py)

## 참고
- https://redis.io/docs/latest/commands/expire/ (Appendix: Redis expires)
- https://redis.io/docs/latest/develop/reference/eviction/
- https://redis.io/docs/latest/commands/object-freq/ , https://redis.io/docs/latest/commands/bless-set/ , https://redis.io/docs/latest/commands/bless-scan/
- https://raw.githubusercontent.com/redis/redis/unstable/redis.conf (maxmemory-policy, maxmemory-samples, lfu-log-factor, active-expire-effort)
