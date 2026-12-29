# 03. Bitmap, HyperLogLog, Geo 와 확률 자료구조

**한 줄 요약**: 비트맵·HLL·Geo 는 새 타입이 아니라 문자열/정렬집합 위의 "뷰" 이고(8.12 의 Roaring 비트맵만 별도 타입), Bloom/Cuckoo/Count-Min/Top-K/t-digest 는 Redis 8 에 내장된 모듈 타입으로 "정확도를 조금 내주고 메모리를 수백 배 아끼는" 도구다.

## 핵심 개념

### Bitmap (문자열)
- `SETBIT key offset 0|1` 은 문자열을 비트 배열로 다룬다. `TYPE` 은 `string`. 가장 먼 비트까지 0 으로 채우므로 `SETBIT k 1000000 1` 하나로 122 KB 를 쓴다(2^32 비트 = 512 MB 상한).
- `BITCOUNT key [start end [BYTE|BIT]]`(7.0 BIT 단위), `BITPOS`, **8.12 `BITRANGEINTARRAY key start end [BYTE|BIT] [LIMIT n] [ZEROS]`** 는 켜진 비트의 오프셋 목록을 돌려준다.
- `BITOP op dest src…`: 짧은 입력은 0 패딩, 결과 길이는 가장 긴 입력. **8.2** 에 `DIFF`(X 에만), `DIFF1`(Y 들에는 있고 X 에 없음), `ANDOR`(X 이고 Y 중 하나 이상), `ONE`(정확히 하나) 추가. `NOT` 은 단항.
- `BITFIELD key [GET|SET|INCRBY type offset …] [OVERFLOW WRAP|SAT|FAIL]`: `i8`/`u16` 같은 임의 폭 정수, `#n` 은 n 번째 슬롯. unsigned 는 `u63` 까지(프로토콜이 u64 를 못 돌려준다). `OVERFLOW` 는 뒤따르는 SET/INCRBY 에만 적용되고 `FAIL` 이면 nil 을 돌려주며 값은 유지. `BITFIELD_RO` 는 읽기 전용(복제본에서 가능).

### Roaring bitmap (8.12)
- `bitmap-default-roaring yes` 면 `SETBIT` 이 만드는 키가 **별도 타입 `bitmap`**(`OBJECT ENCODING bitmap-roaring`) 이 된다. 희소 비트맵(비트 1,000,000 하나) 이 문자열 122 KB 대 Roaring 320 B.
- `SETBIT/GETBIT/BITCOUNT/BITPOS/BITFIELD/BITRANGEINTARRAY/BITOP` 은 그대로 동작하지만 `GET/STRLEN/APPEND` 같은 문자열 명령은 `WRONGTYPE`.
- `BITOP` 입력에 Roaring 이 하나라도 있으면 결과도 Roaring(설정값과 무관). 문자열만 넣으면 문자열.

### HyperLogLog (문자열)
- `PFADD`(추정이 바뀌면 1)/`PFCOUNT`(여러 키면 합집합 추정)/`PFMERGE`. 표준 오차 0.81%, 2^64 까지.
- 작을 땐 `sparse` 표현(수십 바이트), `hll-sparse-max-bytes 3000` 을 넘으면 `dense` 12,304 바이트로 고정. 100 만 개를 넣어도 12 KB. `PFDEBUG ENCODING` 으로 본다.
- `TYPE` 은 `string` 이라 `GET`/`SET` 으로 직렬화해 옮길 수 있다(바이너리이므로 bytes 클라이언트).

### Geo (정렬집합)
- `GEOADD` 는 52 비트 geohash 정수를 점수로 넣는 `ZADD` 다. `TYPE zset`, `ZSCORE/ZREM/ZRANGE` 가 그대로 된다. 경도 ±180, 위도 ±85.05113 밖은 오류.
- `GEODIST`(m/km/ft/mi), `GEOPOS`(저장 정밀도 ~0.5 m 오차), `GEOHASH`(11 자 문자열).
- `GEOSEARCH key FROMMEMBER|FROMLONLAT … BYRADIUS r unit|BYBOX w h unit [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]` 가 `GEORADIUS*` 를 대체한다. `COUNT n ANY` 는 가까운 순 보장 없이 먼저 찾은 n 개. `GEOSEARCHSTORE … STOREDIST` 는 점수를 거리(전체 정밀도) 로 저장한다.

### 확률 자료구조 (Redis 8 내장 모듈 `bf`)
| 구조 | 질문 | 생성 | 특징 |
|---|---|---|---|
| Bloom `BF.*` | "본 적 있나?" | `BF.RESERVE key error_rate capacity [EXPANSION n] [NONSCALING]` | 거짓 음성 없음, 삭제 불가. 1% 오류 ≈ 9.6 bits/item, 7 해시. 용량을 넘으면 sub-filter 를 쌓고(`EXPANSION` 2 기본) 조회가 느려지며 오류가 누적. `NONSCALING` 은 가득 차면 오류 |
| Cuckoo `CF.*` | 위 + 삭제 | `CF.RESERVE key capacity [BUCKETSIZE b] [MAXITERATIONS i] [EXPANSION e]` | `CF.DEL`/`CF.COUNT`, 같은 항목을 두 번 넣으면 두 번 들어간다(`CF.ADDNX`). 없는 항목을 지우면 0 (있는 척하면 다른 항목이 망가짐). 최소 오류 0.78%(bucket 1) |
| Count-Min `CMS.*` | "몇 번 나왔나?" | `CMS.INITBYPROB key error prob` (width = 2/error, depth = ln(1/prob)) 또는 `INITBYDIM w d` | **과대추정만** 한다. 신뢰 임계 = error × 총합. `CMS.MERGE dest n src… WEIGHTS` |
| Top-K `TOPK.*` | "가장 많이 나온 K 개" | `TOPK.RESERVE key k [width depth decay]` (기본 8/7/0.9, HeavyKeeper) | `TOPK.ADD` 는 밀려난 항목을 돌려준다(실시간 알림). `TOPK.LIST WITHCOUNT`. `TOPK.COUNT` 는 deprecated |
| t-digest `TDIGEST.*` | "p99 는?" | `TDIGEST.CREATE key [COMPRESSION 100]` | `QUANTILE/CDF/RANK/BYRANK/TRIMMED_MEAN/MERGE`. 극값은 정확, 꼬리로 갈수록 정확. **`TDIGEST.ADD` 는 키를 만들지 않는다** |

- 모듈 타입 이름은 `TYPE` 으로 `MBbloom--` 처럼 보인다. redis-py 는 `r.bf()/cf()/cms()/topk()/tdigest()` 네임스페이스.
- `BF.INFO` 의 `insertedNum`/`BF.CARD` 는 **필터를 바꾼 항목만** 센다. 거짓 양성으로 "이미 있음" 판정된 새 항목은 빠지므로 3,003 개를 넣어도 2,988 로 보인다.

## 헷갈렸던 점 / 함정
- 비트맵의 `BITCOUNT start end` 기본 단위는 **바이트** 다. 비트 범위는 `BIT` 를 붙인다.
- `BITFIELD OVERFLOW` 는 명령 안에서 뒤에 오는 서브커맨드에만 걸린다. redis-py 는 `r.bitfield(key, default_overflow=)`.
- Roaring 은 문자열이 아니므로 `GET` 으로 꺼내 옮길 수 없다(`DUMP/RESTORE` 나 `BITOP`).
- `NONSCALING` Bloom 이 가득 찼을 때 `BF.INSERT` 는 예외가 아니라 항목별 오류 객체(그 지점에서 멈춤) 로 돌려주고, `BF.ADD` 는 예외다.
- Cuckoo 의 `CF.ADD` 는 중복을 거르지 않는다. 중복 삽입은 용량을 먹는다.
- `key()` 픽스처는 호출마다 새 이름을 만든다. 같은 키를 두 번 쓰려면 변수에 받아 둔다(테스트 작성 중 `TDIGEST: key does not exist` 로 확인).

## 오해 → 실제
- 오해: `BITOP` 결과 타입은 `bitmap-default-roaring` 설정을 따른다 → 실제: 입력에 Roaring 이 하나라도 있으면 설정이 `no` 여도 결과는 Roaring.
- 오해: `BF.INSERT` 로 3,003 개를 넣으면 `insertedNum` 이 3,003 → 실제: 거짓 양성으로 건너뛴 항목은 안 세서 2,988.
- 오해: `NONSCALING` 필터가 차면 `BF.INSERT` 가 예외 → 실제: 반환 배열 안에 `ResponseError` 가 들어오고 그 뒤 항목은 처리되지 않는다.

## 대응 테스트
- [tests/test_03_bitmap_hll_geo_probabilistic.py](../tests/test_03_bitmap_hll_geo_probabilistic.py)

## 참고
- https://redis.io/docs/latest/commands/bitop/ , https://redis.io/docs/latest/commands/bitcount/ , https://redis.io/docs/latest/commands/bitfield/
- https://redis.io/docs/latest/develop/data-types/probabilistic/hyperloglogs/
- https://redis.io/docs/latest/develop/data-types/geospatial/ , https://redis.io/docs/latest/commands/geosearch/
- https://redis.io/docs/latest/develop/data-types/probabilistic/bloom-filter/ , https://redis.io/docs/latest/develop/data-types/probabilistic/cuckoo-filter/
- https://redis.io/docs/latest/develop/data-types/probabilistic/count-min-sketch/ , https://redis.io/docs/latest/develop/data-types/probabilistic/top-k/ , https://redis.io/docs/latest/develop/data-types/probabilistic/t-digest/
