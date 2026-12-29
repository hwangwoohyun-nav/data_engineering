# 01. 키 공간과 문자열

**한 줄 요약**: 키는 바이너리 안전한 문자열이고 값의 가장 기본 타입도 문자열이다. `SET` 하나에 조건(NX/XX/IFEQ…)·옛 값 반환(GET)·만료(EX/KEEPTTL) 가 다 들어 있고, `INCR`/`INCREX` 는 단일 스레드 덕에 그 자체로 원자적 카운터다. 키 공간을 훑을 땐 `KEYS` 가 아니라 `SCAN`, 큰 키를 지울 땐 `DEL` 이 아니라 `UNLINK`.

## 핵심 개념
- **SET 옵션** (`test_set_options_nx_xx_get_ttl`): `NX`(없을 때만)/`XX`(있을 때만) 실패는 오류가 아니라 nil. `GET` 을 붙이면 옛 값을 돌려주며 덮어쓴다. 평범한 `SET` 은 **TTL 을 버린다** (`KEEPTTL` 로 유지). TTL 은 없는 키 -2, 만료 없음 -1. 조건 옵션끼리는 배타(syntax error).
- **조건부 SET/DELEX/DIGEST** (8.4, `test_compare_and_set_ifeq_ifne_digest`): `SET k v IFEQ old` 는 현재 값이 `old` 일 때만 (없는 키는 만들지 않음), `IFNE` 는 다를 때만 (없는 키도 만듦). `DIGEST k` 는 값의 XXH3 64비트 해시(16 자리 16진수) 이고 `IFDEQ/IFDNE` 로 긴 값을 비교할 수 있다. `DELEX k IFEQ token` 은 "내 토큰일 때만 락 해제" 를 Lua 없이 한다.
- **인코딩** (`test_string_encodings`): `OBJECT ENCODING` 으로 본다. 64비트 정수면 `int`, 짧으면 `embstr`(객체와 같은 할당, 불변), 길면 `raw`. `APPEND` 처럼 고치면 `embstr → raw`, `INCR` 하면 `int`. 8.x 는 **키 이름도 값 객체에 박으므로** embstr 한계가 "키 길이 + 값 길이 ≤ 41" (64 바이트 jemalloc 한 칸) 이고 문서의 44 바이트는 옛 값이다. 같은 이유로 0~9999 공유 정수 객체(refcount 2147483647) 도 더 이상 없다.
- **INCR 계열** (`test_incr_family_is_atomic_and_typed`): 없는 키는 0 에서 시작, TTL 을 보존한다(SET 과 다름), 정수가 아니면 `not an integer`, int64 넘으면 `overflow`. `INCRBYFLOAT` 결과는 문자열이라 그 뒤 `INCR` 은 실패. 연결 4개가 섞어 100번 INCR 해도 정확히 100 (단일 스레드).
- **INCREX** (8.8, `test_increx_window_counter`): `INCREX k [BYINT n|BYFLOAT f] [LBOUND|UBOUND] [SATURATE] [EX … | PERSIST] [ENX]` → `[새 값, 실제 증분]`. 한도를 넘으면 건너뛰고 `[현재값, 0]`, `SATURATE` 면 한도까지만. `ENX` 는 TTL 이 없을 때만 만료를 건다 → "INCR + EXPIRE 를 Lua 로 묶던" 윈도우 레이트 리미터가 명령 하나가 된다 (15장). `BYFLOAT` 응답은 RESP3 double 이라 redis-py 가 float 로 준다.
- **SCAN vs KEYS** (`test_scan_vs_keys`): `KEYS pattern` 은 전체를 한 번에 훑어 응답까지 서버를 막는다. `SCAN cursor [MATCH] [COUNT] [TYPE]` 은 커서로 나눠 받으며 **처음부터 끝까지 있던 키는 반드시 최소 1번** 돌려주고 중복은 가능하다. `COUNT` 는 힌트라 10 을 줘도 11 개가 올 수 있고, `MATCH` 는 가져온 뒤 거르므로 빈 응답이 와도 커서가 0 이 아니면 끝이 아니다. redis-py `scan_iter(match=, _type=)`.
- **DEL vs UNLINK** (`test_del_vs_unlink_big_key`): 40만 멤버 셋을 `DEL` 하면 10ms 대, `UNLINK` 는 0.1ms 대 — 키만 떼고 메모리 해제는 백그라운드 스레드(`lazyfreed_objects` 가 비동기로 올라간다). 해제 비용이 작은 키(문자열) 는 UNLINK 도 그냥 메인에서 지운다. `lazyfree-lazy-user-del yes` 면 DEL 도 UNLINK 처럼 동작한다.
- **GETEX/GETDEL/MSETEX** (`test_getex_getdel_msetex`): `GETEX` 는 읽으며 TTL 설정/`PERSIST`, `GETDEL` 은 읽고 지움(원자). 8.4 `MSETEX numkeys k v … [NX|XX] [EX|KEEPTTL]` 는 여러 키 + 공통 만료 + 전부-아니면-전무 조건 (`NX` 는 하나라도 있으면 0). `MSET`/`MGET` 은 조건 없이 원자적.
- **부분 문자열** (`test_substring_ops_and_strlen`): `APPEND` 는 새 길이, `GETRANGE` 음수 인덱스, `SETRANGE` 는 길이 너머를 `\x00` 으로 채운다, `LCS` 최장 공통 부분열.
- **키 메타** (`test_key_metadata_rename_copy_type`): `EXISTS` 는 같은 키를 두 번 센다. `RENAME` 은 TTL 을 가져가고 대상을 덮어쓴다(`RENAMENX` 는 실패). `COPY … REPLACE`. `OBJECT IDLETIME` 은 마지막 접근 뒤 초(LRU 시계, 07장). `MEMORY USAGE` 로 키 하나의 바이트. 타입이 다른 키에 문자열 명령은 `WRONGTYPE`, 하지만 `SET` 은 타입과 무관하게 덮어쓴다. `DEL` 은 있던 키 수만 돌려준다.

## 실습 순서
```bash
uv run pytest tests/test_01_keys_strings.py -v
docker exec learn-redis redis-cli set lock:1 tokenA NX EX 30
docker exec learn-redis redis-cli delex lock:1 IFEQ tokenB   # 0: 남의 토큰
docker exec learn-redis redis-cli increx rl:u1 BYINT 1 UBOUND 3 EX 60 ENX
docker exec learn-redis redis-cli --scan --pattern 'learn:*' | head
docker exec learn-redis redis-cli object encoding lock:1
```

## 헷갈렸던 점 / 함정
- `execute_command("SET", …)` 의 `OK` 는 redis-py 콜백이 `True` 로 바꾼다. `== "OK"` 가 아니라 `is True`.
- `lazyfreed_objects` 는 백그라운드 스레드가 해제를 끝낸 뒤 올라가므로 UNLINK 직후엔 안 보일 수 있다 (잠깐 기다린다).
- SCAN 의 `COUNT 10` 응답이 11 개였다. 해시 테이블 버킷 단위로 훑기 때문. "정확히 N 개" 를 기대한 페이지네이션은 깨진다.
- 테스트 키는 `learn:prefix:uuid` 라 18 자다. embstr 한계가 키 길이에 좌우되므로 숫자(41) 에서 키 길이를 뺐다.

## 오해 → 실제 (테스트로 확인)
- **오해**: embstr 은 문서대로 값이 44 바이트까지다.
  **실제**: 8.12 에서 키 1자면 40 바이트, 키 11자면 30 바이트, 키 40자면 1 바이트 — 키 이름이 값 객체에 함께 박혀 "키 + 값 ≤ 41". (`test_string_encodings`)
- **오해**: 0~9999 작은 정수 값은 공유 객체라 `OBJECT REFCOUNT` 가 2147483647 이다.
  **실제**: 8.12 는 refcount 1. 키를 객체에 박으니 공유할 수 없다. (`test_string_encodings`)
- **오해**: `INCREX … BYFLOAT` 결과는 INCRBYFLOAT 처럼 문자열이다.
  **실제**: RESP3 double 로 와서 `[2.5, 0.5]` float. INCRBYFLOAT 는 벌크 문자열(redis-py 가 float 변환). (`test_increx_window_counter`)
- **오해**: `SCAN … COUNT 10` 은 최대 10 개를 준다.
  **실제**: 11 개가 왔다. COUNT 는 "이 정도 일을 하라" 는 힌트. (`test_scan_vs_keys`)

## 대응 테스트
- [tests/test_01_keys_strings.py](../tests/test_01_keys_strings.py)

## 참고
- SET: https://redis.io/docs/latest/commands/set/ , DELEX: https://redis.io/docs/latest/commands/delex/ , DIGEST: https://redis.io/docs/latest/commands/digest/
- INCREX: https://redis.io/docs/latest/commands/increx/ , MSETEX: https://redis.io/docs/latest/commands/msetex/
- SCAN 보장: https://redis.io/docs/latest/commands/scan/
- OBJECT ENCODING: https://redis.io/docs/latest/commands/object-encoding/
- UNLINK/lazyfree: https://redis.io/docs/latest/commands/unlink/
- 문자열 타입: https://redis.io/docs/latest/develop/data-types/strings/
