# 08. 트랜잭션, Lua 스크립트, Functions

**한 줄 요약**: `MULTI`/`EXEC` 는 "명령을 큐에 모았다가 끼어들기 없이 한 번에 실행" 이지 롤백이 아니다 — 큐잉 오류만 전체 취소(EXECABORT) 되고 실행 오류는 나머지가 그대로 실행된다. 조건부 갱신은 `WATCH`(낙관적 락) 또는 8.4 의 `SET IFEQ`/`DELEX`(단일 키 CAS). 같은 일을 Lua 스크립트가 더 간단히·원자적으로 하지만 서버 전체를 막고 캐시는 휘발이다. 7.0 Functions 는 스크립트를 DB 의 일부(이름·RDB·복제)로 만든 것.

## 핵심 개념

### MULTI / EXEC / DISCARD
- `MULTI` 뒤 명령은 `QUEUED` 로 응답하고 `EXEC` 가 순서대로 실행해 응답 배열을 돌려준다. 다른 클라이언트의 명령이 중간에 끼지 않는다(단일 스레드). `DISCARD` 는 큐를 버린다. 트랜잭션 상태는 **연결**에 붙는다.
- **큐잉 시점 오류**(문법·인자 수·OOM) → 그 명령은 즉시 에러, 이후 명령은 계속 QUEUED 되지만 `EXEC` 가 `EXECABORT Transaction discarded because of previous errors` 로 **전체 취소**.
- **실행 시점 오류**(WRONGTYPE 등) → 응답 배열의 그 자리에 에러 객체, **나머지는 실행**. 롤백 없음(성능·단순성 때문이라고 문서가 명시).
- `MULTI` 안에서 `WATCH` 는 에러. `EVALSHA` 는 큐잉 때 캐시를 안 보므로 `EXEC` 안에서 NOSCRIPT 가 난다(트랜잭션은 "성공").
- redis-py: `r.pipeline()` 기본이 `transaction=True`(MULTI…EXEC 를 한 번에 전송). `execute()` 는 첫 오류를 `ResponseError("Command # N (…) of pipeline caused error: …")` 로 raise 하고(`raise_on_error=False` 면 목록에 섞어 반환), 큐잉 오류도 같은 형식으로 보고한다(서버의 EXECABORT 를 직접 보려면 raw 연결).

### WATCH — 낙관적 락 (CAS)
- `WATCH k…` 뒤 `EXEC` 까지 사이에 감시 키가 **바뀌면**(쓰기·만료(6.0.9+)·eviction 포함) `EXEC` 가 nil 을 돌려주고 아무것도 실행하지 않는다 → 재시도. `EXEC`/`DISCARD`/연결 종료는 모두 UNWATCH.
- redis-py: `pipe.watch(k)` 뒤의 pipeline 은 **즉시 실행 모드**(명령이 바로 서버로 간다). 읽고 계산한 뒤 `pipe.multi()` 로 큐잉 모드로 바꾸고 `execute()`. 실패는 `WatchError`. `r.transaction(func, *keys)` 는 WatchError 를 잡아 재시도하는 헬퍼.
- 8.4: 문자열 한 키의 CAS 는 `SET k v IFEQ old`(redis-py `set(ifeq=)`, 실험적 인자 경고) / `DELEX k IFEQ old` 가 WATCH 없이 한 번에 된다.

### EVAL 스크립트
- `EVAL script numkeys key… arg…` → `KEYS`/`ARGV`. 접근하는 키는 전부 KEYS 로 넘겨야 한다(클러스터 라우팅·플래그 검사의 근거). 스크립트는 **원자적이고 실행 중 서버 전체가 멈춘다**.
- `redis.call` 오류는 스크립트를 중단하고 클라이언트로(메시지에 `script: <sha>, on @user_script:N`), `redis.pcall` 은 `{err=…}` 테이블로 돌려줘 처리할 수 있다. `redis.error_reply/status_reply`, `redis.log`, `redis.sha1hex`, `cjson`/`cmsgpack`/`struct`/`bit`, `os.clock`(7.4), `redis.REDIS_VERSION(_NUM)`.
- 전역 변수 생성·읽기 금지(8.12 메시지는 `Attempt to modify a readonly table`). 스크립트 안 `SELECT` 는 호출 연결의 DB 를 바꾸지 않는다(2.8.12+).
- **타입 변환**: Lua number → 정수(소수 절삭, 실수는 문자열로 반환할 것), table → 배열(첫 nil 에서 끊김, 연관 키 탈락), `{ok=}`/`{err=}` → status/error, `false` → nil, `true` → 1. 스크립트 안 `redis.setresp(3)` 은 `redis.call` 응답 형태(`{map=…}`), 클라이언트 `HELLO 3` 은 반환 변환(`{map=}`→map, `{double=}`→double, nil→null) 을 바꾼다. RESP2 연결엔 평평한 배열로 내려간다.
- **캐시**: `EVAL` 도 SHA1 로 캐시에 넣는다(`number_of_cached_scripts`) → 동적 생성 스크립트는 메모리를 먹는 안티패턴, 인자로 매개변수화. `SCRIPT LOAD` → `EVALSHA`, 없으면 `NOSCRIPT`. 캐시는 **휘발**(재시작·failover·`SCRIPT FLUSH`) 이고 복제본으로도 안 간다. redis-py `register_script()` 의 `Script` 객체는 NOSCRIPT 면 LOAD 후 재시도하고 파이프라인에선 실행 전에 미리 LOAD 한다.
- **BUSY**: `busy-reply-threshold`(= `lua-time-limit`, 기본 5000ms) 를 넘으면 다른 클라이언트는 `BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE`. `SCRIPT KILL` 은 **아직 쓰지 않은** 스크립트만 죽인다(쓴 뒤엔 `UNKILLABLE` → 끝나길 기다리거나 `SHUTDOWN NOSAVE`). 함수는 `FUNCTION KILL`.
- **복제**: 7.0 부터 효과 복제만(스크립트 본문이 아니라 쓰기 명령을 MULTI/EXEC 로 감싸 복제/AOF). 그래서 `TIME`/`math.random`(호출마다 새 시드) 뒤에 써도 된다. `redis.set_repl(redis.REPL_NONE|AOF|REPLICA|ALL)` 로 일부 효과를 복제에서 뺄 수 있다(마스터만의 임시 키).
- **플래그**(7.0, 첫 줄 `#!lua flags=…`): `no-writes`(EVAL_RO·복제본·OOM·디스크 오류에서 실행 가능, 쓰기 시도는 에러, PUBLISH/PFCOUNT 도 쓰기 취급), `allow-oom`, `allow-stale`, `no-cluster`, `allow-cross-slot-keys`. **셔뱅만 붙여도** 기본 플래그(읽고 쓴다, 교차 슬롯 금지) 가 적용되어 `EVAL_RO`/복제본/OOM 에서 **실행 전에** 거부된다. 셔뱅 없는 스크립트는 실제 쓰기 명령 시점에 거부되고, OOM 에선 첫 쓰기가 메모리를 안 늘리면(DEL) 끝까지 허용된다(원자성 보장 때문에 한도를 넘길 수 있다).

### Functions (7.0)
- `FUNCTION LOAD [REPLACE] "#!lua name=<lib>\n …"`: 라이브러리 단위, `redis.register_function(name, cb)` 또는 `{function_name=, callback=, flags={…}, description=}`. 콜백 인자는 `(keys, args)` 테이블(KEYS/ARGV 전역 없음). 같은 라이브러리 안 로컬 함수로 코드 공유. 함수 없는 라이브러리는 `No functions registered`, 같은 이름은 `already exists`(REPLACE 로 통째 교체).
- `FCALL fn numkeys key… arg…` / `FCALL_RO`(no-writes 함수만). no-writes 함수는 복제본에서 `FCALL` 로도 실행된다.
- 함수는 **데이터의 일부**: RDB/AOF 에 저장되고(재시작 후 남음) 복제본으로 복제된다. `SCRIPT FLUSH` 와 무관. `FUNCTION LIST [WITHCODE]`/`DELETE`/`FLUSH`/`DUMP`/`RESTORE`/`STATS`(실행 중 스크립트·라이브러리/함수 수). 클러스터에선 노드마다 로드해야 한다(`redis-cli --cluster-only-masters --cluster call … FUNCTION LOAD`).
- 디버거(`SCRIPT DEBUG`) 는 EVAL 전용.

## 헷갈렸던 점 / 함정
- redis-py `transaction(func, key)` 안에서 **`pipe.multi()` 를 빼먹으면** 쓰기가 즉시 실행되고 `execute()` 가 영원히 멈춘다(8.2.1).
- redis-py 는 MULTI 안의 `SET` 응답 "QUEUED" 를 콜백이 `False` 로 바꿔 버린다. 프로토콜 그대로 보려면 `response_callbacks.clear()`.
- `SCRIPT KILL` 은 읽기 전용 스크립트만. 쓰기 스크립트는 `busy-reply-threshold` 를 아무리 낮춰도 끝날 때까지 서버가 멈춘다 — 스크립트는 짧게.
- 문서의 "Lua true → RESP3 Boolean" 은 8.12.2 에서 정수 1 이다(원시 응답 `:1`).

## 오해 → 실제
- 오해: `MULTI` 안의 명령 하나가 실패하면 나머지는 롤백된다 → 실제: 실행 오류는 그 자리에만 에러, 나머지는 실행. 큐잉 오류일 때만 전체 취소.
- 오해: `DEBUG RELOAD` 로 재시작 효과를 내면 스크립트 캐시도 날아간다 → 실제: DEBUG RELOAD 는 같은 프로세스라 캐시가 남는다. 컨테이너 재시작으로 확인했다(스크립트 사라짐, 함수 유지).
- 오해: 클라이언트가 RESP3 이면 Lua `true` 가 Boolean 으로 온다 → 실제: `:1`.
- 오해: 전역 변수 생성 에러 메시지는 "Script attempted to create global variable" → 실제: 8.12 는 "Attempt to modify a readonly table".
- 오해: 셔뱅 없는 읽기 스크립트도 OOM 에선 거부 → 실제: 셔뱅 없으면 실제 쓰기 명령까지 허용, 셔뱅 기본 플래그는 읽기만 해도 실행 전 거부.

## 대응 테스트
- [tests/test_08_transactions_lua_functions.py](../tests/test_08_transactions_lua_functions.py)

## 참고
- https://redis.io/docs/latest/develop/using-commands/transactions/
- https://redis.io/docs/latest/develop/programmability/eval-intro/
- https://redis.io/docs/latest/develop/programmability/lua-api/
- https://redis.io/docs/latest/develop/programmability/functions-intro/
- https://redis.io/docs/latest/commands/script-kill/ , https://redis.io/docs/latest/commands/set/ (IFEQ), https://redis.io/docs/latest/commands/delex/
