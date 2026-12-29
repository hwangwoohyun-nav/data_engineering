# 00. 환경과 RESP 프로토콜

**한 줄 요약**: Redis 는 TCP 위의 텍스트 프로토콜 **RESP** 로 명령을 받아 **단일 스레드** 가 하나씩 실행하는 자료구조 서버다. 8.x 는 "One Redis" 라 JSON/검색/확률/시계열 모듈이 공식 이미지에 내장돼 있고, redis-py 8 은 RESP3 으로 붙되 고수준 메서드의 응답 형태는 RESP2 시절 그대로 유지한다.

## 핵심 개념
- **구성**: 프로세스 하나 = 키 공간(DB 0~15, `databases 16`) + 설정 + 영속 파일(`/data`). 비밀번호 없이 `bind 0.0.0.0` + `protected-mode no` 로 두고 호스트 포트는 `127.0.0.1:16379` 에만 매핑했다. `INFO server` 의 `tcp_port` 는 컨테이너 안 포트 6379 다 (`test_versions_and_builtin_modules`).
- **내장 모듈**: 공식 이미지 entrypoint 가 `/usr/local/lib/redis/modules/*.so` 를 `--loadmodule` 로 붙여 `MODULE LIST` 에 `bf`(Bloom 등 확률), `timeseries`, `search`, `ReJSON` 이 보이고, 벡터셋(`vectorset`) 은 코어 안이라 path 가 비어 있다. 명령 수는 400 개가 넘는다 (`COMMAND COUNT`).
- **RESP 와이어** (`test_resp_wire_format_resp2_then_hello3`): 명령은 `*<개수>\r\n$<길이>\r\n<바이트>\r\n…` 배열. 응답 첫 바이트가 타입: `+` 단순 문자열, `-` 오류, `:` 정수, `$` 벌크(길이 접두, `$-1` 은 null). 줄 하나짜리 inline 명령(`PING\r\n`) 도 받는다. 같은 연결에서 `HELLO 3` 을 보내면 RESP3 으로 바뀌어 map `%`, null `_`, double `,` 같은 타입이 생긴다. 연결마다 프로토콜이 다를 수 있다 (`CLIENT INFO` 의 `resp=`).
- **redis-py 8** (`test_redis_py_8_uses_resp3_on_the_wire_but_legacy_shapes`): 기본 연결이 `HELLO 3` 으로 붙어 서버에서 `resp=3` 으로 보이지만, `zrange(withscores=True)` 같은 고수준 메서드는 `protocol` 에 상관없이 예전 형태(튜플 목록) 를 돌려준다. `protocol=3` 을 명시해야 RESP3 형태(`[[member, score], …]`). `execute_command` 는 변환 없이 와이어 형태 그대로라 기본 클라이언트에서 `ZRANGE … WITHSCORES` 가 중첩 배열로 온다. `lib-name=redis-py lib-ver=8.2.1` 을 서버에 알린다.
- **redis-cli** 는 기본 RESP2 로 붙는다 (`test_redis_cli_in_container_speaks_resp2`). `CLIENT INFO` 에 `resp=2`.
- **DB 번호** (`test_databases_are_separate_keyspaces`): `SELECT n` 은 **연결 상태** 다. DB 끼리 키 공간이 분리되고 `INFO keyspace` 는 키가 있는 DB 만 보여준다. 16 이상은 `DB index is out of range`. 클러스터는 DB 0 만 쓴다 (12장).
- **단일 스레드** (`test_single_thread_one_slow_command_blocks_everyone`): 한 연결의 `DEBUG SLEEP 0.5` 동안 다른 연결의 `PING` 도 0.5초 가까이 기다린다. `io-threads` 는 소켓 읽기/쓰기만 나눈다 (`io_threads_active 0`). 느린 명령(`KEYS`, 큰 컬렉션 삭제, Lua) 이 전체 지연으로 번지는 이유.
- **설정** (`test_default_config_values`): `CONFIG GET *` 로 전부 본다. 기본 `save 3600 1 300 100 60 10000`(RDB), `appendonly no`, `maxmemory 0` + `noeviction`, `hz 10`. `CONFIG SET` 은 값을 검증하고 기동 전용 설정(`databases`) 은 거부한다.
- **바이너리 안전** (`test_key_naming_and_binary_safety`): 키/값은 길이 접두 벌크라 `\x00`, `\r\n` 이 들어가도 된다. `decode_responses=True` 클라이언트는 utf-8 디코드를 하므로 바이너리 값엔 bytes 클라이언트(`rb`) 를 쓴다. 한글은 utf-8 바이트로 저장돼 `STRLEN` 이 바이트 수(6) 다. 키 이름은 관례상 `app:type:id` 처럼 `:` 로 구분한다.

## 실습 순서
```bash
cd redis
docker compose up -d --wait                       # 단일 노드
uv sync && uv run pytest tests/test_00_setup.py -v
docker exec -it learn-redis redis-cli             # 컨테이너 안 CLI (RESP2)
docker exec learn-redis redis-cli info server | head
docker exec learn-redis redis-cli module list
printf 'PING\r\nHELLO 3\r\n' | nc 127.0.0.1 16379  # 와이어 직접 보기
docker compose down -v
```

## 헷갈렸던 점 / 함정
- 호스트 포트는 6379 대신 16379 다 (이 머신에 다른 서비스가 많다). 서버는 매핑을 모르므로 `INFO` 의 `tcp_port` 는 6379.
- `enable-debug-command` 는 기본 `no` 라 `DEBUG SLEEP/RELOAD/OBJECT` 가 막힌다. 학습용으로 설정 파일에서 켰다. 운영에선 끈 채로 둔다.
- redis-py 의 `client_info()` 는 `resp`, `db` 같은 필드를 문자열로 준다 (`"3"`). `db` 만 int. 숫자 비교 전에 타입을 본다.
- `execute_command("COMMAND", "COUNT")` 는 redis-py 가 `COMMAND` 응답을 파싱하는 콜백에 걸려 `TypeError` 가 난다. `r.command_count()` 를 쓴다.
- `executable` 이 `/data/redis-server` 로 나오는 건 작업 디렉터리(`dir /data`) 기준 상대 경로를 그대로 보여주기 때문이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: redis-py 8 이 "레거시 응답 형태" 를 유지한다니 `execute_command` 로 보낸 명령도 RESP2 처럼 평탄한 배열로 올 것이다.
  **실제**: 고수준 메서드만 변환한다. `execute_command("ZRANGE", …, "WITHSCORES")` 는 기본 클라이언트(RESP3) 에서 `[["a", 1.0], …]`, `protocol=2` 에서 `["a", "1", …]`. 와이어 프로토콜이 응답 형태를 정한다. (`test_redis_py_8_uses_resp3_on_the_wire_but_legacy_shapes`)
- **오해**: `HELLO` 응답은 redis-py 가 항상 dict 로 준다.
  **실제**: RESP2 연결에선 서버가 map 을 평탄한 배열로 보내고 redis-py 도 그대로 둔다. `dict(zip(h[::2], h[1::2]))` 로 바꿔야 한다. (같은 테스트)
- **오해**: `CLIENT INFO` 의 `resp` 는 정수다.
  **실제**: 문자열 `"3"`. (같은 테스트)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- RESP 프로토콜: https://redis.io/docs/latest/develop/reference/protocol-spec/
- HELLO: https://redis.io/docs/latest/commands/hello/
- Docker 이미지/설정 파일: https://redis.io/docs/latest/operate/oss_and_stack/install/install-stack/docker/
- Redis 8.0 "One Redis"(모듈 내장): https://redis.io/docs/latest/develop/whats-new/8-0/
- redis-py 연결/프로토콜: https://redis.readthedocs.io/en/stable/examples/connection_examples.html
- redis-py 8.0.0 릴리스 노트(RESP3 기본): https://github.com/redis/redis-py/releases/tag/v8.0.0
- CONFIG: https://redis.io/docs/latest/commands/config-set/
