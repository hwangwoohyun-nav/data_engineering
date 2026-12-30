# 13. 클라이언트와 성능

**한 줄 요약**: Redis 는 명령 실행이 단일 스레드라 성능의 적은 "왕복 횟수" 와 "한 번에 오래 걸리는 명령" 둘이다. 파이프라인은 왕복을 줄이는 **전송 최적화일 뿐 트랜잭션이 아니고**(MULTI 없음, 다른 클라이언트 명령이 사이에 낀다), 느린 명령은 `SLOWLOG`(실행 시간만) 와 `LATENCY`(사건 단위) 로 찾고, 큰 키/핫 키는 `redis-cli --bigkeys/--memkeys/--keystats/--hotkeys` 와 8.6 `HOTKEYS` 로 찾는다. `KEYS`·큰 키 `DEL`·`DEBUG SLEEP` 같은 한 명령이 **모든 클라이언트** 를 그만큼 세운다(`SCAN`/`UNLINK` 로 쪼갠다).

## 핵심 개념

### 파이프라인: 왕복(RTT) 을 n 번 → 1 번
- 명령 2000 개를 하나씩 보내면 매번 응답을 기다리고, `pipeline(transaction=False)` 로 묶으면 한 번에 보내고 응답을 한 번에 받는다. loopback 에서도 **7~10 배**, 실제 네트워크(RTT 수백 µs~ms) 에선 그 이상.
- 파이프라인은 **트랜잭션이 아니다**: 서버는 그냥 연속된 명령으로 보고(`CLIENT INFO` 의 `multi=-1`), 사이에 다른 클라이언트 명령이 끼어들 수 있다. redis-py 기본 `pipeline()` 은 `transaction=True` 라 MULTI/EXEC 로 감싼다(08장). 서버 쪽 관측은 `CLIENT INFO` 의 `avg-pipeline-len-sum/cnt`(읽기 이벤트 하나당 처리한 명령 수).
- 너무 큰 파이프라인은 서버가 응답을 메모리에 쌓는다(`client-output-buffer-limit`). 1 만 건 안팎으로 끊어 보낸다.

### 연결 풀과 한도
- redis-py `Redis` 는 `ConnectionPool` 을 들고 명령마다 연결을 빌렸다 돌려준다. Pub/Sub 구독·블로킹 명령·MONITOR 는 연결을 **붙들고** 있으니 풀에서 사라진 셈이다. `max_connections` 를 넘으면 기본 풀은 기다리지 않고 바로 `MaxConnectionsError("Too many connections")`(ConnectionError 의 하위 클래스), `BlockingConnectionPool(timeout=)` 은 timeout 만큼 기다렸다 `No connection available`.
- 서버 쪽 한도 `maxclients`(기본 10000, 런타임 변경 가능): 넘친 연결은 `-ERR max number of clients reached` 를 받고 끊기며 `INFO stats` 의 `rejected_connections` 가 오른다. redis-py 는 이를 ConnectionError 로 올리고 기본 재시도(3회) 가 숨길 수 있다 → 관찰할 땐 `retry=Retry(NoBackoff(), 0)`.

### 블로킹 명령과 socket_timeout
- `BLPOP key 0.5` 는 서버가 0.5 초 뒤 `None` 을 준다. 클라이언트 `socket_timeout=1` 이 서버 timeout(3 초) 보다 짧으면 클라이언트가 먼저 `TimeoutError` 로 포기하고 연결을 **끊는다**(서버도 그때 블로킹을 푼다). 블로킹 명령을 쓰는 연결은 `socket_timeout=None` 이거나 서버 timeout 보다 길어야 한다.
- 관리자가 풀 수도 있다: `CLIENT UNBLOCK <id> [TIMEOUT|ERROR]` → 기본은 타임아웃처럼 `None`, `ERROR` 는 그 클라이언트가 `UNBLOCKED client unblocked via CLIENT UNBLOCK` 오류를 받는다. 막혀 있지 않으면 0. 막힌 클라이언트는 `CLIENT LIST` 의 flags `b`, `INFO clients` 의 `blocked_clients`.

### SLOWLOG: '실행' 시간만 잰다
- `slowlog-log-slower-than`(µs, 기본 10000, 0 = 전부, -1 = 끔), `slowlog-max-len`(기본 128, 링 버퍼). 항목은 id/시각/duration(µs)/command/client_address/client_name. 명령은 **인자 32 개, 인자당 128 바이트** 까지만 남고 `... (72 more bytes)`, `... (50 more arguments)` 로 잘린다.
- 재는 건 명령 실행 시간뿐이다. `DEBUG SLEEP 0.2` 뒤에 줄 선 `GET` 은 0.2 초를 기다렸지만 SLOWLOG 엔 없다 → SLOWLOG 는 **범인** 을 보여 주고, 피해자(응답이 늦은 평범한 명령) 는 클라이언트 쪽 지연이나 `LATENCY` 로 본다. 네트워크/큐 대기/응답 전송도 안 센다.

### LATENCY 모니터와 latencystats
- `latency-monitor-threshold <ms>`(기본 0 = 끔) 를 켜면 임계를 넘는 사건을 종류별(`command`, `fast-command`, `fork`, `expire-cycle`, `aof-*` …) 로 기록한다. `LATENCY LATEST` → `[event, 시각, 최근 ms, 최대 ms]`, `LATENCY HISTORY <event>` → 최근 160 개 `[시각, ms]`, `LATENCY RESET`, `LATENCY DOCTOR`(사람용 보고서, redis-py 는 `latency_doctor()` 를 일부러 구현하지 않아 `execute_command`).
- HISTORY 는 **초당 한 샘플** 이다: 같은 초에 일어난 사건은 하나로 합쳐지고 최대값만 남는다. 2 번 재웠는데 1 개만 보인 이유.
- 7.0+ `INFO latencystats` 는 명령별 지연 백분위(`latency_percentiles_usec_<cmd>: p50/p99/p99.9`, 시작 또는 `CONFIG RESETSTAT` 이후 누적), `INFO commandstats` 는 호출 수/총 µs/`usec_per_call`. 임계 없이 전체 분포를 보는 용도.

### 큰 키와 핫 키 찾기
- `redis-cli --bigkeys`: `SCAN` + `TYPE` + 타입별 길이(`STRLEN`/`LLEN`/`HLEN` …) 로 **원소 수** 기준 최대 키. `--memkeys`: `MEMORY USAGE` 로 **바이트** 기준(1 MB 문자열 = 1048613 바이트, 2 만 원소 리스트 = 76 KB). 7.4+ `--keystats`: 둘을 합쳐 Top 10 과 분포를 보고. 모두 SCAN 기반이라 서버를 안 막고 `--pattern`/`-i 0.1` 로 범위·속도를 조절한다.
- `redis-cli --hotkeys` 는 `OBJECT FREQ` 를 쓰므로 `maxmemory-policy` 가 **LFU** 여야 한다(카운터는 로그 스케일, 접근 300 번에 14~15). 8.6+ `HOTKEYS START METRICS <n> [CPU] [NET] [COUNT k] [SAMPLE ratio] [SLOTS …]` 는 서버가 키별 **CPU 시간(µs)** 과 **네트워크 바이트** 상위 k 를 직접 센다 → `HOTKEYS GET` 이 `by-cpu-time-us`/`by-net-bytes` 와 총계를 주고 `STOP`/`RESET`. 1 MB GET 200 번은 네트워크 1 위(200 MB), 2 만 원소 LRANGE 50 번은 CPU 1 위 — 핫 키의 정의가 "많이 불린 키" 만이 아니다.

### CLIENT 명령
- `CLIENT LIST|INFO`: id, name(`CLIENT SETNAME`), flags(`b` 블로킹, `O` MONITOR, `P` Pub/Sub, `N` 보통), `lib-name=redis-py`, `resp=3`, `cmd=client|id`(마지막 명령), `user`, `tot-net-in/out`, `omem`(출력 버퍼). 값은 **전부 문자열** 이다.
- `CLIENT KILL ID <id>`(또는 `ADDR`/`USER`/`TYPE`/`LADDR`/`SKIPME`) 는 연결을 끊을 뿐이고 redis-py 는 다음 명령에서 조용히 다시 연결한다(그 연결의 상태 — 선택한 DB, 구독, WATCH — 만 사라진다).
- `CLIENT PAUSE <ms> [WRITE|ALL]`: `WRITE` 는 쓰기 명령(과 만료/eviction 처리) 만 멈추고 읽기는 그대로 → 무중단 마스터 교체 때 쓴다. `CLIENT UNPAUSE` 로 즉시 해제.
- `CLIENT NO-TOUCH ON`: 이 연결의 읽기는 LRU/LFU 를 갱신하지 않는다(관리용 스캔·백업 도구가 eviction 순서를 망치지 않게). redis-py `client_no_touch("ON")`.

### 모두를 세우는 명령: KEYS, 큰 키 DEL, MONITOR
- 100 만 키에서 `KEYS learn:13:pop:9999*` 는 수십 ms 동안 전체 키 공간을 훑고 그동안 다른 클라이언트의 `PING` 도 그만큼 기다린다. `SCAN` 은 총 시간은 더 길지만(커서 왕복) 조각조각이라 다른 클라이언트가 끼어든다 → 운영 서버에서 KEYS 금지.
- 30 만 필드 해시 `DEL` 은 동기 해제로 수십 ms 막히고 `UNLINK` 는 1 ms 안에 돌아온 뒤 백그라운드 스레드가 지운다(`INFO memory` 의 `lazyfree_pending_objects`/`lazyfreed_objects`). `lazyfree-lazy-user-del yes` 면 DEL 도 UNLINK 처럼 동작(6.0+). `FLUSHALL`/`FLUSHDB` 도 같은 이유로 `ASYNC`(또는 `lazyfree-lazy-user-flush`).
- `MONITOR` 는 모든 클라이언트의 모든 명령을 그 연결로 복사한다(명령당 수십 바이트, `tot-net-out`/`omem` 으로 보인다). 처리량 저하는 loopback 2 만 건으로는 노이즈에 묻혔지만 트래픽이 큰 서버에서는 출력 버퍼와 CPU 를 먹으므로 짧게만 쓴다.

### io-threads 와 redis-benchmark
- `io-threads`(기본 1) 는 **immutable** 이라 재시작이 필요하고, 켜도 명령 실행은 메인 스레드다(네트워크 읽기/쓰기와 파싱만 나눈다). `INFO server` 의 `io_threads_active`.
- `redis-benchmark -q -n <건수> -t set,get -P <파이프라인 깊이> -c <동시 연결> -r <키 범위> --threads <벤치 스레드>` 가 `requests per second` 와 p50 을 준다. `-P 16` 이면 컨테이너 안 loopback 에서 수십만 rps.

## 헷갈렸던 점 / 함정
- redis-py 반환형: `BLPOP` 은 튜플 `(key, value)`, `CLIENT UNPAUSE`/`CLIENT NO-TOUCH` 는 `"OK"` 문자열(bool 아님), `client_no_touch` 의 인자는 `"ON"/"OFF"`, `CLIENT LIST`/`CLIENT INFO` 값은 모두 문자열(산술 전에 `int()`), `latency_doctor()` 는 `NotImplementedError`.
- `redis-cli --hotkeys` 는 LFU 정책에서만 동작하고 `OBJECT FREQ` 도 LFU 가 아니면 오류다. 정책을 LFU 로 바꾼 **뒤에** 만든/읽은 키만 카운터가 의미 있다.
- 블로킹 명령을 풀 안의 연결로 쓰면 그 연결이 묶여 `max_connections` 에 걸린다. 전용 연결 + `socket_timeout=None`.
- `maxclients` 를 현재 연결 수보다 작게 내려도 기존 연결은 끊기지 않고 새 연결만 거부된다.
- LATENCY 샘플은 초당 하나로 합쳐진다. 짧은 간격의 여러 사건을 세려면 SLOWLOG(건별) 를 본다.

## 오해 → 실제
- 오해: `DEBUG SLEEP 0.1` 을 두 번 하면 `LATENCY HISTORY command` 에 두 샘플이 남는다. → 실제: 같은 초에 일어난 사건은 하나로 합쳐져 **최대값만** 남는다(초당 1 샘플). 1 초 뒤에 다시 재워야 두 개가 된다.
- 오해: MONITOR 를 붙이면 2 만 건 벤치마크 처리량이 눈에 띄게 떨어진다. → 실제: loopback 에서는 실행 간 편차(43~81 만 rps) 가 MONITOR 영향보다 커서 차이를 못 쟀다. 비용은 MONITOR 연결의 출력 바이트(`tot-net-out`+`omem` ≥ 명령당 40 바이트) 로 확인했다.
- 오해: 핫 키 = 가장 많이 호출된 키. → 실제: `HOTKEYS` 는 CPU 시간과 네트워크 바이트를 따로 센다. 500 번 불린 작은 키는 둘 다 꼴찌였고, 200 번 GET 한 1 MB 문자열이 네트워크 1 위, 50 번 LRANGE 한 2 만 원소 리스트가 CPU 1 위였다.

## 테스트
- [tests/test_13_clients_performance.py](../tests/test_13_clients_performance.py)

## 참고
- https://redis.io/docs/latest/develop/use/pipelining/
- https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/
- https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency-monitor/
- https://redis.io/docs/latest/commands/slowlog-get/
- https://redis.io/docs/latest/commands/hotkeys-start/
- https://redis.io/docs/latest/commands/client-unblock/ , https://redis.io/docs/latest/commands/client-pause/ , https://redis.io/docs/latest/commands/client-no-touch/
- https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/benchmarks/
- https://redis.io/docs/latest/develop/tools/cli/ (`--bigkeys`/`--memkeys`/`--keystats`/`--hotkeys`)
- https://redis.io/docs/latest/commands/unlink/ , https://redis.io/docs/latest/commands/scan/
