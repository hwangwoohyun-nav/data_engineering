# 06. Pub/Sub, keyspace notification, client-side caching

**한 줄 요약**: Pub/Sub 은 **at-most-once** 다. 발행 순간 연결돼 있는 구독자의 출력 버퍼에 넣고 끝이며, 끊겼던 구독자가 돌아와도 그 사이 메시지는 없다(필요하면 Streams). keyspace notification 과 client tracking(RESP2 모드) 은 이 Pub/Sub 위에 얹혀 있어 같은 한계를 가진다. 느린 구독자는 `client-output-buffer-limit pubsub` 에 걸려 서버가 끊는다.

## 핵심 개념

### Pub/Sub 의미론
- `PUBLISH ch msg` 반환값 = 전달된 **구독 수**(채널 구독 + 패턴 구독). 구독자가 없으면 0 이고 메시지는 사라진다.
- 같은 클라이언트가 채널(`SUBSCRIBE foo`) 과 패턴(`PSUBSCRIBE f*`) 둘 다 맞으면 `message` 와 `pmessage` 로 **두 번** 받는다.
- 채널은 키 공간·DB 번호와 무관(db 3 에서 발행 → db 0 구독자가 받음). 스코프가 필요하면 채널 이름에 접두사.
- 구독 연결은 RESP2 에선 `(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET` 만 보낼 수 있다(`GET` → `Can't execute 'get'`). RESP3 는 push 와 reply 가 구분되므로 같은 연결에서 아무 명령이나 가능. `PING` 응답도 `pong` 메시지 형태.
- `PUBSUB CHANNELS/NUMSUB/NUMPAT`, sharded 는 `SHARDCHANNELS/SHARDNUMSUB`.
- **Sharded Pub/Sub (7.0)**: `SSUBSCRIBE`/`SPUBLISH` 는 채널을 키처럼 슬롯에 매핑해 그 샤드 안에서만 전파(클러스터 버스 부하 감소, 12장). 일반 `PUBLISH` 와는 별개 네임스페이스라 `PUBLISH` 한 메시지는 `SSUBSCRIBE` 구독자에게 안 간다.
- 끊겼다 돌아온 구독자: 그 사이 발행분은 **없다**. redis-py `PubSub` 은 연결이 끊기면 조용히 재접속·재구독하므로 유실을 눈치채기 어렵다.

### 느린 구독자
- `client-output-buffer-limit pubsub 32mb 8mb 60`(기본): 구독자가 읽지 않아 출력 버퍼가 hard 32 MB 를 넘거나 soft 8 MB 를 60 초 넘기면 **서버가 연결을 끊는다**. `INFO stats` 의 `client_output_buffer_limit_disconnections` 가 오르고 로그에 `scheduled to be closed ASAP for overcoming of output buffer limits`. 테스트: 1 MB 로 줄이고 2 MB 메시지 6 개 → 끊김, 구독자는 1 개만 받음.
- 커널 소켓 버퍼에 들어간 만큼은 전달되므로 작은 메시지로는 한도에 안 걸린다.

### Keyspace notifications
- 기본 꺼짐(`notify-keyspace-events ""`). `CONFIG SET notify-keyspace-events KEA`: `K` `__keyspace@<db>__:<key>` 채널에 이벤트명, `E` `__keyevent@<db>__:<event>` 채널에 키 이름. `A` = `g$lshztdxe`(`m` miss, `n` new, `o` overwritten, `c` type_changed 는 제외, 따로 켜야). `K` 나 `E` 중 하나는 필수.
- 명령 → 이벤트: `SET … PX` 는 `set` + `expire`, `HSET` `hset`, `HEXPIRE` `hexpire`, 필드 만료 `hexpired`, 마지막 필드가 만료돼 키가 사라지면 `del` 까지. **실제로 바뀐 경우만**(`SREM` 없는 멤버 → 없음).
- **`expired` 는 TTL 이 0 이 되는 순간이 아니라 서버가 실제로 지울 때**(접근 시 lazy, 또는 active expire cycle) 발생한다. 접근 없는 150 ms 키는 약 200 ms 뒤에 왔고, 접근 없는 2 만 개도 1 초 안에 전부 왔다(07장에서 active expire 자세히).
- Pub/Sub 위에 있으므로 fire-and-forget. 클러스터에선 노드별 이벤트(브로드캐스트 안 됨, 노드마다 구독).
- **8.8 subkey notifications**: `S`(`__subkeyspace@db__:key` → `hset|2:f1,2:f2`), `T`(`__subkeyevent@db__:event` → `<len>:key|<len>:field,…`), `I`, `V` 플래그 + 타입 플래그 `h`/`s` 를 같이 켜야 한다. 해시 필드/셋 멤버 단위로 어떤 서브키가 바뀌었는지(만료 포함) 알려 준다. 길이 접두사 인코딩이라 구분자 포함 이름도 안전.

### Client tracking (server-assisted client-side caching)
- `CLIENT TRACKING ON [REDIRECT id] [BCAST] [PREFIX p …] [OPTIN|OPTOUT] [NOLOOP]`. 기본 모드: 읽기 명령에 등장한 키를(존재하지 않아도, `MGET` 의 키 전부) 서버가 **Invalidation Table** 에 기억하고, 누가 수정/만료/evict 하면 무효화 메시지(키 배열, `FLUSHDB` 는 null). 한 번 무효화된 키는 다시 읽기 전까지 추적 안 함. `EXPIRE` 같은 메타 변경도 무효화.
- 전달 경로: RESP3 는 같은 연결에 `>2 invalidate [keys]` push(다음 응답을 읽을 때 앞에 끼어 처리됨, redis-py `set_invalidation_push_handler`). RESP2 는 `REDIRECT <client id>` 로 `__redis__:invalidate` 를 구독한 다른 연결로(실제 Pub/Sub 이 아니라 그 연결에만 보내는 트릭). 리다이렉트 대상이 끊기면 `CLIENT TRACKINGINFO` flags 에 `broken_redirect`(RESP3 엔 `tracking-redir-broken` push).
- `BCAST [PREFIX]`: 서버 메모리 0, 접두사 테이블로 "접두사에 맞는 키가 바뀌면 전부 알림"(읽지 않은 키도). 접두사끼리 겹치면 에러(`overlaps`), `PREFIX` 는 `BCAST` 없이는 불가(redis-py 는 `DataError` 로 먼저 거름). 모드를 바꾸려면 OFF 후 다시 ON.
- `OPTIN`: `CLIENT CACHING YES` 바로 다음 명령만 추적(MULTI/스크립트면 전체). `OPTOUT`: 기본 추적, `CLIENT CACHING NO` 로 제외. `NOLOOP`: 내가 쓴 키는 알리지 않음 — 단 **추적은 풀리므로** 다시 읽어야 다음 무효화를 받는다.
- 서버 메모리 상한 `tracking-table-max-keys 1000000`: 넘치면 오래된 키를 "수정된 셈" 치고 무효화 메시지를 보내 비운다.
- 레이스: 두 연결 모드에서 `GET` 응답보다 무효화가 먼저 올 수 있어 캐시 채우기 전에 placeholder 를 두는 패턴. 연결이 끊기면 로컬 캐시를 전부 비운다.
- **redis-py `CacheConfig`**: `Redis(protocol=3, cache_config=CacheConfig(max_size=10000, eviction_policy=LRU))`. RESP2 면 `Client caching is only supported with RESP version 3`. `GET` 3 번에 서버 `cmdstat_get.calls` 는 1 만 오르고, 다른 클라이언트가 바꾸면 다음 읽기는 서버로 간다. `HRANDFIELD` 같은 비결정적 명령·확률/시계열/FT.* 는 캐시하지 않음. `r.get_cache()` 로 `size`/`collection` 확인. 풀의 연결 하나라도 끊기면 캐시 전체 flush.

## 헷갈렸던 점 / 함정
- "구독자가 잠깐 끊겼다 돌아오면?" → 없다. 재구독해도 과거 메시지는 못 받는다. 신뢰성이 필요하면 Streams(04~05장).
- redis-py `PubSub` 은 만든 `Redis` 객체가 GC 되면(풀 close) 연결이 끊기고 다음 명령에서 재접속·재구독한다. 테스트에서 "GET 이 에러 대신 subscribe 확인을 돌려주는" 괴현상의 원인이었다. 클라이언트 객체를 붙잡아 둘 것.
- redis-py 첫 `get_message` 는 구독 확인 전엔 기다리지 않고, 연결 시 재구독으로 확인 메시지가 2 개 올 수 있다 — 확인 개수를 세지 말 것.
- RESP2 구독 연결에서 `CLIENT ID` 도 막힌다. REDIRECT 용 ID 는 구독 **전에** 읽어 둔다.
- `OPTIN`/`NOLOOP` 테스트에서 같은 키를 다른 추적 연결이 읽었다면 그쪽 무효화가 섞인다 — 키 분리.
- 출력 버퍼 한도는 구독자뿐 아니라 복제본(`slave 256mb 64mb 60`) 에도 있다(10장).

## 오해 → 실제
- 오해: `client-output-buffer-limit` 에 걸리면 `INFO stats` 카운터가 바로 오르지 않을 수 있다(첫 시도에서 0) → 실제: 100 KB 메시지 20 개는 커널 소켓 버퍼로 바로 빠져나가 서버 버퍼가 1 MB 를 넘지 않았던 것. 2 MB 메시지로 넘기면 끊기고 카운터도 +1.
- 오해: RESP2 구독 연결에서 `GET` 은 redis-py `execute_command` 가 즉시 예외 → 실제: 보내기만 하고, 에러는 다음 `get_message` 에서 올라온다.
- 오해: `PREFIX` 없이 `BCAST` 가 아닌 모드에서 서버 에러 문구는 "Prefix can only be used with bcast" → 실제: 그건 redis-py 의 `DataError` 문구이고 서버는 `PREFIX option requires BCAST mode to be enabled`.

## 대응 테스트
- [tests/test_06_pubsub_notifications_tracking.py](../tests/test_06_pubsub_notifications_tracking.py)

## 참고
- https://redis.io/docs/latest/develop/pubsub/
- https://redis.io/docs/latest/develop/pubsub/keyspace-notifications/ , https://redis.io/docs/latest/develop/pubsub/subkeyspace-notifications/
- https://redis.io/docs/latest/develop/reference/client-side-caching/ , https://redis.io/docs/latest/develop/clients/client-side-caching/
- https://redis.io/docs/latest/commands/client-tracking/
