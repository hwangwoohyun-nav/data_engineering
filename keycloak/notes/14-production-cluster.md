# 14. 운영: 프로덕션 모드, 프록시, 클러스터

**한 줄 요약**: `start`(prod) 는 dev 와 달리 **hostname 을 고정** 하고(HTTPS 가 아니면 `http-enabled=true` 를 명시), 프록시 뒤에서는 `proxy-headers=xforwarded` 로 X-Forwarded-* 를 믿는다. 여러 노드는 Infinispan 클러스터를 이루는데 26 의 기본 디스커버리는 **jdbc-ping**(DB 테이블 `jgroups_ping` 에 자기 주소를 적는다) 이라 멀티캐스트 없이 DB 만 공유하면 된다. 사용자 세션은 기본으로 DB 에 지속(persistent-user-sessions) 되므로 **노드가 죽어도 그 노드가 만든 세션은 안 잃는다**. compose `--profile cluster`: kc1/kc2 + nginx(:18195) + 전용 DB.

## 핵심 개념

### 프로덕션 모드와 hostname
- `KC_HOSTNAME=http://127.0.0.1:18195`(전체 URL), `KC_HTTP_ENABLED=true`, `KC_PROXY_HEADERS=xforwarded`, `KC_CACHE=ispn`, `KC_CACHE_STACK=jdbc-ping`. `kc.sh show-config` 에 `(ENV)` 출처로 보인다. `start` 는 기동 때 build 를 겸한다(`--optimized` 면 미리 build).
- 어느 경로(프록시, 노드 직접 18191/18192) 로 물어도 discovery 의 `issuer`/엔드포인트는 고정 hostname 이고, 노드 직접 `/admin/` 은 hostname 으로 리다이렉트된다. 로그인 폼 action 도 고정 hostname. → 13장의 "다른 Host 로 refresh → Invalid token issuer" 가 사라진다.
- `/health/*`, `/metrics` 는 관리 포트(9000) 에만 있고 8080 에선 404.

### 프록시 (nginx)
- `upstream` 라운드로빈, `proxy_set_header X-Forwarded-For/Proto/Host/Port`, `proxy_next_upstream error timeout http_502 http_503 http_504`. 이벤트의 `ipAddress` 가 nginx 가 아니라 클라이언트(172.26.0.1) 인 것으로 X-Forwarded-For 신뢰를 확인.
- nginx 는 **POST 같은 비멱등 요청을 재시도하지 않는다**(`non_idempotent` 를 주지 않는 한). 롤링 재시작 중 GET(discovery) 은 전부 200 이지만 introspection POST 는 기동 중 노드의 503 이 그대로 샌다.
- 워커가 여럿이면 `upstream` 에 `zone` 이 없을 때 워커마다 라운드로빈 상태가 따로라 한산할 땐 늘 1번 서버로 간다.

### 클러스터와 세션
- `jgroups_ping`(address, cluster_name=ISPN, ip, coord, last_update) 에 멤버가 보이고 `vendor_cluster_size` 메트릭이 2. 로그 `JGroups JDBC_PING discovery enabled`, `ISPN000094: Received new cluster view … (2)`. `docker kill` 된 노드의 행은 바로 안 지워진다(뷰는 1 로 줄어든다).
- kc1 에서 로그인 → kc2 에서 code 교환 → 두 노드 모두 introspection active. 세션은 `offline_user_session` 테이블(persistent sessions 는 이 테이블을 재사용, `offline_flag`) 에도 있다.
- kc1 kill 뒤: refresh/introspect 가 kc2 에서 되고, 관리 API 의 세션 목록에도 남고, SSO 쿠키로 kc2 에서 폼 없이 code 를 받는다(같은 sid). nginx 는 kc1 실패를 보고 kc2 로 넘긴다(`X-Served-By: kc1, kc2`). kc1 이 돌아오면(10~20초) 클러스터 뷰 2, 되살아난 kc1 도 같은 세션을 본다.
- introspection 은 aud 에 자기 클라이언트가 있어야 active 다(04장; 없으면 `Client 'app' is not in the token audience`).

### 메트릭·로깅·DB
- 관리 포트 `/metrics`: `http_server_requests_seconds_count{uri="/realms/{realm}/protocol/{protocol}/token"}`, `jvm_*`, `agroal_*`(DB 풀), `vendor_cluster_size`, `vendor_jgroups_*`, `cache_*`. `KC_EVENT_METRICS_USER_ENABLED=true` 면 `keycloak_user_events_total{event="login",error="",realm=…}`; **LOGIN_ERROR 는 `event="login"` + `error="invalid_user_credentials"`** 로 센다. 카운터는 노드별(프록시가 나눈 만큼) 이고 재시작하면 0 부터.
- `KC_LOG_CONSOLE_OUTPUT=json`(kc2) 이면 한 줄 JSON(timestamp/level/loggerName/message/mdc). `KC_LOG_LEVEL=info,org.keycloak.events:debug` 로 성공 이벤트도 DEBUG 로 찍힌다(오류 이벤트는 원래 WARN).
- Liquibase: `databasechangelog` 200+ 행, `databasechangeloglock` 은 id 1(기본) 과 1000(Keycloak 커스텀) 두 행 → 두 노드가 동시에 마이그레이션하지 않는다. 백업은 `pg_dump -Fc` → `pg_restore` 로 다른 DB 에 복원(realm 수 일치).

## 헷갈렸던 점 / 함정
- Keycloak 이미지엔 curl 이 없어 healthcheck 는 bash `/dev/tcp` 로 관리 포트를 읽는다. compose anchor(`<<: *kc-node`) 로 노드를 복제하고 env 도 anchor 로 합친다.
- `docker restart` 중 nginx 가 503 을 그대로 주는 건 POST 뿐이다. 운영에선 재시작 전에 upstream 에서 빼거나(graceful drain) 클라이언트가 재시도해야 한다.
- 이벤트 메트릭은 삭제된 realm 의 행도 남는다. `metric()` 은 라벨을 다 맞춰야 한다(error="" 를 안 주면 오류 행이 먼저 잡힌다).

## 오해 → 실제
- 오해: 노드가 죽으면 그 노드가 만든 세션은 사라진다 → 실제: 26 은 세션을 DB 에 지속하고 캐시도 분산이라 다른 노드가 그대로 이어받는다.
- 오해: `proxy_next_upstream` 이면 어떤 요청이든 다른 노드로 재시도된다 → 실제: POST 는 재시도하지 않는다.
- 오해: LOGIN_ERROR 는 `event="login_error"` 메트릭 → 실제: `event="login"` 에 `error` 라벨.
- 오해: jgroups_ping 은 항상 살아 있는 멤버만 → 실제: kill 된 노드 행이 남는다.

## 대응 테스트
- [tests/test_14_production_cluster.py](../tests/test_14_production_cluster.py), nginx 설정 [config/nginx-cluster.conf](../config/nginx-cluster.conf)

## 참고
- https://www.keycloak.org/server/configuration-production (프로덕션 체크리스트)
- https://www.keycloak.org/server/hostname (hostname v2)
- https://www.keycloak.org/server/reverseproxy (proxy-headers)
- https://www.keycloak.org/server/caching (ispn, jdbc-ping, 지속 세션)
- https://www.keycloak.org/observability/event-metrics, https://www.keycloak.org/server/logging
- https://www.keycloak.org/server/db (마이그레이션/백업)
