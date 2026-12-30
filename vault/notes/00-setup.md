# 00 환경과 아키텍처: dev vs server 모드, init/unseal, barrier

한 줄 요약: **Vault 는 디스크에 암호문만 두고, 그걸 풀 barrier 키를 메모리에만 들고 있는 HTTP 서버다.** 켜면(또는 `operator seal` 하면) barrier 키가 없는 "봉인" 상태라 `sys/seal-status`·`sys/health`·`sys/init`·`sys/unseal` 말고는 전부 503 이고, Shamir 조각을 임계만큼 넣어야 키를 복원해 열린다. CLI·hvac·curl 은 전부 같은 `/v1/<path>` HTTP 호출이다.

대응 테스트: [tests/test_00_setup.py](../tests/test_00_setup.py) (9개)

## 핵심 개념

### dev 모드 vs server 모드
| | `vault server -dev` | `vault server -config=…` (이 레포) |
|---|---|---|
| 저장소 | inmem (프로세스 죽으면 전부 소실) | 설정 파일의 `storage` (여기선 raft `/vault/file`) |
| 기동 직후 | init + unseal 완료, Shamir 1/1, unseal 키·루트 토큰을 stdout 에 출력 | **uninitialized + sealed** (health 501) |
| 기본 마운트 | `secret/` 에 KV v2 가 미리 있다 | `secret/` 없음. `sys/`·`identity/`·`cubbyhole/` 와 auth `token/` 만 |
| 루트 토큰 | `-dev-root-token-id` 로 고정 가능 | `operator init` 응답에 딱 한 번 |
| 용도 | 학습/테스트 | 실제 운영 (TLS 는 켜야 한다. 여기선 `tls_disable = true`) |

`storage "inmem"` 으로 server 모드를 띄우면 dev 모드의 저장소만 흉내 낼 수 있다: 재시작하면 다시 uninitialized(501) 다 (`test_inmem_server_restart_loses_everything`).

### 수명 주기: init → unseal → (seal) → unseal
```
uninitialized/sealed ──operator init──▶ initialized/sealed ──unseal ×임계──▶ active
   health 501                             health 503            ▲              health 200
                                                                └── operator seal (sudo) ──┘
```
- `operator init -key-shares=3 -key-threshold=2` (= `PUT sys/init`): **barrier 키(root key) 를 Shamir 로 3 조각 내고 2 조각이면 복원**. 응답에 조각 3개와 루트 토큰(`hvs.…`) 이 온다. 두 번 init 은 `Vault is already initialized` 로 거부.
- unseal 은 조각을 하나씩 `PUT sys/unseal` 로 넣는다. `progress` 가 오르고 임계에 닿으면 `sealed: false`. 같은 조각을 또 넣으면 **오류 없이 무시**된다(progress 그대로). `-reset` 으로 모은 조각을 버릴 수 있다.
- 봉인 중엔 루트 토큰이 있어도 `{"errors":["Vault is sealed"]}` 503. 즉 "토큰" 은 barrier 가 열린 뒤에야 의미가 있다.
- `operator seal`(= `PUT sys/seal`, sudo 필요) 은 메모리의 barrier 키를 버린다. 데이터는 그대로이므로 다시 unseal 하면 쓴 비밀이 그대로 있다. **재시작 = 봉인** 이다 (11장 auto-unseal 이 이걸 푼다).

### health 상태 코드 (`GET sys/health`, 인증 불필요)
| 코드 | 상태 |
|---|---|
| 200 | initialized, unsealed, active |
| 429 | unsealed standby (10장 HA) |
| 472 | DR secondary active (Enterprise) |
| 473 | performance standby (Enterprise) |
| 501 | **not initialized** |
| 503 | **sealed** |

`?sealedcode=200&uninitcode=200&standbyok=true` 처럼 쿼리로 코드를 바꿀 수 있어서 compose healthcheck 는 "프로세스가 떴는지" 만 본다 (`docker-compose.yml`). 응답 JSON 에 `replication_performance_mode`/`replication_dr_mode` 가 `disabled` 로 오는데 이건 Enterprise 복제 기능이다.

### barrier: 디스크엔 무엇이 있나
raft 저장소는 `/vault/file/vault.db`(FSM, bolt) 와 `/vault/file/raft/raft.db`(로그) 다. `strings` 로 뒤져 보면:
- **비밀 값, KV 키 이름, 마운트 경로 이름(`learn-00-…`) 은 어디에도 없다.** 마운트 테이블(`core/mounts`) 자체가 barrier 안이라 마운트 이름도 암호문이다.
- 반면 **저장소 키(경로) 는 평문**이다: `core/mounts`, `core/keyring`, `sys/policy/default`, `sys/token/accessor/<sha>`, `logical/<mount uuid>/…`. barrier 는 값만 암호화한다.
- KV v2 는 자기 경로마저 salt 해시로 바꿔 둔다: `logical/<uuid>/<uuid>/versions/<hash>`, `metadata/<hash>`. 그래서 비밀 "이름" 도 경로에 안 남는다.
- 평문으로 보이는 설정 몇 개: `core/seal-config` 의 `{"type":"shamir","secret_shares":3,"secret_threshold":2,…}`, 클러스터 이름, raft 노드 id. 이것들은 unseal 전에 읽어야 하니 당연히 밖에 있다.

### CLI = API = hvac
- 전부 `http://…/v1/<path>` + `X-Vault-Token` 헤더다. `vault kv put -mount=m db user=app` ≡ `POST /v1/m/data/db` ≡ `hvac …secrets.kv.v2.create_or_update_secret(mount_point="m", path="db")`.
- `-output-curl-string` 은 실행하지 않고 같은 요청의 curl 명령을 보여준다. 토큰은 `$(vault print token)` 으로 가린다. `X-Vault-Request: true` 헤더도 붙는데 이건 프록시가 Vault 요청임을 알게 하는 표식이다. 단 `kv` 명령은 v1/v2 판별용 preflight(`sys/internal/ui/mounts/<path>`) 를 먼저 보내므로 토큰 없이 `-output-curl-string` 을 쓰면 "preflight 실패" 로 거부된다.
- `-format=json` 은 API 응답 구조(`request_id`/`lease_id`/`renewable`/`lease_duration`/`data`) 그대로다.
- `vault read m/db` 는 경로 변환이 없다. KV v2 를 이렇게 읽으면 **rc 0 인데 값은 없고 경고만** 온다("Invalid path for a versioned K/V secrets engine"). 스크립트에서 `vault read` 의 종료 코드만 믿으면 조용히 빈 값을 쓰게 된다.
- 토큰 출처: `VAULT_TOKEN` 환경 변수 → 토큰 헬퍼(`~/.vault-token`, `vault login` 이 쓴다). 둘 다 없으면 `permission denied`.
- 설정 파일 내용은 `GET sys/config/state/sanitized` 로 본다 (listener/storage/api_addr/disable_mlock; `ui` 같은 몇몇 키는 안 온다).

### 인증 오류의 모양
- 토큰 없음·틀림 모두 **403 `permission denied`** (틀린 토큰은 `invalid token` 이 추가). 경로 존재 여부(404) 는 권한 있는 토큰에게만 보인다 → 경로를 추측해 뒤지는 걸 막는다.
- hvac 는 403 을 `hvac.exceptions.Forbidden`, 400 을 `InvalidRequest`, 그 외를 `VaultError` 로 바꾼다. 상태 코드/헤더를 그대로 보려면 requests (`conftest.raw`).

## 헷갈렸던 점 / 함정
- `sys/`, `cubbyhole/`, `identity/` 는 `cannot unmount` 로 못 지운다.
- 컨테이너(Alpine) 의 busybox `grep -a` 는 bolt 파일의 긴 바이너리 "줄" 에서 매치를 놓친다. 디스크 검사는 `strings -n 6 … | grep`.
- 2.x 는 raft 저장소에 `disable_mlock` 을 명시하지 않으면 기동 거부한다 (`config/main/vault.hcl`).
- 임시 서버 실험(`vault server -config=…`, inmem) 은 호스트 CLI 바이너리로 띄우면 메인 컨테이너의 봉인을 건드리지 않아도 된다.

## 오해 → 실제
- 오해: 토큰 없는 요청은 400 `missing client token` 이다. → 실제: 토큰이 없어도 **403 `permission denied`**. 틀린 토큰과 같은 코드라 "토큰이 빠졌는지" 는 응답으로 구분 못 한다.
- 오해: 같은 unseal 조각을 두 번 넣으면 오류가 난다. → 실제: 오류 없이 무시되고 `progress` 만 그대로다.
- 오해: `vault read <mount>/<key>` 로 KV v2 를 읽으면 "No value found" 로 실패(rc 2)한다. → 실제: **rc 0** 에 stdout 비고 stderr 경고만. 종료 코드로 실패를 못 잡는다.
- 오해: 저장소 경로 접두사 `logical/<uuid>/` 가 안 보인다(처음 grep 결과). → 실제: busybox `grep -a` 문제였고 `strings` 로 보면 경로는 평문이다. 값만 암호문.

## 참고
- 아키텍처/seal: https://developer.hashicorp.com/vault/docs/concepts/seal
- 서버 설정: https://developer.hashicorp.com/vault/docs/configuration
- dev 모드: https://developer.hashicorp.com/vault/docs/concepts/dev-server
- `sys/health`: https://developer.hashicorp.com/vault/api-docs/system/health
- `sys/init` / `sys/unseal` / `sys/seal`: https://developer.hashicorp.com/vault/api-docs/system/init , https://developer.hashicorp.com/vault/api-docs/system/unseal
- 통합 저장소(raft): https://developer.hashicorp.com/vault/docs/configuration/storage/raft
- CLI 전역 플래그(`-output-curl-string`, `-format`): https://developer.hashicorp.com/vault/docs/commands
