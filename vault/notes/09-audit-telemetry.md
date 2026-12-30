# 09 감사 로그와 텔레메트리

한 줄 요약: **감사 장치(audit device) 가 하나라도 켜져 있으면 Vault 는 "기록에 성공한 뒤에만" 요청을 처리한다.** 모든 장치가 실패하면 비밀 읽기는 물론 `lookup-self`·`sys/audit` 조회까지 500 `internal error` 로 멈춘다(의도된 fail-closed). 로그엔 토큰·accessor·비밀값이 HMAC-SHA256 으로 남고, `sys/audit-hash` 로 "이 값이 저 HMAC 인가" 를 대조한다. 메트릭은 `sys/metrics?format=prometheus`, 서버 로그 스트림은 `sys/monitor`.

대응 테스트: [tests/test_09_audit_telemetry.py](../tests/test_09_audit_telemetry.py) (9개; file 장치는 컨테이너 `/vault/logs/`, socket 장치는 호스트 수신기 `host.docker.internal:<port>`)

## 핵심 개념

### 엔트리 구조
요청마다 `type: request` 와 `type: response` 두 줄(JSON). 평문으로 남는 것: `time`, `request.id`(= 응답의 `request_id`), `path`, `operation`, `mount_type`, `remote_address`, `auth.policies`/`display_name`/`token_type`, 오류 문자열(`error: "1 error occurred: permission denied"`). HMAC 으로 남는 것: `auth.client_token`, `auth.accessor`, 요청/응답 `data` 의 **문자열 값 전부**(비밀이 아닌 `created_time` 도). **숫자/불리언은 HMAC 대상이 아니다**(`version: 1` 그대로). 403 도, 틀린 토큰도 전부 남는다(감사 로그는 "누가 뭘 시도했나" 의 기록).

### HMAC 대조
`sys/audit-hash/<device>` 에 `input` 을 주면 그 장치의 salt 로 HMAC 해 준다 → 로그의 `hmac-sha256:…` 과 같으면 그 값이다. 유출 의심 토큰/비밀이 로그 어디에 쓰였는지 찾을 때 쓴다. salt 는 장치마다 달라 장치 간 값은 다르다.

### 장치 옵션
| 옵션 | 효과 |
|---|---|
| `file_path` | file 장치. 로그 로테이션은 외부(SIGHUP 으로 파일 재오픈) |
| `address`, `socket_type`, `write_timeout` | socket 장치. **등록 시점에 테스트 메시지를 보내므로 수신기가 먼저 떠 있어야 한다**(없으면 400 `audit backend failed test message … connection refused`) |
| `elide_list_responses=true` | LIST 응답의 `keys` 를 목록 대신 **개수**로 (큰 LIST 로 로그 폭주 방지) |
| `hmac_accessor=false` | accessor 를 평문으로(토큰 추적용). 토큰 자체는 계속 HMAC |
| `log_raw=true` | 전부 평문. 그 장치 파일에만 평문이 생기고 다른 장치는 그대로 |
| 마운트 tune `audit_non_hmac_request_keys`/`audit_non_hmac_response_keys` | 그 마운트의 특정 키만 평문(메타데이터를 로그에서 바로 보려고) |

### fail-closed
- 장치 중 일부만 실패: 서버 로그에 `audit: log request underlying pipeline error(s)` 만 남고 요청은 **성공**(하나만 성공하면 된다).
- 전부 실패: 서버 로그 `core: failed to audit response … event not processed by enough 'sink' nodes`, 클라이언트는 500 `{"errors":["internal error"]}`. 인증이 필요 없는 `sys/health`/`sys/seal-status` 는 감사 대상이 아니라 계속 200 → 헬스체크는 멀쩡한데 모든 API 가 죽는 모양새.
- 마지막 장치를 끄는 요청은 "요청 감사" 는 성공, "응답 감사" 는 실패 → 500 이 돌아오지만 장치는 이미 꺼져 있다(장치 상태로 확인). 끊긴 TCP 연결에 대한 첫 write 는 커널 버퍼가 받아 주므로 204 가 올 때도 있다.
- 수신기가 돌아오면 Vault 가 자동 재연결해 바로 복구된다. 따라서 감사 장치는 **둘 이상**(file + 원격) 두고, 디스크 가득 참/수신기 다운을 모니터링한다.

### 텔레메트리
- `sys/metrics?format=prometheus`: listener 의 `telemetry { unauthenticated_metrics_access = true }` 면 토큰 없이 긁는다(형식과 무관하게 `sys/metrics` 전체가 무인증). JSON(기본) 은 `vault.core.active` 처럼 점 표기, Prometheus 는 밑줄.
- 리더 여부는 `vault_core_active{cluster="…"} 1`(unsealed 게이지는 따로 없다). `vault_core_mount_table_num_entries{type=…}`, `vault_expire_num_leases`, `vault_barrier_get_count`, `vault_runtime_alloc_bytes` 등. `vault_token_count_by_policy` 같은 **usage gauge 는 `usage_gauge_period`(기본 10m) 마다 모이므로 시작 직후엔 없다**.
- `sys/internal/counters/entities`(엔터티 수), `counters/config`(activity log; CE 기본 `default-disabled`, 켜면 월별 클라이언트 수). `counters/tokens` 는 404(제거), `counters/requests` 는 "removed".
- `sys/host-info`(cpu/disk/host/memory), `sys/in-flight-req`(지금 처리 중인 요청, 자기 자신 포함).
- `sys/monitor?log_level=info&log_format=json`: 서버 로그를 chunked 스트림으로. 비밀 읽기 같은 정상 요청은 (debug 에도) 로그가 없고 마운트/언마운트·lease revoke·오류가 남는다.

## 헷갈렸던 점 / 함정
- 모듈 안 다른 테스트가 켜 둔 장치(elide) 가 살아 있어 "모든 장치 실패" 가 안 됐다. 테스트는 현재 켜진 장치를 전부 모아서 끄고 되돌린다.
- requests 의 `Response` 는 4xx/5xx 면 falsy 다 → `wait_for` 에 그대로 돌려주면 "아직" 으로 본다. 리스트로 감싼다.
- `docker logs --since 5s` 는 연속 실행 때 이전 실행 로그를 포함한다. "없어야 한다" 는 단정은 못 한다.
- Python `socketserver.shutdown()` 은 이미 받은 연결을 끊지 않는다. 수신기를 "내렸다" 고 하려면 accept 한 소켓도 `shutdown(SHUT_RDWR)`. 또 다른 스레드가 `accept()` 에 블록된 소켓을 `close()` 해도 커널 리스너는 남는다.

## 오해 → 실제
- 오해: 응답의 모든 값이 HMAC 된다. → 실제: **문자열만**. 숫자/불리언(`version: 1`) 은 평문.
- 오해: 모든 장치 실패 시 400 급 오류 메시지(`no audit backend succeeded in logging the request`) 가 온다. → 실제: 500 `internal error` 뿐이고 원인은 서버 로그(`event not processed by enough 'sink' nodes`) 에만.
- 오해: `vault_core_unsealed` 게이지가 있다. → 실제: 없다. `vault_core_active{cluster=…}` 로 본다. `vault_token_count_by_policy` 도 10분 주기라 바로 안 보인다.
- 오해: `sys/monitor` 를 debug 로 열면 KV 읽기도 줄이 찍힌다. → 실제: 정상 요청은 로그가 없다. 마운트 같은 이벤트만.

## 참고
- Audit devices: https://developer.hashicorp.com/vault/docs/audit , file/socket: https://developer.hashicorp.com/vault/docs/audit/file , https://developer.hashicorp.com/vault/docs/audit/socket
- audit API(`sys/audit`, `sys/audit-hash`): https://developer.hashicorp.com/vault/api-docs/system/audit , https://developer.hashicorp.com/vault/api-docs/system/audit-hash
- 마운트 tune 의 `audit_non_hmac_*`: https://developer.hashicorp.com/vault/api-docs/system/mounts#tune-mount-configuration
- Telemetry: https://developer.hashicorp.com/vault/docs/internals/telemetry , 메트릭 목록: https://developer.hashicorp.com/vault/docs/internals/telemetry/metrics , `sys/metrics`: https://developer.hashicorp.com/vault/api-docs/system/metrics
- `sys/monitor`: https://developer.hashicorp.com/vault/api-docs/system/monitor , `sys/host-info`: https://developer.hashicorp.com/vault/api-docs/system/host-info , `sys/in-flight-req`: https://developer.hashicorp.com/vault/api-docs/system/in-flight-req
