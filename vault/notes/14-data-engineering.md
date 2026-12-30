# 14 데이터 엔지니어링 연계

한 줄 요약: **파이프라인은 비밀을 시작 때 짧게 빌리고(동적 계정, 짧은 TTL 토큰) 끝나면 돌려준다(revoke). 코드/설정/state/로그 어디에도 비밀 값이 남지 않게 하는 것이 연계 설계의 전부다.** hvac 는 타임아웃·재시도·갱신을 안 해 주고, 셸은 `export X="$(…)"` 의 실패를 삼키며, Terraform 은 `data_json` 을 state 에 평문으로 남긴다. Airflow 는 secrets backend 로 Vault 를 먼저 보되 실패하면 조용히 다음 소스로 넘어간다.

대응 테스트: [tests/test_14_data_engineering.py](../tests/test_14_data_engineering.py) (4개, Terraform 은 [manifests/14-terraform/main.tf](../manifests/14-terraform/main.tf)) + airflow 주제 [airflow/tests/test_17_vault_secrets.py](../../airflow/tests/test_17_vault_secrets.py) / [airflow/dags/17_vault_secrets.py](../../airflow/dags/17_vault_secrets.py) (3개, airflow venv 로 실행)

## 핵심 개념

### hvac 클라이언트 패턴
- `hvac.Client(timeout=)` 을 반드시 준다. 기본은 무한 대기(연결 안 되는 주소에 1초 timeout → `ConnectionError`).
- 503(봉인/standby 전환) 은 `hvac.exceptions.VaultDown` 으로 바로 올라오고 재시도는 없다. 호출자 루프(또는 `requests.Session` + `Retry(status_forcelist=[503])`) 로 재시도한다. `session=` 인자로 세션을 갈아끼울 수 있다.
- 짧은 TTL 토큰은 별도 스레드가 `auth.token.renew_self(increment=)` 로 살린다. 갱신 안 한 토큰은 TTL 뒤 403.

### 동적 DB 계정 빌리기/반납 (psycopg)
```
cred = client.secrets.database.generate_credentials("etl")   # lease_id, username, password
try:   with psycopg.connect(...) as conn: ...
finally: client.sys.revoke_lease(lease_id)                   # 반납 → PG 역할 즉시 DROP, lookup 은 "invalid lease"
```
- lease TTL 은 반납을 잊었을 때의 안전망이지 반납 수단이 아니다. 동시 실행 잡은 서로 다른 계정을 받는다. 잡이 죽어 남은 계정은 `sys.revoke_prefix("<mount>/creds/etl")` 로 일괄 정리.
- 정책은 `creds/etl` read 와 `sys/leases/revoke` update 만. allowed_roles 에 role 을 넣어야 한다(05장).

### KV → env (dbt/CLI)
- `vault kv get -mount=<m> -field=password <path>` 는 값만(개행 없이) 출력 → `$(…)` 로 env 에. `-format=json` 은 전체 응답(metadata.version 포함).
- 없는 field 는 `not present in secret`, 권한 밖은 `permission denied`, 둘 다 종료코드 비0 + stdout 비어 있음.
- **`export X="$(vault kv get …)"` 는 export 의 종료코드(0) 라 `set -e` 가 못 잡고 빈 값으로 계속 돈다.** 대입과 export 를 나눠야(`X="$(…)"; export X`) 실패가 멈춘다. 값은 파일에 쓰지 않고 자식 프로세스 환경으로만 넘긴다.

### Terraform vault 프로바이더 (5.14)
- `vault_mount`/`vault_policy`/`vault_auth_backend`/`vault_approle_auth_backend_role`/`vault_kv_secret_v2` 로 Vault 설정을 코드로 만들고 destroy 로 함께 지운다. 인증은 `VAULT_ADDR`/`VAULT_TOKEN` 환경 변수.
- 비밀이 남는 곳: `data_json` 은 plan 출력에선 `(sensitive value)` 로 가려지지만 **state 에 평문**으로 남는다. `data_json_wo`(write-only) + `data_json_wo_version` 은 Vault 에만 쓰고 state 는 `null`; 값을 바꾸려면 version 을 올려야 한다(값만 바꾸면 No changes). 변수는 `ephemeral = true` 로 plan/state 에서 빠진다.
- `ephemeral "vault_kv_secret_v2"` 는 **plan 때 열린다**(`Opening...`) → 그 config 가 만드는 비밀은 못 읽는다(`Vault response was nil`). 읽은 값은 write-only 속성이나 provider 설정에만 쓸 수 있고 루트 모듈에선 `output` 으로 못 낸다(`Ephemeral outputs are not allowed in context of a root module`). state 엔 `mode: ephemeral` 인스턴스가 없고 의존하는 리소스의 `dependencies` 에 이름만 남는다.
- **drift 감지 없음**: Vault 쪽에서 비밀을 바꿔도 `data_json`/`data_json_wo` 모두 plan 은 No changes. refresh 는 `metadata.version` 만 갱신하고 `data` 는 빈 map(값을 다시 읽지 않는다). Vault 가 진실이고 Terraform 은 초기값만 넣는다고 보면 된다.

### Airflow secrets backend (providers-hashicorp 4.8.6, airflow 주제 17장)
- `AIRFLOW__SECRETS__BACKEND=airflow.providers.hashicorp.secrets.vault.VaultBackend` + `BACKEND_KWARGS`(url, token, mount_point, kv_engine_version 2, connections_path/variables_path/config_path). Connection 은 `<mount>/connections/<conn_id>` 의 키들(`conn_type/host/login/password/port/schema/extra`), Variable 은 `variables/<key>` 의 `value`, `config/<key>` 는 airflow.cfg 의 `*_secret` 값.
- 검색 순서는 secrets backend → 환경 변수 → 메타데이터 DB. 같은 key 가 env 에도 있으면 Vault 가 이기고, Vault 에 없으면 env 로 내려간다. 태스크 코드는 07장과 같이 `Connection.get`/`Variable.get` 만 쓴다(`dag.test()` 성공, xcom 엔 has_password 만).
- **Vault 조회가 실패(403) 하면 error 로그 `Unable to retrieve variable from secrets backend (VaultBackend). Checking subsequent secrets backend.` 만 남기고 다음 소스로 넘어간다** → env 에 같은 키가 있으면 그 값이 쓰이고, 없으면 KeyError. 토큰 만료가 조용한 값 바뀜으로 나타날 수 있으니 로그를 감시한다. 토큰은 읽기 전용 정책 + `no_parent` 로 준다.

## 헷갈렸던 점 / 함정
- hvac 메서드 이름: `sys.revoke_prefix`(revoke_lease_prefix 아님), `sys.read_policy()["data"]["rules"]`, `sys.read_health_status` 는 예외를 안 던진다(`raise_exception=False`).
- Terraform `-var` 로 `ephemeral` 변수를 주는 건 되고, 테스트는 터미널 출력(`-no-color`) 과 `terraform.tfstate` JSON 을 함께 본다. `data_json_wo_version` 을 문자열 치환으로 올리면 copy 리소스까지 같이 바뀌니 블록을 특정해 바꾼다.
- Airflow 설정은 프로세스 시작 때 읽히므로 백엔드 실험은 subprocess + 환경 변수. `dag.test()` 로그가 stdout 에 섞이므로 JSON 줄만 골라낸다. `DagBag(include_examples=)` 는 3.4 에 없다.

## 오해 → 실제
- 오해: `export X="$(vault kv get …)"` 에 `set -e` 면 토큰이 틀릴 때 스크립트가 멈춘다. → 실제: export 가 0 을 돌려줘 빈 값으로 끝까지 돈다(stderr 에만 permission denied).
- 오해: Terraform `data_json` 은 Vault 쪽 변경을 drift 로 잡아 되돌린다. → 실제: refresh 가 값을 다시 읽지 않아 No changes (`data` 는 `{}`, metadata.version 만 2).
- 오해: `ephemeral` 리소스로 읽은 값을 `output`(ephemeral = true) 으로 낼 수 있다. → 실제: 루트 모듈에선 금지. write-only 속성에만 쓴다. 또 plan 때 열리므로 같은 config 가 만드는 비밀은 못 읽는다.
- 오해: Airflow 는 secrets backend 조회가 실패하면 에러로 멈춘다. → 실제: 로그 뒤 env/DB 로 넘어간다.
- 오해: `sys.read_lease` 로 반납한 lease 를 조회하면 "lease not found". → 실제: `invalid lease`.

(타임아웃/VaultDown, 갱신 스레드, 동적 계정 반납 즉시 DROP·동시 잡 별도 계정·prefix revoke, `-field` 출력/오류, state 평문 vs write-only null, plan 에 ephemeral 변수 안 보임, Vault 가 env 보다 먼저, dag.test 성공은 예측대로.)

## 참고
- hvac: https://hvac.readthedocs.io/en/stable/overview.html , Database secrets: https://developer.hashicorp.com/vault/docs/secrets/databases , Lease API: https://developer.hashicorp.com/vault/api-docs/system/leases
- CLI `kv get`: https://developer.hashicorp.com/vault/docs/commands/kv/get
- Terraform vault 프로바이더: https://registry.terraform.io/providers/hashicorp/vault/latest/docs , `vault_kv_secret_v2`(write-only): https://registry.terraform.io/providers/hashicorp/vault/latest/docs/resources/kv_secret_v2 , ephemeral: https://registry.terraform.io/providers/hashicorp/vault/latest/docs/ephemeral-resources/kv_secret_v2 , Ephemeral values: https://developer.hashicorp.com/terraform/language/values/variables#exclude-values-from-state
- Airflow Vault backend: https://airflow.apache.org/docs/apache-airflow-providers-hashicorp/stable/secrets-backends/hashicorp-vault.html , secrets 검색 순서: https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html
