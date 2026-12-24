# 01. 인증과 설정 우선순위: unified auth 체인, 프로필, auth_type, OAuth M2M

**한 줄 요약**: SDK/CLI 는 같은 규칙(unified auth)으로 설정을 모은다 — **인자 > 환경변수(`DATABRICKS_*`) > `~/.databrickscfg` 프로필** 순이며 필드 단위로 섞인다. 채워진 필드 조합으로 `auth_type`(pat/basic/oauth-m2m/…)을 고르고, 두 방법이 동시에 채워지면 생성 시점에 거부한다.

## 핵심 개념
- **세 소스**: `Config(host=…, token=…)` 인자, `DATABRICKS_HOST`/`DATABRICKS_TOKEN`/`DATABRICKS_CLIENT_ID`… 환경변수, `DATABRICKS_CONFIG_FILE`(기본 `~/.databrickscfg`) 의 INI 프로필(`[DEFAULT]`, `[dev]`…; `profile=` 인자 또는 `DATABRICKS_CONFIG_PROFILE`). 우선순위는 인자 > 환경변수 > 프로필이고 **필드마다 따로** 적용된다(host 는 인자, token 은 환경변수에서 올 수 있다).
- **auth_type 판별**: `token` → `pat`(`Authorization: Bearer dapi…`), `username/password` → `basic`(`Basic base64(u:p)`), `client_id/client_secret` → `oauth-m2m`, 그 밖에 azure-cli/databricks-cli/google 등. `auth_type="pat"` 처럼 명시하면 그 방법만 본다. 두 방법이 동시에 채워지면 `validate: more than one authorization method configured: oauth and pat`.
- **host 정규화**: 스킴이 없으면 `https://` 를 붙이고 끝의 `/` 를 뗀다. 호스트 이름으로 `is_azure`/`is_aws`/`is_gcp`, `accounts.` 로 `is_account_client` 를 판별한다(계정 API 는 `account_id` 필요).
- **OAuth M2M(서비스 주체) 흐름**: `Config()` 생성 → `{host}/.well-known/databricks-config` 로 `oidc_endpoint`/`workspace_id` 를 얻고 → `{oidc}/.well-known/oauth-authorization-server` 에서 `token_endpoint` → `authenticate()` 때 `grant_type=client_credentials&scope=all-apis` 로 토큰을 받아 `Bearer <access_token>` 으로 쓴다. 토큰은 만료 전까지 재사용(토큰 요청 1번). 이 흐름 전체를 `MockWorkspace`(conftest) 로 재현했다.
- **진단**: `config.debug_string()` 은 어느 소스에서 무엇을 읽었는지(`Env: DATABRICKS_CONFIG_FILE`) 보여 주고 비밀은 `***` 로 가린다. 에러 메시지 끝에도 같은 정보가 붙는다.

## 헷갈렸던 점 / 함정
- `[DEFAULT]` 프로필을 썼을 때 `config.profile` 은 `None` 이다(명시한 프로필만 기록).
- 가짜 호스트에 oauth-m2m 을 걸면 "`Invalid URL 'None'`" 같은 엉뚱한 메시지가 나온다 — 호스트 메타데이터를 못 받아 `discovery_url` 이 None 인 채 토큰 엔드포인트를 만들려다 실패한 것. 네트워크부터 의심한다.
- 테스트는 `FAST = dict(retry_timeout_seconds=1, http_timeout_seconds=2)` 를 항상 준다(00장의 300초 함정). 그래도 가짜 호스트 하나당 1초쯤 기다린다.

## 오해 → 실제
- **오해**: 호스트 메타데이터 조회에 실패하면 어떤 인증이든 경고만 찍고 진행한다.
  **실제**: PAT 는 경고 후 진행하지만 oauth-m2m 은 OIDC 디스커버리가 없어 **생성 시점에 실패**한다. (`test_oauth_m2m_against_unreachable_host_fails_at_construction`)
- **오해**: 토큰만 있어도 `Config()` 는 pat 로 만들어진다.
  **실제**: host 가 없으면 `cannot configure default credentials`. (`test_missing_profile_and_missing_host_are_errors`)

## 스스로 답해볼 질문
1. CI 에서는 PAT 대신 서비스 주체(oauth-m2m) 를 권장한다. 비밀이 유출됐을 때 둘의 폐기 범위가 어떻게 다른가?
2. 같은 이름의 환경변수와 프로필 값이 다를 때 CLI(`databricks auth env`) 는 무엇을 보여 줄까? SDK 와 같은 규칙인지 05장에서 확인한다.
3. `DATABRICKS_CONFIG_PROFILE` 과 `profile=` 인자가 둘 다 있으면? (인자가 이긴다 — 직접 확인해 보자)

## 대응 테스트
- [tests/test_01_auth.py](../tests/test_01_auth.py)

## 참고
- Unified authentication (우선순위, 환경변수 목록): https://docs.databricks.com/aws/en/dev-tools/auth/unified-auth
- 설정 프로필: https://docs.databricks.com/aws/en/dev-tools/auth/config-profiles
- OAuth M2M: https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m
- SDK 인증 문서: https://databricks-sdk-py.readthedocs.io/en/latest/authentication.html
