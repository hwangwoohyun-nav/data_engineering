# 00. 환경 설정: 워크스페이스 없이 Databricks 를 배우는 구성

**한 줄 요약**: SDK(`databricks-sdk`) 와 CLI 는 진짜를 쓰고, 서버는 로컬 대체물(Unity Catalog OSS 서버, mock REST, Spark Declarative Pipelines, MLflow) 로 채운다. 자격 증명이 없으면 `Config()` 생성부터 실패하므로 인증 테스트는 환경을 비운 상태(`clean_env`)에서 시작한다.

## 핵심 개념
- **구성 요소**: `databricks-sdk==0.180.0`(Python SDK, REST 래퍼), Databricks CLI v1.33.0(Go 바이너리, Asset Bundles 포함), pyspark 4.3.0(Declarative Pipelines 와 UC 연결), mlflow 3.19.0, Unity Catalog OSS v0.8.0(docker). Java 17.
- **CLI 위치**: PATH 에 없으면 `databricks/.cli/databricks`(gitignore). 테스트는 `DATABRICKS_CLI` 환경변수 → `.cli/` → PATH 순으로 찾고 없으면 skip (`conftest.cli_path`).
- **자격 증명 없는 상태**: `Config()`/`WorkspaceClient()` 는 **생성 시점**에 unified auth 체인을 돌려 하나도 안 맞으면 `ValueError: default auth: cannot configure default credentials` 를 던진다. 메시지 끝에 어떤 환경변수/설정 파일을 봤는지 적어 준다(`Env: DATABRICKS_CONFIG_FILE`). `host`+`token` 을 인자로 주면 `auth_type == "pat"` 으로 만들어진다 — 단, **host 가 있으면 생성자가 `{host}/.well-known/databricks-config` 를 조회한다**(account_id/workspace_id/OIDC 엔드포인트 자동 채움, 실패해도 경고만). 호스트가 응답하지 않으면 기본 재시도 예산 300초 동안 멈추므로 테스트에서는 `retry_timeout_seconds=1, http_timeout_seconds=2` 를 준다.
- **`clean_env` fixture**: `DATABRICKS_*` 환경변수를 지우고 `DATABRICKS_CONFIG_FILE` 을 없는 파일로, `HOME` 을 임시 디렉터리로 바꿔 `~/.databrickscfg` 의 영향을 끊는다. 01장부터 이 위에서 우선순위를 실험한다.
- **skip 규칙**: docker 없으면 03~04장, 워크스페이스(`.env` 의 `DATABRICKS_HOST` + 토큰/클라이언트) 없으면 09장 skip. `test_local_substitutes_are_reported` 가 현재 상태를 출력한다(`-s`).

## 헷갈렸던 점 / 함정
- 이 머신에는 `~/.databrickscfg` 가 없고 `.env` 도 없다. 09장은 skip 상태로 둔다(Free Edition 계정을 만들어 `.env.example` 대로 채우면 돈다).
- SDK 는 `databricks.sdk.version.__version__` 로 버전을 확인한다 (`databricks.sdk.__version__` 없음).
- mlflow 3.19 는 import 때 "agent hint" 로그를 찍는다. 조용히 하려면 `MLFLOW_DISABLE_AGENT_HINT=1`.

## 오해 → 실제
- **오해**: `Config()` 는 자격 증명 없이도 만들어지고, `authenticate()` 등 실제로 쓸 때 실패한다.
  **실제**: 생성자에서 바로 `ValueError` 다. 늦은 실패를 기대하면 안 된다. (`test_without_credentials_even_config_creation_fails`)
- **오해**: `Config(host=…, token=…)` 는 네트워크를 쓰지 않는다.
  **실제**: 생성자가 host 의 `/.well-known/databricks-config` 를 조회한다. 가짜 호스트로 만들면 재시도 때문에 수 분 멈출 수 있다(`retry_timeout_seconds` 로 줄인다). (같은 테스트)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- SDK for Python: https://databricks-sdk-py.readthedocs.io/en/latest/
- Unified authentication: https://docs.databricks.com/aws/en/dev-tools/auth/unified-auth
- CLI 설치: https://docs.databricks.com/aws/en/dev-tools/cli/install
- Unity Catalog OSS: https://docs.unitycatalog.io/
- Free Edition: https://docs.databricks.com/aws/en/getting-started/free-edition
