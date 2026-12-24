# Databricks

한 줄 요약: Databricks 플랫폼(인증·REST SDK·Unity Catalog·Asset Bundles·Lakeflow 파이프라인·MLflow)을 **워크스페이스 없이 로컬에서 재현 가능한 것부터** 배운다. SDK/CLI 는 진짜를 쓰고, 서버 쪽은 Unity Catalog OSS 서버(docker)·mock REST 서버·Spark 4 의 Declarative Pipelines·로컬 MLflow 로 대신한다. 실제 워크스페이스가 필요한 장은 `.env`(`.env.example` 참고) 가 없으면 skip 된다.

- 버전: databricks-sdk 0.180.0, Databricks CLI v1.33.0, pyspark 4.3.0, mlflow 3.19.0, Unity Catalog OSS v0.8.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Java 17
- 설치/실행: `uv sync && uv run pytest`
  - Databricks CLI 는 PATH 에 없으면 `databricks/.cli/databricks`(gitignore) 를 쓴다. 받기: `mkdir -p .cli && curl -sL https://github.com/databricks/cli/releases/download/v1.33.0/databricks_cli_1.33.0_linux_amd64.zip | funzip > .cli/databricks && chmod +x .cli/databricks` (또는 `DATABRICKS_CLI=/path/to/databricks`)
  - Unity Catalog OSS 장(03~04)은 docker 가 필요하다 (`unitycatalog/unitycatalog:v0.8.0`, 테스트가 띄우고 내린다). 없으면 skip.
  - 09장은 실제 워크스페이스가 필요하다. Free Edition 으로도 된다. 없으면 skip.
- 공식 문서: https://docs.databricks.com/ , SDK https://databricks-sdk-py.readthedocs.io/ , CLI https://docs.databricks.com/aws/en/dev-tools/cli/ , UC OSS https://docs.unitycatalog.io/

## 목차

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경 설정](notes/00-setup.md) | SDK/CLI 버전, 자격 증명 없는 상태의 동작, 로컬 대체물(UC OSS, mock) 구성 | 워크스페이스 없이 무엇까지 되나? | ✅ |
| 01 | [인증과 설정 우선순위](notes/01-auth.md) | unified auth: 인자 > 환경변수 > `.databrickscfg` 프로필, `DATABRICKS_CONFIG_FILE`, auth_type 자동 판별(pat/basic/oauth), 헤더 생성 | 같은 키를 세 곳에 두면 누가 이기나? | ✅ |
| 02 | [SDK 와 REST API 동작](notes/02-sdk-rest.md) | mock HTTP 서버로 페이지네이션(토큰/오프셋), 429/5xx 재시도, 에러 → 예외 매핑, `*_and_wait` 롱러닝 대기 | `clusters.list()` 는 몇 번 호출되나? | ✅ |
| 03 | [Unity Catalog 모델](notes/03-unity-catalog.md) | UC OSS 서버(docker): 카탈로그/스키마/테이블/볼륨/함수 3단계 이름공간, REST API, SDK `w.catalogs` 로 접근 | SDK 가 OSS 서버와도 말이 통하나? | ✅ (docker) |
| 04 | [Unity Catalog 와 엔진 연결](notes/04-uc-engines.md) | Spark(unitycatalog-spark) 로 UC 테이블 생성/읽기, Delta 외부 테이블 등록, DuckDB/delta-rs 로 같은 테이블 읽기, 자격 증명 vending | 어떤 엔진이든 한 카탈로그를 보나? | ✅ (docker, Maven) |
| 05 | [Asset Bundles](notes/05-bundles.md) | `databricks.yml` 구조, targets/variables/includes, `bundle validate -o json`, mock 워크스페이스로 dev 타깃 해석 | dev 와 prod 는 어디가 다르게 풀리나? | ✅ (CLI) |
| 06 | [Jobs 와 워크플로 정의](notes/06-jobs.md) | SDK `jobs` 모델(Task 종류, 의존성, 스케줄, 재시도), bundle 의 job 리소스가 API JSON 으로 바뀌는 모습 | 노트북/파이썬/SQL 태스크는 무엇이 다른가? | ✅ |
| 07 | [Lakeflow Declarative Pipelines](notes/07-pipelines.md) | Spark 4 OSS Declarative Pipelines(`spark-pipelines`): `@dp.materialized_view`/`@dp.table`, `pipeline.yml`, 의존성 그래프, dry-run | 선언형 파이프라인은 실행 순서를 어떻게 정하나? | 예정 |
| 08 | [MLflow](notes/08-mlflow.md) | Databricks 관리형 MLflow 의 OSS 코어: tracking(experiment/run/metric), 모델 로깅/로드, Model Registry 별칭, 로컬 tracking 서버 | Databricks 에서 바뀌는 것은 URI 뿐인가? | ✅ |
| 09 | [워크스페이스 실습 (계정 필요)](notes/09-workspace.md) | 실제 워크스페이스: `w.current_user`, SQL Statement Execution API, Files/Volumes, 서버리스 잡 실행 — `.env` 없으면 skip | 로컬에서 배운 것이 실 서비스와 같은가? | ⏭ skip (계정 없음, 미검증) |

## 노트

| 번호 | 노트 | 테스트 |
|---|---|---|
| 00 | [환경 설정](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [인증과 설정 우선순위](notes/01-auth.md) | [test_01_auth.py](tests/test_01_auth.py) |
| 02 | [SDK 와 REST API 동작](notes/02-sdk-rest.md) | [test_02_sdk_rest.py](tests/test_02_sdk_rest.py) |
| 03 | [Unity Catalog 모델](notes/03-unity-catalog.md) | [test_03_unity_catalog.py](tests/test_03_unity_catalog.py) |
| 04 | [Unity Catalog 와 엔진 연결](notes/04-uc-engines.md) | [test_04_uc_engines.py](tests/test_04_uc_engines.py) |
| 05 | [Asset Bundles](notes/05-bundles.md) | [test_05_bundles.py](tests/test_05_bundles.py) |
| 06 | [Jobs 와 워크플로 정의](notes/06-jobs.md) | [test_06_jobs.py](tests/test_06_jobs.py) |
| 07 | [Lakeflow Declarative Pipelines](notes/07-pipelines.md) | [test_07_pipelines.py](tests/test_07_pipelines.py) |
| 08 | [MLflow](notes/08-mlflow.md) | [test_08_mlflow.py](tests/test_08_mlflow.py) |
| 09 | [워크스페이스 실습](notes/09-workspace.md) | [test_09_workspace.py](tests/test_09_workspace.py) (`.env` 없으면 skip, 미검증) |
