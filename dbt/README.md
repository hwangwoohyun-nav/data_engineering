# dbt (dbt-core + DuckDB)

한 줄 요약: SQL `SELECT` 하나를 "모델"로 두고 모델 간 `ref()` 로 DAG 를 만들어, 웨어하우스 **안에서** 변환(T)을 실행·테스트·문서화하는 도구. 데이터를 옮기지 않고(EL 은 다른 도구 몫) 컴파일한 SQL 을 어댑터를 통해 웨어하우스에 보낸다.

- 버전: dbt-core 1.12.8, dbt-duckdb 1.12.0, duckdb 2.0.1; 14장용 dbt-spark 1.11.1, pyspark 4.3.0, delta-spark 4.5.0, deltalake 1.7.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12, Java 17 (14장만)
- 어댑터: DuckDB (로컬 파일). 외부 웨어하우스 없이 전 과정을 돌린다. 14장만 dbt-spark(session) 로 같은 프로젝트를 Spark + Delta 에서 돌린다.
- 실행: `uv sync && uv run pytest`. 테스트는 `project/` 의 dbt 프로젝트를 `dbtRunner` 로 호출하고, 모듈마다 임시 DuckDB 파일 하나에 결과를 만든다 (`tests/conftest.py` 의 `dbt` 픽스처).
- 수동 실습: `cd project && uv run dbt deps && uv run dbt run` → `project/learn.duckdb` (gitignore). `uv run dbt show --inline "select * from hello"` 로 결과 확인.
- 공식 문서: https://docs.getdbt.com/ (Rust 기반 dbt Fusion 엔진 설명이 섞여 있다. 이 주제는 Python dbt-core 기준이고, dbt-core 에 없는 기능은 테스트로 걸러낸다.)

## 구조

```
dbt/
├── project/                 # 실습용 dbt 프로젝트 하나. 장마다 models/NN_제목/ 폴더를 추가한다
│   ├── dbt_project.yml
│   ├── profiles.yml         # duckdb 프로필. DB 경로는 LEARN_DBT_DB (테스트가 임시 파일로 바꾼다)
│   ├── models/NN_제목/*.sql, *.yml
│   └── seeds/ macros/ snapshots/ tests/   # 장이 진행되며 추가
├── notes/NN-제목.md
└── tests/test_NN_제목.py    # dbtRunner 로 project/ 를 실행하고 duckdb 로 결과를 assert
```

## 목차 (계획)

세 묶음으로 간다. **모델링 기본** (01~05: 프로젝트·모델·materialization·테스트) → **프로젝트 키우기** (06~09: Jinja/매크로·DAG 선택·snapshot·환경) → **운영과 연결** (10~14: 아티팩트·계약·문서·Airflow·Spark).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 01 | [프로젝트 구조와 첫 모델](notes/01-project.md) | `dbt_project.yml`/`profiles.yml`/target, 모델 = SELECT 하나, `ref()`, view vs table, `dbt run`·`compile` 이 만드는 `target/compiled`·`run` SQL, `dbtRunner` | `dbt run` 은 내 SQL 을 그대로 실행하나? | ✅ |
| 02 | [sources 와 seeds](notes/02-sources.md) | `source()`, sources yml, `dbt seed` 와 `column_types`, source freshness (`loaded_at_field`), dbt 가 EL 을 하지 않는 이유 | seed 는 데이터 로딩 도구인가? | ✅ |
| 03 | [materialization](notes/03-materialization.md) | view/table/ephemeral/incremental, `is_incremental()`, `unique_key`, `incremental_strategy` (append/delete+insert/merge), `--full-refresh`, `on_schema_change`, microbatch | incremental 모델은 두 번째 run 에서 무슨 SQL 을 실행하나? | ✅ |
| 04 | [데이터 테스트](notes/04-tests.md) | generic (unique/not_null/accepted_values/relationships), singular, 커스텀 generic, `severity`/`warn_if`/`error_if`, `store_failures`, `dbt build` 의 실패 전파 | 테스트가 실패하면 하류 모델은 돌아가나? | ✅ |
| 05 | [단위 테스트 (unit tests)](notes/05-unit-tests.md) | `unit_tests:` yml, given/expect, 입력 mock, 데이터 테스트와의 차이, 모델을 고치기 전 회귀 테스트 | 데이터 없이 모델 로직만 검증하려면? | ✅ |
| 06 | [Jinja, macro, 패키지](notes/06-jinja.md) | `{{ }}`/`{% %}`, `var()`/`env_var()`, 매크로 정의·호출, `run_query`/`execute`, `adapter.dispatch`, `dbt deps` 와 `packages.yml` (dbt_utils) | Jinja 는 언제 평가되나 (parse vs run)? | ✅ |
| 07 | [DAG 선택과 state](notes/07-selection.md) | `dbt ls`, `--select`/`--exclude`, 그래프 연산자 (`+`, `n+`, `@`), tag/path/config 셀렉터, `state:modified` 와 `--defer` (slim CI), 실행 순서와 `threads` | 바뀐 모델과 그 하류만 돌리려면? | ✅ |
| 08 | [snapshot (SCD Type 2)](notes/08-snapshots.md) | timestamp/check 전략, `dbt_valid_from`/`dbt_valid_to`/`dbt_scd_id`, `hard_deletes`, 스냅샷을 incremental 로 흉내 내지 않는 이유 | 원본 행이 바뀌면 옛 값은 어디 남나? | ✅ |
| 09 | [설정 계층과 환경](notes/09-config.md) | `dbt_project.yml` vs 속성 yml vs `config()` 우선순위, target (dev/prod), `generate_schema_name`/`alias`, `vars`, `env_var` 로 비밀, profiles 분리 | 같은 모델이 dev 와 prod 에서 다른 스키마에 가려면? | ✅ |
| 10 | [hooks, operations, 아티팩트](notes/10-hooks.md) | pre/post-hook, on-run-start/end, `run-operation`, `manifest.json`/`run_results.json` 구조, `dbt retry` | 실행 결과를 프로그램이 어떻게 읽나? | ✅ |
| 11 | [model contracts 와 versions](notes/11-contracts.md) | `contract: enforced`, `data_type`/constraints, model `versions`/`latest_version`, `deprecation_date`, `access`/`groups` | 열 타입이 바뀌면 누가 언제 막나? | ✅ |
| 12 | [문서와 메타데이터](notes/12-docs.md) | `description`/doc 블록, `dbt docs generate`, `catalog.json`, exposures, `meta`, `persist_docs` | 문서가 코드와 어긋나지 않게 하려면? | ✅ |
| 13 | [오케스트레이션: Airflow 에서 dbt 실행](notes/13-airflow.md) | `dbtRunner` vs CLI, 실패/재시도, 한 태스크 = `dbt build` vs 모델마다 태스크 (astronomer-cosmos), 이 레포 airflow 재사용 | DAG 하나가 dbt build 하나인가, 모델마다 태스크인가? | ✅ |
| 14 | [(선택) dbt-spark 로 Delta 테이블](notes/14-spark.md) | 같은 프로젝트를 Spark 어댑터 (local session) 로, `file_format: delta`, incremental merge, 이 레포 spark/deltalake 와 연결 | 어댑터를 바꾸면 모델 SQL 은 그대로인가? | ✅ |

진행 순서는 바뀔 수 있다. 노트가 완성되면 ✅ 로 바꾸고 아래 표에 링크를 건다.

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 01 | [프로젝트 구조와 첫 모델](notes/01-project.md) | [test_01_project.py](tests/test_01_project.py) |
| 02 | [sources 와 seeds](notes/02-sources.md) | [test_02_sources.py](tests/test_02_sources.py) |
| 03 | [materialization](notes/03-materialization.md) | [test_03_materialization.py](tests/test_03_materialization.py) |
| 04 | [데이터 테스트](notes/04-tests.md) | [test_04_tests.py](tests/test_04_tests.py) |
| 05 | [단위 테스트 (unit tests)](notes/05-unit-tests.md) | [test_05_unit_tests.py](tests/test_05_unit_tests.py) |
| 06 | [Jinja, macro, 패키지](notes/06-jinja.md) | [test_06_jinja.py](tests/test_06_jinja.py) |
| 07 | [DAG 선택과 state](notes/07-selection.md) | [test_07_selection.py](tests/test_07_selection.py) |
| 08 | [snapshot (SCD Type 2)](notes/08-snapshots.md) | [test_08_snapshots.py](tests/test_08_snapshots.py) |
| 09 | [설정 계층과 환경](notes/09-config.md) | [test_09_config.py](tests/test_09_config.py) |
| 10 | [hooks, operations, 아티팩트](notes/10-hooks.md) | [test_10_hooks.py](tests/test_10_hooks.py) |
| 11 | [model contracts 와 versions](notes/11-contracts.md) | [test_11_contracts.py](tests/test_11_contracts.py) |
| 12 | [문서와 메타데이터](notes/12-docs.md) | [test_12_docs.py](tests/test_12_docs.py) |
| 13 | [오케스트레이션: Airflow 에서 dbt 실행](notes/13-airflow.md) | [airflow/tests/test_14_dbt_pipeline.py](../airflow/tests/test_14_dbt_pipeline.py) (airflow 주제에서 실행) |
| 14 | [(선택) dbt-spark 로 Delta 테이블](notes/14-spark.md) | [test_14_spark.py](tests/test_14_spark.py) (Java 17 필요, 없으면 skip) |
