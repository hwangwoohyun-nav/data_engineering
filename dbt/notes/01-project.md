# 01. 프로젝트 구조와 첫 모델

**한 줄 요약**: dbt 모델은 `SELECT` 문 하나짜리 `.sql` 파일이고, `dbt run` 은 그 SELECT 를 `create view/table ... as (...)` DDL 로 감싸 어댑터(여기선 DuckDB)에 보낸다. `ref('다른모델')` 은 컴파일 시점에 `database.schema.identifier` 로 치환되며, 그 참조 관계가 실행 순서(DAG)를 정한다.

## 핵심 개념
- **프로젝트 파일**: `dbt_project.yml` (이름, 경로, 기본 config) + `profiles.yml` (어댑터 접속 정보, `profile:` 이름으로 연결). `profiles.yml` 은 보통 `~/.dbt/` 에 두지만 `--profiles-dir`/`DBT_PROFILES_DIR` 로 바꿀 수 있다. 이 레포는 `project/` 안에 두고 DB 경로를 `env_var()` 로 받는다.
- **모델 = SELECT 하나**: `models/**/*.sql`. 파일 이름이 모델 이름이자 relation 이름. DDL/DML 은 쓰지 않는다. materialization 이 DDL 을 만든다.
- **materialization 기본값은 view**: `dbt_project.yml` 의 `models: learn_dbt: +materialized: view`. 모델 파일 안 `{{ config(materialized='table') }}` 이 이를 덮어쓴다 (우선순위는 09장).
- **`ref()`**: `{{ ref('hello') }}` → `"learn"."main"."hello"`. DuckDB 의 database 이름은 파일 이름(`learn.duckdb` → `learn`), schema 기본값은 `main`. ref 가 `manifest.json` 의 `depends_on.nodes` 가 되고, 그 그래프 순서로 실행된다 (`hello` → `hello_upper`).
- **`target/`**: `compiled/` 는 Jinja 만 평가한 SELECT, `run/` 은 DDL 로 감싼 최종 SQL, `manifest.json` 은 노드/의존성/설정 전부, `run_results.json` 은 실행 결과. `dbt compile` 은 `compiled/` 와 manifest 만 만들고 DB 에 relation 을 만들지 않는다.
- **table materialization 의 실제 동작**: `create table "..."."hello_upper__dbt_tmp" as (...)` 로 만든 뒤 기존 테이블과 이름을 바꾼다 (실패해도 기존 테이블은 남는다). 매 run 마다 처음부터 다시 만든다.
- **`dbtRunner`** (`dbt.cli.main`): `dbtRunner().invoke(["run", "--select", "x"])` → `dbtRunnerResult(success, result, exception)`. `result.results[i]` 에 `node.name`, `status`, `execution_time`. CLI 와 같은 인자를 쓴다. 설정은 `DBT_PROJECT_DIR`, `DBT_PROFILES_DIR`, `DBT_TARGET_PATH`, `DBT_LOG_PATH` 환경변수로도 준다.

## 실습 순서
```bash
cd dbt && uv sync
uv run pytest tests/test_01_project.py -v
cd project && uv run dbt run && uv run dbt show --inline "select * from hello_upper"
cat target/run/learn_dbt/models/01_project/hello_upper.sql     # 실제로 DB 에 보낸 SQL
```

## 헷갈렸던 점 / 함정
- **`--select` 에 없는 이름을 줘도 실패하지 않는다.** "Nothing to do" 경고와 함께 `success=True`, 결과 0개. CI 에서 오타를 못 잡으니 결과 개수를 확인하거나 (07장) `--warn-error` 를 쓴다.
- **dbt-duckdb 는 프로세스 안에 DuckDB 연결을 계속 들고 있다.** 같은 프로세스에서 `duckdb.connect(path, read_only=True)` 로 다시 열면 "different configuration than existing connections" 로 실패한다. 같은 설정(`duckdb.connect(path)`)으로 열면 공유된다. `tests/conftest.py` 의 `query()` 가 그래서 read_only 를 안 쓴다.
- run SQL 의 `create  table` 은 공백이 두 개다 (Jinja 템플릿의 빈 옵션 자리). 문자열 매칭 대신 정규식을 쓴다.
- `dbt compile` 도 DB 에 **접속은** 한다 (어댑터 초기화, introspection). "DB 를 안 건드린다" 는 relation 을 안 만든다는 뜻이다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `dbt run` 은 모델의 SELECT 를 그대로 실행한다.
  **실제**: `create view "learn"."main"."hello" as (SELECT ...)` 로 감싼다. table 은 `__dbt_tmp` 이름으로 만든 뒤 rename. (`test_run_wraps_the_select_in_a_ddl_and_builds_in_dependency_order`)
- **오해**: `ref('hello')` 는 그냥 `hello` 로 바뀐다.
  **실제**: `"learn"."main"."hello"` 세 단계 fully-qualified 이름으로 바뀐다. (`test_compile_renders_sql_into_target_but_touches_no_relation`)
- **오해**: 존재하지 않는 모델을 `--select` 하면 에러다.
  **실제**: 경고만 내고 성공으로 끝난다. (`test_selecting_nothing_is_a_success_with_zero_results`)

## 스스로 답해볼 질문
1. 원본 데이터(CSV, 외부 테이블)는 dbt 에서 어떻게 참조하나? 모델이 아닌데 `ref` 를 쓸 수 있나? (02장 `source`, `seed`)
2. 매 run 마다 table 을 처음부터 만들면 큰 테이블은 어떻게 하나? (03장 incremental)
3. `hello_upper` 만 `dbt run --select hello_upper` 하면 `hello` 도 다시 만들어지나? (07장 그래프 연산자 `+`)

## 대응 테스트
- [tests/test_01_project.py](../tests/test_01_project.py)

## 참고
- 프로젝트 구조: https://docs.getdbt.com/docs/build/projects
- 모델(SQL): https://docs.getdbt.com/docs/build/sql-models
- ref: https://docs.getdbt.com/reference/dbt-jinja-functions/ref
- 프로그램에서 실행 (dbtRunner): https://docs.getdbt.com/reference/programmatic-invocations
- dbt-duckdb: https://github.com/duckdb/dbt-duckdb
