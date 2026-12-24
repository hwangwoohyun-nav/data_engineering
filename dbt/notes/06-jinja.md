# 06. Jinja, macro, 패키지

**한 줄 요약**: 모델 파일은 SQL 이 아니라 "SQL 을 만들어 내는 Jinja 템플릿" 이다. `ref/source/var/env_var/config` 는 전부 Jinja 함수이고, 반복되는 SQL 조각은 `macros/*.sql` 의 `{% macro %}` 로 빼며, 남이 만든 매크로는 `packages.yml` + `dbt deps` 로 가져온다. Jinja 는 **두 번** 평가된다: parse 때(`execute=False`, DB 질의 불가, config/ref 추출용) 와 run 때(`execute=True`, compiled SQL 생성).

## 핵심 개념
- **문법**: `{{ 식 }}` 출력, `{% 문 %}` 제어(set/if/for/macro), `{# 주석 #}`. `{%-`/`-%}` 는 공백 제거. `return()` 으로 매크로가 값(리스트/dict)을 돌려줄 수 있다.
- **parse vs run**: `dbt parse` 는 모든 모델을 한 번 렌더링해 `config()`, `ref()`, `source()` 를 **수집**한다. 이때 `execute` 는 False 고 `run_query()` 는 None 을 돌려준다. 실제 SQL 은 run/compile 때 `execute=True` 로 다시 렌더링된다. 그래서 `config(tags=statuses())` 는 manifest 에 `['parse_time']` 으로 남고, SQL 본문의 `statuses()` 는 실제 DB 값(`paid, pending, refunded`)이 된다.
- **run_query / execute guard**: DB 를 읽어 SQL 을 만들 때는 `{% if execute %}` 로 감싼다. 안 그러면 parse 에서 `None.columns` 로 죽는다. 결과는 agate 테이블: `rows.columns[0].values()`.
- **var()**: 우선순위 `--vars '{k: v}'` > `dbt_project.yml` 의 `vars:` > `var('k', 기본값)`. 기본값도 없고 안 주면 compile 에러.
- **env_var()**: `env_var('NAME', '기본값')`. 렌더링 시점의 환경변수. `DBT_ENV_SECRET_` 접두 변수는 profiles/packages 에서만 쓰고 로그에 가려진다 (여기선 미검증).
- **adapter.dispatch**: `adapter.dispatch('now_text')()` 가 `duckdb__now_text` 가 있으면 그것을, 없으면 `default__now_text` 를 고른다. 어댑터마다 SQL 방언이 다른 매크로를 한 이름으로 쓰는 방식. dbt_utils 가 전부 이렇게 되어 있다.
- **패키지**: `packages.yml` 에 `package: dbt-labs/dbt_utils, version: [">=1.3.0", "<2.0.0"]` → `dbt deps` 가 `dbt_packages/`(gitignore) 에 설치하고 `package-lock.yml`(커밋) 에 정확한 버전(1.4.2) 을 고정한다. `{{ dbt_utils.generate_surrogate_key([...]) }}` 는 `md5(coalesce(cast(... as varchar), '') || '-' || ...)` 로 펼쳐진다.
- **`dbt compile --inline "..."`**: 모델 파일 없이 Jinja 조각을 렌더링해 본다. 매크로 디버깅에 편하다.

## 실습 순서
```bash
uv run pytest tests/test_06_jinja.py -v
cd project && uv run dbt deps && uv run dbt compile --select jinja_context --vars '{since: "2024-03-05"}'
cat target/compiled/learn_dbt/models/06_jinja/jinja_context.sql
uv run dbt compile --inline "select {{ to_cents('1.5') }}"
```

## 헷갈렸던 점 / 함정
- **`ref()` 가 매크로의 `{% if execute %}` 분기 안에만 있으면** parse 때 그 분기를 안 타서 의존성을 못 잡고, run 때 "dbt was unable to infer all dependencies" 로 실패한다. 모델 맨 위에 `-- depends_on: {{ ref('orders') }}` 주석을 두면 된다. `order_status_pivot` 은 본문에 `from {{ ref('orders') }}` 가 있어서 괜찮았다.
- `config()` 안의 값은 parse 때 고정된다. DB 를 읽어 config 를 정할 수 없다.
- `run_query` 는 모델마다 run 할 때마다 쿼리를 한 번 더 보낸다. 큰 테이블에 쓰면 run 이 느려진다.
- `packages.yml` 이 있는데 `dbt deps` 를 안 하면 **프로젝트 전체 파싱이 실패**한다 (`dbt_utils is undefined`). 이 레포의 `tests/conftest.py` 가 세션 시작에 자동 설치한다.
- `var()` 에 기본값 없이 쓰고 어디서도 안 주면 **그 모델을 select 하지 않아도** parse 단계에서 에러다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `run_query` 를 쓰는 매크로는 어디서든 DB 값을 돌려준다.
  **실제**: parse 때는 `execute=False` 라 guard 분기(`['parse_time']`)가 쓰이고, 그 값이 manifest 의 tags 로 남는다. SQL 본문은 run 때 실제 값. (`test_execute_is_false_at_parse_time_and_true_at_run_time`)
- **오해**: 매크로 안에서 `ref()` 를 호출하면 모델 본문에 없어도 의존성이 잡힌다.
  **실제**: 조건 분기 안이면 못 잡는다. `-- depends_on:` 힌트가 필요. (`test_ref_hidden_in_a_macro_branch_needs_a_depends_on_hint`)
- **오해**: `dbt_project.yml` 의 `vars` 가 가장 우선한다.
  **실제**: `--vars` 가 이긴다. (`test_vars_precedence_cli_over_project_over_default`)

## 스스로 답해볼 질문
1. 모델을 "바뀐 것만" 돌리려면 dbt 는 무엇을 비교하나? (07장 state:modified, manifest)
2. 매크로를 모델 없이 그냥 실행하려면? (10장 run-operation)

## 대응 테스트
- [tests/test_06_jinja.py](../tests/test_06_jinja.py)

## 참고
- Jinja & macros: https://docs.getdbt.com/docs/build/jinja-macros
- execute: https://docs.getdbt.com/reference/dbt-jinja-functions/execute
- run_query: https://docs.getdbt.com/reference/dbt-jinja-functions/run_query
- var / env_var: https://docs.getdbt.com/reference/dbt-jinja-functions/var , https://docs.getdbt.com/reference/dbt-jinja-functions/env_var
- adapter.dispatch: https://docs.getdbt.com/reference/dbt-jinja-functions/dispatch
- 패키지: https://docs.getdbt.com/docs/build/packages
- 의존성 힌트 (depends_on): https://docs.getdbt.com/reference/dbt-jinja-functions/ref#forcing-dependencies
