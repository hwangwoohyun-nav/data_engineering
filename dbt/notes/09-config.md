# 09. 설정 계층과 환경: config 우선순위, custom schema, target

**한 줄 요약**: 같은 설정(`materialized`, `schema`, `tags`, `meta`...)을 세 곳에 쓸 수 있고 우선순위는 **모델 파일 `config()` > 속성 yml `config:` > `dbt_project.yml`** 이다. 모델이 어느 스키마에 만들어지는지는 `target.schema` 와 `config(schema=...)` 를 `generate_schema_name` 매크로가 합쳐 정하는데, 기본은 `<target.schema>_<custom>` 이고 이 매크로를 덮어쓰면 환경(target)별로 규칙을 바꿀 수 있다.

## 핵심 개념
- **세 계층**: (1) `dbt_project.yml` 의 `models: learn_dbt: 09_config: +materialized: table` — 폴더 단위 기본값, `+` 접두. (2) `models/**/*.yml` 의 `models: - name: x  config: {...}` — 모델 단위. (3) 모델 파일 `{{ config(...) }}` — 가장 구체적. 좁은 범위가 이긴다. manifest 의 `config` 가 최종값, `unrendered_config` 가 그 파일에 적힌 원문.
- **target**: `profiles.yml` 의 `outputs` 중 `--target`(기본 `target:`) 으로 고른 것. Jinja 에서 `target.name/schema/type/threads/database` 로 읽힌다. dev/ci/prod 가 같은 DB 파일을 쓰더라도 `schema` 를 달리 해 격리한다.
- **custom schema**: `config(schema='mart')`. 기본 `generate_schema_name` 은 custom 이 없으면 `target.schema`, 있으면 `<target.schema>_<custom>` (`main_mart`). 개발자마다 다른 `target.schema` 를 쓰면 mart 테이블이 서로 안 겹치게 하려는 설계. prod 에서는 접두가 거슬리므로 `macros/generate_schema_name.sql` 로 덮어써 `target.name == 'prod'` 면 custom 만 쓰게 했다 → `mart.renamed_cfg`. `generate_alias_name`, `generate_database_name` 도 같은 방식.
- **alias**: `config(alias='renamed_cfg')` 면 relation 이름만 바뀐다. `ref('cfg_schema')` 는 여전히 **모델 이름**으로 하고 compiled 에서 `"learn"."main_mart"."renamed_cfg"` 로 풀린다. `{{ this.schema }}`, `{{ this.identifier }}` 로 자기 위치를 읽을 수 있다.
- **meta**: 자유 형식 dict. project 의 `+meta: {owner: data-eng}` 를 yml 의 `meta: {owner: analytics}` 가 덮는다. 12장 문서/카탈로그와 운영 자동화(소유자별 알림 등)에 쓴다.
- **`dbt debug`**: profile/target 접속 확인. 없는 target 이면 실패. CI 첫 단계로 둔다.
- **환경 분리 요약**: 코드(모델)는 하나, `profiles.yml` 의 target 으로 어디에 만들지 정하고, `generate_schema_name` 으로 이름 규칙을 정하고, 비밀은 `env_var()` 로 profiles 에만 넣는다 (`DBT_ENV_SECRET_` 접두는 로그에 가려짐. 여기선 미검증).

## 실습 순서
```bash
uv run pytest tests/test_09_config.py -v
cd project && uv run dbt run --select 09_config && uv run dbt run --select 09_config --target prod
uv run dbt show --inline "select table_schema, table_name from information_schema.tables where table_name in ('renamed_cfg','cfg_project') order by 1"
uv run dbt ls --select 09_config --output json --output-keys name,config | head
```

## 헷갈렸던 점 / 함정
- `config(schema='mart')` 라고 썼는데 테이블이 `mart` 에 없어서 당황하기 쉽다. dev 에서는 `main_mart`. 접두를 없애는 건 매크로 덮어쓰기이지 설정이 아니다.
- `alias` 를 쓴 모델을 다른 모델에서 `ref('renamed_cfg')` 로 부르면 "모델 없음" 이다. ref 는 항상 모델(파일) 이름.
- `generate_schema_name` 을 덮어쓰면 08장 snapshot 의 `main_snapshots` 처럼 **이미 있는 테이블의 위치가 바뀔 수 있다**. 프로젝트 초반에 정한다.
- `dbt_project.yml` 의 폴더 설정은 파일의 **실제 경로** 기준이다. 모델을 폴더 사이로 옮기면 설정이 따라 바뀐다 (07장 tag:core 에서도 봤다).

## 오해 → 실제 (테스트로 확인)
실행 전 예측(우선순위, `<target.schema>_<custom>`, prod 덮어쓰기, alias 와 ref 의 관계)이 모두 맞았다. 추가로 확인한 것:
- **오해**: project 의 `+meta` 와 yml 의 `meta` 는 합쳐진다 (owner 가 두 개).
  **실제**: 같은 키는 yml 값으로 덮인다 (`{"owner": "analytics"}`). (`test_config_precedence_file_over_yml_over_project`)
- **오해**: `dbt debug` 는 profile 파일이 있으면 성공한다.
  **실제**: 지정한 target 이 없으면 실패한다. 실제 접속까지 확인. (`test_debug_checks_the_profile_connection`)

## 스스로 답해볼 질문
1. 모델을 만들기 전/후에 SQL 을 끼워 넣으려면 (권한 부여, 인덱스)? (10장 hooks)
2. prod 모델의 열 타입을 바꾸면 하류 팀은 언제 알게 되나? (11장 contracts)

## 대응 테스트
- [tests/test_09_config.py](../tests/test_09_config.py)

## 참고
- 설정 우선순위: https://docs.getdbt.com/reference/configs-and-properties#config-inheritance
- custom schema / generate_schema_name: https://docs.getdbt.com/docs/build/custom-schemas
- alias: https://docs.getdbt.com/docs/build/custom-aliases
- target 변수: https://docs.getdbt.com/reference/dbt-jinja-functions/target
- profiles.yml: https://docs.getdbt.com/docs/core/connect-data-platform/profiles.yml
- 환경변수 비밀: https://docs.getdbt.com/reference/dbt-jinja-functions/env_var#secrets
