# 10. hooks, run-operation, 아티팩트, retry

**한 줄 요약**: 모델 앞뒤에 SQL 을 끼우는 `pre_hook`/`post_hook`, 명령 전체의 앞뒤에 끼우는 `on-run-start`/`on-run-end`(여기서는 `results` 로 모든 노드 결과를 받는다), 모델 없이 매크로만 실행하는 `dbt run-operation`, 그리고 매 실행이 남기는 `target/run_results.json`·`manifest.json` 이 dbt 를 **운영 파이프라인에 끼워 넣는 접점**이다. `dbt retry` 는 직전 run_results 의 error/skipped 노드만 다시 돌린다.

## 핵심 개념
- **pre_hook / post_hook**: `config(pre_hook=[...], post_hook=[...])`. 각 SQL 은 모델 DDL 과 **별도 statement** 로 (run SQL 파일에는 안 들어간다) 모델 직전/직후에 실행된다. `{{ this }}` 가 그 모델의 relation. 용도: 권한 부여, 인덱스, 감사 기록. 여러 개면 목록 순서.
- **on-run-start / on-run-end**: `dbt_project.yml` 최상위. run/build/seed/snapshot/test 등 **모든 명령**의 앞뒤에서 한 번씩. on-run-end 에서만 `results` (각 노드의 `node.name`, `status`, `execution_time`, `message`...) 와 `invocation_id` 를 쓸 수 있다. 노드가 실패해도 on-run-end 는 돈다 → 실행 로그 테이블(`main.run_log`)에 남기기 좋다.
- **run-operation**: `dbt run-operation create_marker --args '{name: ten}'`. 매크로를 그냥 실행한다 (정리 작업, 권한, 일회성 DDL). 노드가 아니므로 on-run-end 의 `results` 에 들어가지 않는다. `log(msg, info=True)` 로 출력.
- **run_results.json**: `metadata`(dbt_version, invocation_id, generated_at), `args`(어떤 명령·옵션이었나, `which`), `results[]`(unique_id, status, timing[compile, execute], execution_time, adapter_response, message, failures, relation_name), `elapsed_time`. 명령마다 **덮어쓴다** (run-operation 도 쓴다). 오케스트레이터가 성공/실패/소요시간을 읽는 곳.
- **manifest.json**: 프로젝트의 전부. `nodes`(모델/테스트/seed/snapshot), `sources`, `macros`(패키지 것 포함), `docs`, `parent_map`/`child_map`(lineage), `metadata`. 07장 `--state` 가 비교하는 파일이자 12장 docs 의 재료.
- **dbt retry**: `target/run_results.json` 을 읽어 `result:error+ result:skipped` 에 해당하는 노드만 **같은 인자로** 다시 돌린다 (`hello` 는 다시 안 돈다). 원인이 바깥(원본 테이블 없음, 권한)인 일시 실패에 적합. 원인이 코드면 고치고 retry 해도 되지만 `--vars` 같은 인자는 전과 같다.
- **1.12 결과 구조**: `dbtRunner` 의 `results` 에 `learn_dbt-on-run-start-0`/`-on-run-end-0` 같은 **hook 노드**도 들어 있다 (`resource_type == 'operation'`). 모델만 세려면 걸러야 한다 (이 레포의 `tests/conftest.py` 가 `results` 에서 빼고 원본을 `all_results` 에 둔다. 안 그러면 01~09장의 `results` 단정이 전부 깨진다). on-run-end 의 `results` 에는 hook 자신이 없다.

## 실습 순서
```bash
uv run pytest tests/test_10_hooks.py -v
cd project && uv run dbt run --select audited && uv run dbt show --inline "select * from main.model_audit order by logged_at"
uv run dbt run-operation create_marker --args '{name: manual}'
uv run dbt run --select flaky+ ; uv run dbt show --inline "create table raw.flag as select 1" ; uv run dbt retry
python -c "import json; r=json.load(open('target/run_results.json')); print(r['args']['which'], [(x['unique_id'], x['status']) for x in r['results']])"
```

## 헷갈렸던 점 / 함정
- 감사 테이블 열 이름 `at` 은 DuckDB **예약어**라 `create table` 이 파싱 에러. hook 안의 SQL 오류는 명령 전체를 실패시키고, on-run-start 가 실패하면 모든 노드가 skip 된다 (`skip_nodes_if_on_run_start_fails` 기본 True).
- DuckDB `now()` 는 `TIMESTAMP WITH TIME ZONE` 이라 Python 에서 naive `TIMESTAMP` 열과 비교하면 `TypeError`. 모델에서 `now()::timestamp` 로 맞췄다.
- 프로젝트 hook 은 **모든 모듈/명령**에 적용된다. 이 장의 on-run-start 가 다른 장 테스트의 DB 에도 `main.model_audit`, `main.run_log` 를 만든다. "테이블 개수" 를 세는 assert 는 스키마를 좁혀야 한다.
- run_results.json 은 덮어쓰기라, `dbt run` 뒤 `dbt test` 를 하면 run 의 결과는 사라진다. 보관하려면 명령마다 복사한다 (Airflow 에서 13장).
- `dbt retry` 는 `target-path` 의 run_results 를 쓴다. 다른 target-path 로 돌렸으면 `--state` 로 지정한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `dbtRunner` 결과의 `results` 는 선택한 노드(모델·테스트)만이다.
  **실제**: 1.12 에서는 `on-run-start`/`on-run-end` hook 이 노드로 함께 온다. on-run-end 매크로가 받는 `results` 에는 없다. (`test_on_run_end_receives_results_of_every_node`)
- **오해**: hook SQL 은 run SQL 파일(`target/run/...`)에 모델 DDL 과 같이 들어간다.
  **실제**: 파일에는 DDL 만. hook 은 별도 statement 로 실행된다. (`test_pre_and_post_hooks_wrap_the_model_and_see_this`)
- **오해**: run-operation 으로 실행한 매크로도 on-run-end `results` 에 기록된다.
  **실제**: 기록되지 않는다 (노드가 아니다). 단 run_results.json 의 `args.which` 는 `run-operation` 으로 바뀐다. (`test_run_operation_calls_a_macro_without_any_model`)

## 스스로 답해볼 질문
1. `orders` 의 `amount` 를 varchar 로 바꾸면 하류 `order_summary` 는 언제 깨지나? 미리 막으려면? (11장 contracts)
2. run_results 를 Airflow 태스크가 읽어 실패한 모델만 알림을 보내려면? (13장)

## 대응 테스트
- [tests/test_10_hooks.py](../tests/test_10_hooks.py)

## 참고
- Hooks & operations: https://docs.getdbt.com/docs/build/hooks-operations
- pre/post hook 설정: https://docs.getdbt.com/reference/resource-configs/pre-hook-post-hook
- on-run-start/end: https://docs.getdbt.com/reference/project-configs/on-run-start-on-run-end
- run_results.json: https://docs.getdbt.com/reference/artifacts/run-results-json
- manifest.json: https://docs.getdbt.com/reference/artifacts/manifest-json
- dbt retry: https://docs.getdbt.com/reference/commands/retry
