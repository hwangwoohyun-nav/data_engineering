# 07. DAG 선택과 state: `--select`, `state:modified`, `--defer`

**한 줄 요약**: dbt 의 모든 명령은 manifest 의 DAG 에서 노드 집합을 **고른 뒤** 의존 순서대로 실행한다. 고르는 문법이 `--select/--exclude` (이름, `+`/`@` 그래프 연산자, `tag:`/`path:`/`config.`/`source:`/`test_type:` 메서드, `,` 교집합, 공백 합집합) 이고, 이전 실행의 manifest 를 `--state` 로 주면 `state:modified` 로 **바뀐 것만** 고를 수 있다. `--defer` 는 고르지 않은 상류 ref 를 state 쪽(prod) relation 으로 돌려 CI 가 상류를 다시 만들지 않게 한다 (slim CI).

## 핵심 개념
- **그래프 연산자**: `+x` 상류 전부, `x+` 하류 전부, `1+x` 한 단계만, `@x` = x 와 상류, 그리고 그 상류들의 하류까지 (CI 에서 "관련된 것 전부"). `--resource-type model` 로 종류를 좁힌다.
- **메서드 셀렉터**: `tag:core` (dbt_project.yml 에 `04_tests: +tags: ["core"]`), `path:models/02_sources`, `config.materialized:incremental`, `source:raw+` (소스의 하류), `test_type:unit|data`, `test_name:positive`, `resource_type:seed`, `package:`, `exposure:` 등.
- **집합 연산**: `a,b` 교집합 (`tag:core,config.materialized:view` → 없음), `a b` 합집합, `--exclude` 차집합. `dbt ls --output name` 으로 결과를 미리 본다.
- **indirect selection** (테스트가 딸려오는 규칙): 기본 `eager` 는 선택된 노드 **하나라도** 참조하는 테스트를 포함 (orders 만 골라도 orders↔customers relationships 테스트 포함). `cautious` 는 참조하는 모든 노드가 선택돼야, `buildable` 은 그 중간, `empty` 는 안 가져온다.
- **state:modified**: `--state <디렉터리>` 의 `manifest.json` 과 현재 프로젝트를 비교해 본문/설정/yml 이 바뀐 노드. 바뀐 모델에 붙은 테스트는 `+` 없이도 포함된다. `state:modified+` 가 CI 의 기본 선택. `state:new`, `result:error`(`dbt retry` 의 원리, 10장) 도 있다.
- **--defer**: 선택되지 않은 상류 ref 를 현재 target 대신 state manifest 에 적힌 relation 으로 바꾼다. `--target ci` 로 `ci` 스키마에 바뀐 모델만 만들면서 안 바뀐 `orders` 는 `"learn"."main"."orders"` 를 읽는다. `--favor-state` 는 현재 target 에 같은 이름이 있어도 state 쪽을 우선.
- **--empty**: ref/source 를 `(select * from x where false limit 0)` 로 감싸 스키마만 만든다. CI 에서 0 행으로 전체 DAG 를 돌려 SQL 오류만 잡거나, 05장 unit test 의 "상류 relation 이 있어야 한다" 를 싸게 만족시킬 때.
- **실행 순서와 threads**: 선택 결과를 위상 정렬해 `threads` 개까지 동시에 돌리되 부모가 끝나야 자식이 시작한다. `run_results.json` 의 timing 으로 확인된다.
- **--warn-error**: 모든 경고를 에러로. 빈 선택("does not match any enabled nodes") 뿐 아니라 **deprecation 경고도** 에러가 된다. 실제로 11장에서 deprecated 버전 모델이 생기자 이 테스트가 그 경고에 먼저 걸렸다. 원하는 경고만 올리려면 `--warn-error-options '{"error": ["NoNodesForSelectionCriteria"]}'`.
- **테스트 기대값의 수명**: `orders+` 같은 하류 집합은 뒤 장에서 모델이 늘 때마다 바뀐다. 정확한 목록 대신 부분집합으로 단정하거나 `--exclude path:models/11_contracts path:models/12_docs` 처럼 경로로 뒤 장을 뺀다.

## 실습 순서
```bash
uv run pytest tests/test_07_selection.py -v
cd project && uv run dbt ls --select +order_summary --output name
uv run dbt ls --select orders --resource-type test --indirect-selection cautious
uv run dbt run && cp target/manifest.json /tmp/prod_manifest.json      # prod 상태 보관
echo "-- v2" >> models/04_tests/customers.sql
uv run dbt ls --select state:modified+ --state /tmp && git checkout models/04_tests/customers.sql
```

## 헷갈렸던 점 / 함정
- `--warn-error` 를 켜자 "Nothing to do" 가 아니라 **deprecation 경고**가 먼저 에러가 됐다. 04장 yml 의 `relationships: to:` 처럼 테스트 인자를 바로 적는 옛 표기가 1.12 에서 deprecated 고, `arguments:` 아래로 옮겨야 한다. 경고 본문은 "does not match any enabled nodes" 다.
- `config.materialized:incremental` 로 고르면 그 모델의 **unit test 노드도** 걸린다 (config 를 물려받음). `--resource-type model` 을 같이 쓴다.
- `--empty` 로 ci 스키마에 모델을 만들 때 seed 를 ref 하면 ci 에 seed 가 없어서 실패한다. `--defer --state` 를 같이 줘야 seed 도 prod 것을 본다.
- `tag:core` 는 04 폴더 설정이라 05 폴더의 `customer_tier` 는 core 가 아니다. 폴더 기준 config 는 **파일 위치**를 따른다.
- 테스트가 프로젝트 파일(`customers.sql`)을 고쳤다가 되돌린다. 중단되면 `git checkout dbt/project/models/04_tests/customers.sql`.

## 오해 → 실제 (테스트로 확인)
- **오해**: `state:modified` 는 바뀐 모델만 고른다. 테스트는 `+` 를 붙여야 온다.
  **실제**: 바뀐 모델에 붙은 데이터 테스트 3개가 `+` 없이 같이 온다. (`test_state_modified_compares_against_a_saved_manifest`)
- **오해**: `--warn-error` 에서 빈 선택은 "Nothing to do" 메시지로 실패한다.
  **실제**: 먼저 만난 경고(deprecation)가 에러가 됐고, 그것을 고친 뒤의 메시지는 "does not match any enabled nodes". (`test_warn_error_turns_an_empty_selection_into_a_failure`)
- **오해**: `--defer` 를 주면 선택된 모델의 ref 가 모두 state 쪽을 본다.
  **실제**: **선택되지 않은** 상류만 state 쪽. 같이 선택된 `customers` 는 ci 스키마의 새 것을 본다. (`test_defer_points_unselected_upstream_refs_at_the_state_relations`)

## 스스로 답해볼 질문
1. 원본 행이 바뀐 "이력" 을 남기려면 모델로 되나? (08장 snapshot)
2. `--target ci` 가 스키마를 `ci` 로 바꾸는 규칙은 어디서 정해지나? 모델별로 다른 스키마를 주려면? (09장 `generate_schema_name`)

## 대응 테스트
- [tests/test_07_selection.py](../tests/test_07_selection.py)

## 참고
- Node selection 문법: https://docs.getdbt.com/reference/node-selection/syntax
- 그래프 연산자: https://docs.getdbt.com/reference/node-selection/graph-operators
- 메서드: https://docs.getdbt.com/reference/node-selection/methods
- state 비교: https://docs.getdbt.com/reference/node-selection/state-comparison-caveats
- defer: https://docs.getdbt.com/reference/node-selection/defer
- 테스트 간접 선택: https://docs.getdbt.com/reference/node-selection/test-selection-examples#indirect-selection
- 테스트 `arguments:` 표기: https://docs.getdbt.com/reference/resource-properties/data-tests#arguments
