# 14. dbt 연계 — dagster-dbt 로 모델은 asset, 테스트는 check

**한 줄 요약**: `dagster-dbt` 는 dbt **manifest** 를 읽어 모델/seed/snapshot 을 asset 으로, `ref`/`source` 를 의존으로, 테스트를 asset check 로 만들고(`@dbt_assets`), 실행은 `DbtCliResource` 가 `dbt build` 한 번으로 돌리며 이벤트를 스트리밍해 Dagster 이벤트로 바꾼다. 선택한 asset 만 materialize 하면 `--select` 로 번역된다.

## 핵심 개념

### 로드
- `DbtProject(project_dir=…, profiles_dir=, target=, packaged_project_dir=, prepare_project_cli_args=)` → `manifest_path`. `prepare_if_dev()` 는 `dg dev` 일 때만 `dbt parse` 로 manifest 를 만들고, 배포 땐 `dagster-dbt project prepare-and-package` 로 미리 만든다. 테스트/첫 로드에서 없으면 `dbt_project.preparer.prepare(dbt_project)`.
- `@dbt_assets(manifest=, project=, select=, exclude=, dagster_dbt_translator=, partitions_def=, name=)` 함수 안에서 `yield from dbt.cli(["build"], context=context).stream()`. `dbt` 인자는 반드시 `DbtCliResource` 타입 힌트 (없으면 asset 입력으로 오해해 `Invalid asset dependencies`).
- 기본 매핑(`DagsterDbtTranslator`): key = (schema 설정이 있으면 `schema/`)모델명, source = `<source>/<table>`, group = dbt group 또는 `meta.dagster.group`, owners = `meta.dagster.owners`, tags = dbt tags(값 빈 문자열) + `dagster/kind/dbt`·`dagster/kind/<adapter>`, description = dbt description + Raw SQL, code_version = dbt checksum(sha1 40자), metadata = `dagster/column_schema`(yml columns)·`dagster/table_name`·`dagster-dbt/materialization_type`·`dagster_dbt/unique_id`, `enable_code_references=True` 면 `dagster/code_references` 로 SQL 파일. 커스터마이즈는 translator 상속(`get_asset_key/get_group_name/get_owners/get_tags/get_metadata/get_automation_condition …`) 또는 `map_asset_specs`.
- 테스트 → check: generic(`unique_…`), singular(ref 가 하나인 것), `DagsterDbtTranslatorSettings(enable_source_tests_as_checks=True)` 면 source 테스트(`source_not_null_…`) 까지. dbt `severity: warn` 은 check WARN 이라 실패해도 run 은 성공. unit test 는 check 가 아니므로 `exclude="resource_type:unit_test"`.
- Dagster asset 과 연결: source 를 Dagster 가 만들 땐 `@asset(key=get_asset_key_for_source([dbt_assets], "source"))`(여러 테이블은 `get_asset_keys_by_output_name_for_source`), 모델의 하류는 `deps=[get_asset_key_for_model([dbt_assets], "customers")]`. 선택/스케줄은 `build_dbt_asset_selection([dbt_assets], dbt_select="tag:daily")`(dbt 셀렉터 문법, `.downstream()` 가능) 와 `build_schedule_from_dbt_selection(job_name=, cron_schedule=, dbt_select=)`.

### 실행
- `DbtCliResource(project_dir=DbtProject|str, profiles_dir=, target=, global_config_flags=, dbt_executable=)`. `.cli(args, context=, manifest=, raise_on_error=)` → `DbtCliInvocation`: `.stream()`(Dagster 이벤트 — Output/MaterializeResult/AssetCheckResult/Observation), `.stream_raw_events()`, `.wait()`, `.is_successful()`, `.get_artifact("run_results.json"|"manifest.json"|…)`, `.dbt_command`. context 없이도 호출할 수 있다.
- 부분 실행: Dagster 선택을 `--select learn_dagster_dbt.marts.customers` 처럼 fqn 으로 번역하고 `exclude` 는 항상 붙는다. 전체면 `--select fqn:*`. 선택한 모델의 테스트만 돈다. 실행 전 프로젝트를 임시 디렉터리로 복사한다.
- `Config` 로 플래그 조절(`--full-refresh`). 증분 모델은 별도 `@dbt_assets(select="tag:incremental", partitions_def=)` 에서 `context.partition_time_window` 를 `--vars` 로 넘기고 SQL 이 `is_incremental()` 안에서 필터한다. 첫 실행은 테이블이 없어 전체 적재.
- materialization 메타데이터 기본은 run_results 요약(`status`, `Execution Duration`, `unique_id`, `invocation_id`). `.stream().fetch_row_counts().fetch_column_metadata()` 를 붙이면 어댑터로 DB 를 읽어 `dagster/row_count`(table 만), 실제 `dagster/column_schema`, `dagster/column_lineage` 를 더한다. 이 어댑터 연결이 프로세스에 남는다(DuckDB 는 이후 같은 파일을 다른 설정으로 못 연다).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| `BashOperator("dbt build")` 또는 Cosmos 로 모델별 task | `@dbt_assets` 하나가 모델별 asset 으로 펼쳐지고 실행은 한 번의 `dbt build` |
| 부분 실행은 사람이 `--select` 를 쓴다 | UI/API 에서 asset 을 고르면 `--select` 로 번역 |
| dbt 테스트 결과는 로그 | asset check 로 기록·조회 |
| Dataset 으로 source 연결 | `get_asset_key_for_source` 로 Dagster asset 이 source 를 생산 |

## 헷갈렸던 점 / 함정
- `fetch_row_counts/fetch_column_metadata` 뒤 같은 프로세스에서 `duckdb.connect(path)` 는 `Can't open a connection to same database file with a different configuration` 로 실패한다. 테스트에선 그 실행을 마지막에 두고 config 로 켠다.
- manifest 는 `dbt_project/target/` 에 생기고 gitignore 한다(`dbt_project/.gitignore`). `dbt parse` 가 2초쯤 걸린다.
- `--select` 로 선택되지 않은 모델의 check 는 돌지 않으므로 "모델 없이 check 만" 은 `AssetSelection.checks_for_assets` 로 따로 띄운다.

## 오해 → 실제
- **오해**: 코드 버전은 Dagster 가 SQL 을 해시한 32자(md5) 다.
  **실제**: dbt manifest 의 checksum(sha1, 40자) 을 그대로 쓴다 (`test_manifest_becomes_assets_and_checks`).
- **오해**: `fetch_column_metadata` 의 타입은 yml 의 `data_type` 처럼 `VARCHAR` 로 온다.
  **실제**: 어댑터가 돌려주는 그대로(`character varying(256)`) 다 (`test_fetch_row_counts_and_column_metadata_last`).

## 대응 테스트
- [tests/test_14_dbt.py](../tests/test_14_dbt.py) — 정의: [src/learn_dagster/defs/14_dbt/dbt.py](../src/learn_dagster/defs/14_dbt/dbt.py), dbt 프로젝트: [dbt_project/](../dbt_project/)

## 참고
- 개요(Pythonic): https://docs.dagster.io/integrations/libraries/dbt/dbt-pythonic , 컴포넌트: https://docs.dagster.io/integrations/libraries/dbt
- 레퍼런스: https://docs.dagster.io/integrations/libraries/dbt/reference
- 패턴(스냅샷 pool, microbatch): https://docs.dagster.io/integrations/libraries/dbt/dbt-patterns
- API: https://docs.dagster.io/api/libraries/dagster-dbt
