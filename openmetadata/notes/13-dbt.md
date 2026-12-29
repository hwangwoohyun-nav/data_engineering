# 13. dbt 연계: manifest/catalog/run_results 적재, 모델 설명·태그·테스트·계보

**한 줄 요약**: dbt 적재는 DB 에 접속하지 않고 **산출물 파일**(`manifest.json` 필수, `catalog.json`·`run_results.json` 선택) 만 읽는다. 워크플로 `source.type: dbt` + `sourceConfig.config {type: DBT, dbtConfigSource: {dbtConfigType: local, dbt*FilePath}}` 로 돌리면 manifest 의 각 모델을 **`<serviceName>.<database>.<schema>.<name>`** 테이블로 찾아(없으면 경고만) `dataModel`(원문/컴파일 SQL, 경로, upstream, 태그), 설명/열 설명, `meta.owner` 소유자, `dbtTags` 분류의 태그, `ref/source` 에서 나온 계보(`DbtLineage`), dbt 테스트 → TestCase 와 run_results 결과를 붙인다. 즉 **테이블은 먼저 DB 커넥터(또는 API) 로 있어야** 하고, dbt 는 그 위에 메타데이터를 얹는다.

## 핵심 개념

### 산출물 만들기 (dbt 주제 프로젝트)
- 테스트 픽스처가 `uv run --project ../dbt dbt build --exclude resource_type:snapshot` → `dbt docs generate` 를 임시 DuckDB/target 에서 돌린다. 06장 모델(`run_query`) 때문에 `docs generate` 는 build 뒤에만 되고, `docs generate` 는 `run_results.json` 을 `which: generate` 로 덮어쓰므로 build 의 것을 따로 보관한다. flaky/unit test 가 실패하는 프로젝트라 exit 1 이지만 산출물은 완전하다.
- DuckDB 어댑터의 모델은 `database: learn, schema: main`. OpenMetadata 엔 DuckDB 커넥터가 없으므로 테스트는 Postgres 타입 서비스 아래 `learn.main.<모델>` 테이블을 catalog 의 열로 REST 로 만든다(VARCHAR 는 `dataLength` 필수). 어떤 serviceType 이든 FQN 만 맞으면 된다.

### 매칭 규칙
- `fqn.build(serviceName, database, schema, name|alias)`. 못 찾으면 `Unable to find the table '<fqn>' in OpenMetadata` 경고(`searchAcrossDatabases: true` 면 다른 DB 에서도 찾고, `catalogMapping` 으로 database 이름을 바꿀 수 있다). ephemeral/snapshot/operation 노드는 catalog 에 없어 `Unable to find the node or columns in the catalog file` 경고 후 건너뛴다.

### 테이블에 붙는 것
| 항목 | 어디에 | 옵션 |
|---|---|---|
| `dataModel {modelType: DBT, resourceType, path, rawSql, sql, upstream, columns, tags, owners, description}` | 테이블 `fields=dataModel` | 항상 |
| 모델/열 description | 테이블 description, 열 description | `dbtUpdateDescriptions`: **true 면 덮어쓰고, false 면 비어 있을 때만 채운다**. manifest 의 `''` 는 안 쓴다 |
| tags(`tags:`) | 분류 `dbtTags`(`dbtClassificationName`) 의 태그, `labelType: Automated, state: Suggested` | `includeTags` |
| `meta.owner`(또는 `meta.openmetadata.owner`, catalog owner) | 같은 이름의 사용자/팀 → owners | `dbtUpdateOwners`. 없으면 `no user or team was found with name …` 경고 |
| 계보 | `ref`(모델/seed)·`source` → `DbtLineage` 엣지 + `sqlQuery`. ephemeral 은 건너뛰고 그 상류로 | `overrideLineage` |
| exposure | `meta.open_metadata_fqn` 의 엔티티(dashboard 등) 로 모델 → 대시보드 엣지 | manifest 에 meta 가 없으면 경고만 |
| dbt test | 테이블 basic TestSuite(`<table>.testSuite`) 에 TestCase. 열 테스트는 `<table>.<column>.<test>`, singular test 는 테이블 수준. 테스트 이름마다 TestDefinition(`testPlatforms: ["dbt"]`, 열 `positive`/테이블 `assert_no_pending_orders_table`) 생성, `parameterValues` 에 `accepted_values: "paid,refunded"` | run_results 가 있으면 결과도 |
| run_results | `pass → Success`, **`warn → Failed`**(메시지 `Got 1 result, configured to warn if >0`, 인시던트 생성), 시각은 테스트의 `execute completed_at` | 같은 파일로 다시 돌려도 결과가 늘지 않는다 |

## 헷갈렸던 점 / 함정
- dbt 소스는 테이블을 **만들지 않는다**. 09장 TestSuite/TestCase 와 같은 엔티티라 UI 의 Data Quality 탭에 섞여 보인다.
- `uv run --project` 는 `VIRTUAL_ENV` 경고를 내지만 dbt 주제의 venv 로 잘 돈다.
- run_results 의 `warn` 이 OpenMetadata 에선 Failed 라 인시던트가 열린다. dbt 의 severity 구분은 없다.

## 오해 → 실제
- **오해**: `dbtUpdateDescriptions: false` 면 설명을 전혀 안 건드린다.
  **실제**: 비어 있는 설명은 채우고, 있는 설명만 안 덮는다 (`test_update_options`).
- **오해**: `docs generate` → `build` 순서로 산출물을 만들면 된다.
  **실제**: compile 시점에 쿼리하는 모델 때문에 build 가 먼저, 그리고 `docs generate` 가 run_results 를 덮어쓴다 (`artifacts` 픽스처).
- **오해**: dbt 테스트 결과 `warn` 은 OpenMetadata 에서도 경고(Success 와 구분).
  **실제**: `Failed` + 인시던트 (`test_dbt_tests_become_test_cases`).
- **오해**: exposure 는 `url`/`type` 으로 대시보드를 찾는다.
  **실제**: `meta.open_metadata_fqn` 만 본다 (`ingested` 픽스처).
- **오해**: VARCHAR 열은 `dataType` 만 주면 만들어진다.
  **실제**: `dataLength must not be null` 400 (`make_tables`).

## 대응 테스트
- [tests/test_13_dbt.py](../tests/test_13_dbt.py) (`uv sync --group dbt`, dbt 주제 프로젝트 필요)

## 참고
- https://docs.open-metadata.org/latest/connectors/ingestion/workflows/dbt
- https://docs.open-metadata.org/latest/connectors/ingestion/workflows/dbt/ingest-dbt-tags (tags/owner/descriptions 옵션)
- https://docs.open-metadata.org/latest/connectors/ingestion/workflows/dbt/ingest-dbt-lineage
- https://docs.getdbt.com/reference/artifacts/dbt-artifacts
