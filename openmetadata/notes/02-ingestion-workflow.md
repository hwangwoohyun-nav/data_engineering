# 02. ingestion 프레임워크: 워크플로, PostgreSQL 메타데이터 적재, 필터, 멱등

**한 줄 요약**: ingestion 은 서버 밖 Python 프로세스가 **source(커넥터) → [processor] → sink(metadata-rest)** 단계로 `Create*Request` 를 만들어 REST 로 PUT 하는 워크플로이고, YAML 하나(`source`/`sink`/`workflowConfig`) 로 정의해 `metadata ingest -c` 또는 `MetadataWorkflow.create(dict)` 로 돌린다. PostgreSQL 커넥터는 스키마·테이블·뷰·열 타입/길이/정밀도·열 제약·복합 PK/FK(참조 FQN)·주석·뷰 정의를 가져오고, 재실행은 멱등(버전 그대로), 원천 변경은 버전으로 반영되며, 이번 실행에서 안 보인 테이블은 `markDeletedTables`(기본 true) 로 soft delete 된다.

## 핵심 개념

### 워크플로 YAML 과 실행
```yaml
source:
  type: postgres                 # 커넥터 이름
  serviceName: learn_x           # 없으면 만든다 (CreateDatabaseServiceRequest 가 첫 레코드)
  serviceConnection: {config: {type: Postgres, username: learn, authType: {password: ...}, hostPort: 127.0.0.1:15461, database: shop}}
  sourceConfig: {config: {type: DatabaseMetadata, schemaFilterPattern: {excludes: ["^scratch$"]}, tableFilterPattern: {excludes: ["^tmp_.*"]}, markDeletedTables: true, includeViews: true, includeTags: true}}
sink: {type: metadata-rest, config: {}}
workflowConfig:
  loggerLevel: WARN              # DEBUG/INFO/WARN/ERROR 만 (WARNING 은 enum 오류)
  openMetadataServerConfig: {hostPort: http://127.0.0.1:18585/api, authProvider: openmetadata, securityConfig: {jwtToken: <ingestion-bot JWT>}}
```
- 실행: `metadata ingest -c ingest.yaml` (CLI) ≡ `wf = MetadataWorkflow.create(config_dict); wf.execute(); wf.raise_from_status(); wf.stop()`. 둘 다 같은 코드 경로(`metadata.workflow.metadata.MetadataWorkflow`). 결과 `wf.result_status()` 는 `SUCCESS/FAILURE/PARTIAL_SUCCESS`.
- 단계 객체: `wf.source`(Postgres) + `wf.steps`(`[MetadataRestSink]`). 각각 `get_status()` 가 `records`(처리한 Create 요청 문자열 목록, 예 `CreateTableRequest [orders]`), `warnings`, `failures`, `filtered`(`{fqn: "Schema Filtered Out"|"Table Filtered Out"}`) 를 가진다. `raise_from_status()` 는 failures 가 있으면 예외.
- 워크플로는 source 를 열기 전에 **test connection**(CheckAccess 등 단계) 을 돌린다. 비밀번호가 틀리면 `SourceConnectionException: Failed to run the test connection step: CheckAccess`(`metadata.ingestion.connections.test_connections`) 가 나고 서비스는 만들어지지 않는다.
- 서비스 엔티티에 연결 설정이 저장된다. admin 이 `GET /services/databaseServices/name/x` 하면 `authType.password` 는 `*********` 로 마스킹, ingestion-bot 토큰으로 조회하면 원문이 온다 (bot 이 다음 실행 때 쓴다).

### PostgreSQL 커넥터가 가져오는 것 (shop DB 기준)
| 원천 | OpenMetadata |
|---|---|
| 스키마 `sales`, `inventory` | `DatabaseSchema` (`public` 에는 `pg_stat_statements` 확장 뷰가 들어오므로 필터로 뺐다) |
| `COMMENT ON TABLE/COLUMN` | `description` (테이블/열) |
| 열 타입 | `dataType` INT/TEXT/CHAR(`dataLength=2`)/NUMERIC(`precision=10, scale=2`)/TIMESTAMP, `dataTypeDisplay` |
| 열 제약 | `columns[].constraint`: `PRIMARY_KEY`, `NOT_NULL`, `NOT_NULL_UNIQUE`, `NULL` |
| 복합 PK, FK | `tableConstraints[]`: `{constraintType: PRIMARY_KEY, columns: [...]}`, `{constraintType: FOREIGN_KEY, columns, referredColumns: [참조 열 FQN], relationshipType: MANY_TO_ONE|ONE_TO_ONE}` (PK 이자 FK 인 `stock.product_id` 는 ONE_TO_ONE 으로 추정) |
| 뷰 | `tableType: View`, 정의는 `schemaDefinition`(`fields=schemaDefinition` 으로 요청해야 응답에 들어온다; 내용은 `create view sales.v_order_totals as` + `pg_get_viewdef` 정규화 SQL) |
| 일반 테이블 | `tableType: Regular` |

### 재실행과 원천 변경
- 같은 원천을 다시 돌리면 같은 내용의 PUT 이라 테이블/서비스 **버전이 그대로**(01장 PUT 멱등). 두 번째 실행의 source records 는 서비스 생성 요청이 빠져 하나 적다.
- 열 추가 → `changeDescription.fieldsAdded[0].name == "columns"`, minor 버전. 열 삭제 → major(1.x).
- 이번 실행에서 보이지 않은 테이블(원천에서 DROP) 은 `markDeletedTables: true`(기본) 가 **soft delete** 한다(`include=deleted` 로 보임). `false` 면 남긴다. 다시 보이면 restore 된다.
- 같은 이유로 `includeViews: false` 로 돌리면 이미 들어와 있던 뷰도 soft delete 된다 ("안 보임" = "사라짐"). 옵션을 줄일 때 주의.
- 필터 `schemaFilterPattern`/`tableFilterPattern` 은 정규식 `includes`/`excludes` 목록. 걸러진 것은 `filtered` 에 남고 서버엔 안 간다 (필터된 테이블도 다음 실행에서 markDeleted 대상이 아니다 — 처음부터 없었으므로).

## 헷갈렸던 점 / 함정
- `loggerLevel` 은 `WARN` (`WARNING` 은 pydantic enum 검증 실패 → `ParsingConfigurationError`).
- 테스트 정리에서 서비스를 `recursive=true&hardDelete=true` 로 지워야 DB/스키마/테이블이 모두 사라진다. 이름만 남은 soft delete 서비스는 다음 실행에서 409 가 아니라 restore 되어 재사용된다.
- `schemaDefinition` 은 기본 응답/목록에 없다. `fields=schemaDefinition`.
- 워크플로는 프로세스 안에서 동기로 돈다(shop DB 16 테이블 ≈ 3초). 테스트마다 돌려도 부담이 작지만 모듈 픽스처(`shop_service`) 로 한 번만 적재해 공유한다.

## 오해 → 실제
- **오해**: `includeViews: false` 는 이번 실행에서 뷰를 건너뛸 뿐 이미 적재된 뷰는 그대로 둔다.
  **실제**: 이미 들어와 있던 뷰가 soft delete 된다. 이번 실행에서 안 보인 테이블은 모두 markDeleted 대상이기 때문 (`test_include_views_false_marks_existing_view_deleted`).
- **오해**: compose 에 `MASK_PASSWORDS_API=false` 를 두었으니 admin 의 서비스 조회에도 비밀번호 원문이 온다.
  **실제**: admin 에게는 `*********`, ingestion-bot 에게만 원문이다 (`test_workflow_structure_and_status`).
- **오해**: 비밀번호가 틀리면 source 단계가 failures 를 쌓고 `raise_from_status()` 에서 예외가 난다.
  **실제**: 워크플로가 source 를 만들기 전 test connection 에서 `SourceConnectionException` 으로 바로 끝나고, 서비스 엔티티도 생기지 않는다 (`test_bad_credentials_fail_at_test_connection`).
- **오해**: `SourceConnectionException` 은 `metadata.ingestion.api.steps` 에 있다.
  **실제**: `metadata.ingestion.connections.test_connections` 에 있다.

## 대응 테스트
- [tests/test_02_ingestion_workflow.py](../tests/test_02_ingestion_workflow.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/connectors/database/postgres/yaml (PostgreSQL YAML), https://docs.open-metadata.org/latest/connectors/ingestion/workflows/metadata (metadata 워크플로), https://docs.open-metadata.org/latest/connectors/ingestion/workflows/metadata/filter-patterns/database (필터 패턴), https://docs.open-metadata.org/latest/sdk/python/ingestion (SDK 로 워크플로 실행)
