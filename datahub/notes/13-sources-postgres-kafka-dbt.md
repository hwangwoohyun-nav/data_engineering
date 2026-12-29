# 13. 다른 주제 서버에서 수집: PostgreSQL, Kafka, dbt

**한 줄 요약**: 같은 인제스천 프레임워크라도 소스마다 "엔터티 모양" 이 다르다. `postgres` 는 **컨테이너(Database → Schema) + Table/View** 에 FK 를 `schemaMetadata.foreignKeys` 로, 뷰 SQL 을 `viewProperties` + `upstreamLineage(type VIEW, query 엔터티)` 로 낸다. `kafka` 는 토픽 하나가 dataset 이고 Schema Registry 의 `<topic>-key/-value` Avro 를 `schemaMetadata`(KafkaSchema, `[key=True]` 경로) 로 펼친다. `dbt` 는 모델 하나를 **엔터티 둘**(`dbt` 플랫폼의 Model + `target_platform` 테이블) 로 내고, 둘을 묶는 `siblings` 는 소스가 아니라 **GMS 의 SiblingAssociationHook** 이 쓴다. dbt test 는 dbt 엔터티에 붙는 assertion + 실행 결과, 모델 실행은 dataProcessInstance 가 된다.

## 핵심 개념

- **postgres 소스**(`host_port/username/password/database`, `schema_pattern`, `include_views`, `include_view_lineage`, `profiling.enabled`): 엔터티 = container(Database, Schema; `containerProperties.customProperties` 에 database/schema/instance) + dataset(subType Table/View) + query(뷰 정의). `browsePathsV2` 는 `[platformInstance urn, DB container urn, Schema container urn]`. 열 코멘트는 `schemaMetadata.fields[].description`, 테이블 코멘트는 `datasetProperties.description`. FK 는 `foreignKeys[{name, sourceFields, foreignFields}]` 이고 **계보가 아니다**(upstreamLineage 없음); 1.9 postgres 소스는 `primaryKeys` 를 비워 둔다(관찰). 뷰는 `viewProperties.viewLogic` + SQL 파서 계보 `upstreams[{type: VIEW, query: urn:li:query:view_…}]` + `queryProperties/querySubjects`. 프로파일은 `datasetProfile`(rowCount/columnCount/fieldProfiles uniqueCount·nullCount·min/max/mean).
- **kafka 소스**(`connection.bootstrap/schema_registry_url`, `topic_patterns`, `topic_subject_map`): 내부 토픽(`_schemas`, `__consumer_offsets`) 은 기본 필터. `datasetProperties.customProperties` 에 Partitions/Replication Factor/토픽 설정/`Schema Name`. `schemaMetadata.platformSchema` 는 `KafkaSchema{documentSchema(=value Avro), keySchema}`, 필드 경로는 `[version=2.0].[type=Order].[type=int].id`, key 는 `[key=True]` 접두사, 중첩 레코드/배열은 `customer.[type=array].[type=string].tags` 처럼 펼친다. 스키마가 없는 토픽은 경고 한 줄 + 속성만(`schema_resolution.enabled` 로 메시지에서 추론 가능).
- **dbt 소스**(`manifest_path/catalog_path/run_results_paths`, `target_platform`, `platform_instance`, `convert_urns_to_lowercase`): `write_semantics` 기본 **PATCH** 라 file 싱크여도 `datahub_api` 가 필요(서버의 태그/용어/소유자와 합치려고). 엔터티: Model/Seed/Snapshot/Source(subTypes) + 노출(exposure → dashboard) + assertion(test 정의, `info.type CUSTOM`, `customProperties.dbt_unique_id`) + assertionRunEvent(run_results, `only_emit_latest_test_result`) + dataProcessInstance(`model_performance`, `runs(direction: OUTGOING)` 에 STARTED/COMPLETE). urn 은 `dbt,<instance>.<db>.<schema>.<name>` 과 `<target_platform>,<db>.<schema>.<name>`(target 쪽엔 `target_platform_instance`). 계보: dbt 모델 ← `ref()` 대상의 **target 테이블**, target 테이블 ← 자기 dbt 모델(COPY, 열 단위 fineGrained) → 체인 `duckdb.stg ← dbt.stg ← duckdb.raw ← dbt.raw`.
- **siblings**: 소스는 `dbt_is_primary_sibling=True`(기본) 면 siblings 를 내지 않는다. GMS 의 `SiblingAssociationHook` 이 MCL 을 보고 dbt 쪽 `primary: true`, target 쪽 `primary: false` 로 양쪽에 쓴다(비동기, `wait_for`). UI 는 둘을 한 페이지로 합쳐 보여 준다. target 테이블에 dbt upstream 이 둘이면 훅이 "unexpected number of dbt upstreams" 로 포기한다.
- **단정 위치**: dbt test 의 assertion 은 **dbt 엔터티**에 붙고(target 테이블의 `assertions.total == 0`), health 도 dbt 쪽에 `ASSERTIONS PASS`.
- **platform_instance**: 소스마다 `platform_instance` 를 주면 urn 의 이름 앞에 `<instance>.` 가 붙고 `dataPlatformInstance.instance`, browsePathsV2 의 첫 항목이 된다. 같은 postgres/kafka 가 여럿일 때 충돌을 막는다.

## 헷갈렸던 점 / 함정

- `dbt docs generate` 는 `run_results.json` 을 **덮어쓰고**(args.which=generate), 소스는 "run results file is from a dbt docs generate command… Skipping" 으로 테스트 결과를 버린다. `build → docs generate → build` 순서로 만들거나 build 의 run_results 를 따로 보관한다.
- catalog 에 없는 노드(실패한 incremental 모델, 스냅샷, on-run hook) 는 "Node missing from catalog" 경고와 함께 스키마 없이 들어간다.
- dbt 소스를 두 번 다른 `platform_instance` 로 넣으면 target 테이블이 두 dbt 모델의 downstream 이 되어 훅이 siblings 를 안 만든다. 실험 뒤엔 dbt·target·assertion·dataProcessInstance·dashboard 를 전부 지운다.
- `searchAcrossLineage` 의 다단계 결과는 모든 엔터티가 인덱스된 뒤에야 완전하다(06장). 바로 조회하면 2단계가 빠진다.
- Kafka 토픽 이름에 `_` 대신 `-` 를 쓴다(둘을 섞으면 브로커 경고). Schema Registry 삭제는 soft → `?permanent=true` 두 번.

## 오해 → 실제

- **오해**: dbt 모델과 그것이 만든 테이블은 엔터티 하나다.
  **실제**: 둘이고(urn 둘) siblings 로 묶인다. 단정은 dbt 쪽에만. `test_dbt_source_entities_in_gms`.
- **오해**: 외래키는 계보(upstreamLineage) 로 잡힌다.
  **실제**: `schemaMetadata.foreignKeys` 로만 남고 계보는 뷰(SQL) 에서만. `test_postgres_source_schema_fk_view_lineage_profile`.
- **오해**: file 싱크로 dbt 를 돌리면 siblings aspect 가 파일에 있다.
  **실제**: 없다. siblings 는 GMS 훅이 만든다. `test_dbt_source_patch_semantics_needs_graph`.

## 스스로 답해볼 질문

- 같은 잡을 두 번 돌리면 엔터티가 늘어나나? → 같은 `platform_instance` 면 같은 urn 이라 늘지 않는다(assertionRunEvent/dataProcessInstance 만 쌓인다).
- 뷰의 계보는 어디서 오나? → 소스가 뷰 정의 SQL 을 파싱해 `upstreamLineage(type VIEW)` + query 엔터티로.

## 대응 테스트

- [tests/test_13_sources_postgres_kafka_dbt.py](../tests/test_13_sources_postgres_kafka_dbt.py) (postgres 주제 서버 15440, kafka 주제 브로커 19092 + Schema Registry 18081, dbt 주제 프로젝트가 없으면 해당 테스트 skip; dbt 픽스처가 임시 DuckDB 로 build/docs generate 를 돌린다)

## 참고

- postgres 소스: https://docs.datahub.com/docs/generated/ingestion/sources/postgres
- kafka 소스: https://docs.datahub.com/docs/generated/ingestion/sources/kafka
- dbt 소스: https://docs.datahub.com/docs/generated/ingestion/sources/dbt
- platform instance: https://docs.datahub.com/docs/platform-instances
- container 엔터티: https://docs.datahub.com/docs/generated/metamodel/entities/container
- 프로파일링: https://docs.datahub.com/docs/metadata-ingestion/docs/dev_guides/profiling_ingestions
