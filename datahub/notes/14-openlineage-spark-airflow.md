# 14. 파이프라인 계보: OpenLineage, Spark, Airflow 플러그인

**한 줄 요약**: "어떤 잡이 어떤 데이터를 읽고 썼나" 는 dataset 끼리의 `upstreamLineage` 가 아니라 **DataFlow(파이프라인) → DataJob(태스크) 의 입출력 엣지**(`dataJobInputOutput`) 와 실행 단위 **DataProcessInstance**(`dataProcessInstanceRunEvent` STARTED/COMPLETE SUCCESS|FAILURE) 로 들어온다. 세 경로 모두 결국 같은 모델을 채운다: GMS 의 **OpenLineage 엔드포인트**(`POST /openapi/openlineage/api/v1/lineage` 에 RunEvent), **Spark 리스너**(`acryl-spark-lineage` jar 가 OpenLineage 이벤트를 만들어 REST/file/kafka 로 emit), **Airflow 플러그인**(`acryl-datahub-airflow-plugin` 리스너가 DAG/Task/inlets/outlets 를 emit).

## 핵심 개념

- **OpenLineage → URN**: `job.name` 의 첫 점 앞이 DataFlow 이름(`etl.daily_orders` → flow `etl`, job `daily_orders`), `job.namespace` 가 cluster, orchestrator(플랫폼) 는 `DATAHUB_OPENLINEAGE_ORCHESTRATOR` → `run.facets.processing_engine.name` → producer URL 패턴(`github.com/apache/airflow` → `airflow`) 순으로 정한다. 못 정하면 **500 "Unable to determine orchestrator"**. 결과: `urn:li:dataFlow:(learn-engine,etl,<ns>)`, `urn:li:dataJob:(<flow>,etl.daily_orders)`(job 이름은 점 포함 그대로), dataset 은 namespace 스킴 → 플랫폼(`postgres://host:port` → `postgres`, `s3://bucket` → `s3,bucket/<name>`), `run.runId` 가 그대로 `urn:li:dataProcessInstance:<runId>`. `schema` facet 은 `schemaMetadata`, `columnLineage` 는 fineGrained, `errorMessage` 는 FAIL 의 결과. 같은 잡을 다시 돌리면 DataJob 은 하나, 인스턴스만 는다.
- **DataProcessInstance**: `dataProcessInstanceRelationships.parentTemplate` = DataJob, `…Input/Output` = 그 실행의 입출력, `dataProcessInstanceRunEvent`(timeseries) 가 `STARTED` → `COMPLETE{result.type SUCCESS|FAILURE, nativeResultType COMPLETE|FAIL}`. GraphQL `dataJob.runs` / `dataset.runs(direction)` 으로 본다. timeseries 라 인덱스는 비동기.
- **Spark 리스너**: `spark.jars.packages=io.acryl:acryl-spark-lineage_2.13:1.9.0.8`(Spark 4 는 Scala 2.13 빌드, jar 버전 = DataHub 릴리스), `spark.extraListeners=datahub.spark.DatahubSparkListener`, `spark.datahub.emitter=rest|file|kafka`, `spark.datahub.rest.server`, `spark.datahub.metadata.dataset.materialize=true`(기본 false 면 dataset 엔터티 없이 엣지만), `…include_schema_metadata=true`, `spark.datahub.coalesce_jobs`(기본 true: 앱당 DataJob 하나에 모든 입출력), `spark.datahub.flow_name`, `spark.datahub.stage_metadata_coalescing`(Databricks 처럼 onApplicationEnd 가 안 오는 곳). URN: `urn:li:dataFlow:(spark,<appName>,default)`, DataJob 도 appName, 로컬 파일은 **`file` 플랫폼 + 절대 경로**(S3 는 `s3`, 그 외 `hdfs`). 열 계보 `DIRECT:IDENTITY`(confidence 0.5), 출력 dataset 엔 `operation`(UPDATE) timeseries, 실행 인스턴스는 앱 종료 때 `COMPLETE` 하나만(STARTED 없음). 같은 경로를 쓰고 다시 읽으면 입력이자 출력.
- **Airflow 플러그인**(airflow 주제 venv 에 `acryl-datahub-airflow-plugin[datahub-rest]==1.9.0.8`, Airflow 3.x 전용): 플러그인 엔트리포인트 `datahub_plugin` 의 `DataHubListener` 가 `airflow plugins` 에 보인다. 연결 `datahub_rest_default`(`AIRFLOW_CONN_DATAHUB_REST_DEFAULT='{"conn_type":"datahub-rest","host":…}'`), 설정 `[datahub]`/`AIRFLOW__DATAHUB__*`: `enabled`, `cluster`(기본 prod; DataFlow cluster **이자 Airflow Asset 의 env**), `capture_ownership_info`(DAG/task owner → `ownership` DEVELOPER), `capture_tags_info`(DAG tags → `globalTags`), `capture_executions`(DataProcessInstance), `materialize_iolets`(inlets/outlets dataset 의 key/browsePathsV2/dataPlatformInstance/operation 만 만든다, status 없음), `enable_extractors`(SQL 오퍼레이터 자동 계보), `emit_mode`(ASYNC|SYNC_WAIT|SYNC_PRIMARY), `dag_filter_str`/`dataset_pattern`. inlets/outlets 는 `datahub_airflow_plugin.entities.Dataset(platform, name, env, platform_instance)`/`Urn("urn:…")` 또는 Airflow `Asset("s3://…")`(스킴 → 플랫폼, 스킴 없으면 `airflow` 플랫폼, env = cluster). 결과: `urn:li:dataFlow:(airflow,<dag_id>,<cluster>)` + `dataFlowInfo.customProperties{schedule, fileloc, tags…}`, `urn:li:dataJob:(<flow>,<task_id>)` + `dataJobInfo{type COMMAND, externalUrl, customProperties{inlets, outlets, trigger_rule…}}`, `dataJobInputOutput{inputDatasets, outputDatasets, inputDatajobs(상류 태스크)}`, 인스턴스 이름 `<dag>_<task>_<run_id>` + `orchestrator=airflow`, STARTED → COMPLETE SUCCESS.
- **세 경로 비교**: OpenLineage 직접 호출은 어떤 도구든 붙일 수 있는 범용 입구, Spark 리스너는 코드 수정 없이 설정만, Airflow 플러그인은 DAG 메타데이터(owner/tags/schedule) 까지. 모두 dataset 의 `upstreamLineage` 를 쓰지 않으므로 dataset 페이지의 계보는 DataJob 을 거쳐 보인다(`searchAcrossLineage` 1단계 DATA_JOB, 2단계 DATASET).

## 헷갈렸던 점 / 함정

- OpenLineage 이벤트에 orchestrator 단서(`processing_engine` facet 등) 가 없으면 500. 문서 예제엔 없지만 실제로는 필요하다.
- 1.9.1 GMS 는 **JobEvent**(run 없는 이벤트) 를 RunEvent 로 역직렬화해 NPE → 500. (1.10 문서는 지원한다고 적혀 있다.)
- Spark + Java 17: `spark.driver.extraJavaOptions=--add-opens=java.base/java.security=ALL-UNNAMED` 가 없으면 `onApplicationStart` 에서 `InaccessibleObjectException` 이 찍힌다(이벤트는 그래도 나간다).
- Airflow `[datahub] cluster` 는 Asset 의 env 로도 쓰여 `learn14` 같은 값은 `LEARN14` 라는 가짜 env 가 된다. `test`/`prod` 같은 fabric 값을 쓴다.
- `dag.test()` 로 돌릴 때 리스너의 마지막 태스크 success 가 프로세스 종료에 잘려 STARTED 만 남을 수 있다 → `DATAHUB_AIRFLOW_PLUGIN_RUN_IN_THREAD=false` + `emit_mode=SYNC_WAIT`, 끝나고 잠깐 기다린다. 실행 이벤트는 timeseries 라 조회도 `wait_for`.
- `dataJobInputOutput` 은 Airflow 플러그인이 옛 필드 `inputDatasets/outputDatasets` 에, OpenLineage/Spark 는 `…Edges` 에 쓴다. 둘 다 봐야 한다.

## 오해 → 실제

- **오해**: OpenLineage 의 `job.name` 이 그대로 DataJob 이름이 되고 DataFlow 는 namespace 다.
  **실제**: `job.name` 의 첫 점 앞이 DataFlow, namespace 는 cluster, 플랫폼은 processing_engine/producer 로 정한다. `test_openlineage_run_events_create_flow_job_datasets_and_runs`.
- **오해**: Spark 리스너가 쓴 출력 dataset 엔 `upstreamLineage` 가 생긴다.
  **실제**: 없다. 계보는 DataJob 의 입출력 엣지. `test_spark_listener_rest_emitter`.
- **오해**: `materialize_iolets` 는 완전한 dataset(status 포함) 을 만든다.
  **실제**: key/browsePathsV2/dataPlatformInstance/operation 만. `airflow/tests/test_16_datahub_lineage.py`.

## 스스로 답해볼 질문

- 같은 잡을 두 번 돌리면 엔터티가 늘어나나? → DataFlow/DataJob 은 같은 urn 이라 그대로, DataProcessInstance 만 run 마다 는다.
- Spark 잡의 입력이 createDataFrame 인 메모리 데이터면? → dataset 이 안 생긴다(경로/테이블만).

## 대응 테스트

- [tests/test_14_openlineage_spark_airflow.py](../tests/test_14_openlineage_spark_airflow.py) (Spark 는 `uv sync --group spark` + Java 17 필요, 잡 [jobs/14_spark_lineage.py](../jobs/14_spark_lineage.py))
- Airflow: [airflow/dags/16_datahub_lineage.py](../../airflow/dags/16_datahub_lineage.py), [airflow/tests/test_16_datahub_lineage.py](../../airflow/tests/test_16_datahub_lineage.py) (`cd airflow && uv run pytest tests/test_16_datahub_lineage.py`)

## 참고

- OpenLineage 엔드포인트: https://docs.datahub.com/docs/lineage/openlineage , OpenLineage run cycle https://openlineage.io/docs/spec/run-cycle , processing_engine facet https://openlineage.io/docs/spec/facets/run-facets/processing_engine
- Spark 리스너: https://docs.datahub.com/docs/metadata-integration/java/acryl-spark-lineage
- Airflow 플러그인: https://docs.datahub.com/docs/lineage/airflow
- 엔터티: https://docs.datahub.com/docs/generated/metamodel/entities/datajob , https://docs.datahub.com/docs/generated/metamodel/entities/dataprocessinstance
