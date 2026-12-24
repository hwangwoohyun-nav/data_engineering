# 07. Lakeflow Declarative Pipelines: 스트리밍 테이블 vs 구체화 뷰, flow, 선택/전체 refresh (Spark 4 OSS 로 재현)

**한 줄 요약**: 선언형 파이프라인은 "이 테이블은 이 쿼리의 결과다" 만 적고(`@dp.materialized_view`, `CREATE MATERIALIZED VIEW`, `dp.create_streaming_table` + `@dp.append_flow`), 실행 순서·증분·체크포인트는 엔진이 정한다. **구체화 뷰(MV) 는 실행마다 소스에서 다시 계산**되고 **스트리밍 테이블은 flow 가 새 입력만 append** 하므로 소스에서 사라진 과거 행도 지킨다. Databricks 가 2025 년 이 런타임을 Spark 4.1 에 기증했으므로 `spark-pipelines` CLI 로 로컬에서 같은 모델을 돌릴 수 있다 (Databricks 전용 기능 — 기대치(expectations), `AUTO CDC` 의 서버리스 실행, UI, 모니터링 — 는 제외).

## 핵심 개념
- **프로젝트**: `spark-pipelines init --name x` → `spark-pipeline.yml`(`name`, `storage`(체크포인트 등 메타데이터 루트), 선택 `catalog`/`database`(=`schema`)/`configuration`(SQL conf)/`libraries[glob.include]`) + `transformations/*.py|*.sql`. Python 파일 안에서 `spark` 는 주입된 전역.
- **데이터셋 종류** (`pyspark.pipelines as dp`): `@dp.materialized_view`/`@dp.table`(배치 결과를 테이블로, 매 실행 전체 재계산), `dp.create_streaming_table(name, schema=…)` + `@dp.append_flow(target=…, name=…)`(`readStream` 결과를 체크포인트 기반으로 append, 한 테이블에 flow 여러 개 가능), `@dp.temporary_view`(파이프라인 안에서만 보이는 중간 뷰, 저장 안 됨), `dp.create_auto_cdc_flow(target, source, keys, sequence_by, stored_as_scd_type=1|2)`, `dp.create_sink(name, format, options)`. SQL 은 `CREATE MATERIALIZED VIEW x AS …`, `CREATE STREAMING TABLE x AS SELECT … FROM STREAM(src)`, `CREATE FLOW`.
- **실행**: `spark-pipelines dry-run`(그래프 구성·정의 import·분석만, flow 없음) / `run`(의존 순서로 flow 실행: `QUEUED → PLANNING → STARTING → RUNNING → COMPLETED`) / `run --refresh a,b`(고른 데이터셋만) / `run --full-refresh a` / `run --full-refresh-all`(체크포인트와 테이블을 버리고 재계산). 로그의 flow 이름은 MV 는 테이블 이름, 스트리밍 테이블은 flow 의 `name`.
- **증분의 의미**: 스트리밍 테이블은 소스 파일 추가분만 읽어 append(`pipeline-storage/.../checkpoint`), 소스 파일이 지워져도 테이블 행은 남는다. MV 는 같은 상황에서 줄어든다. 전체 refresh 를 하면 스트리밍 테이블도 **지금 남아 있는 소스** 로만 다시 채워진다 — 원본을 지운 뒤 full refresh 하면 데이터가 사라진다.
- **Databricks 와의 대응**: Lakeflow(구 DLT) 의 `import dlt` / `@dlt.table` 이 `pyspark.pipelines` / `@dp.table` 로, 파이프라인 설정 JSON(`libraries`, `catalog`, `schema`, `serverless`) 이 `spark-pipeline.yml` 과 bundle 의 `resources.pipelines` 로 대응된다(06장). `pipeline_task` 는 Databricks 의 `pipelines/{id}/updates`(= `run`) 를 호출한다.

## 헷갈렸던 점 / 함정
- `spark-pipelines` 는 매 실행 **새 Spark Connect 서버** 를 띄우고 로컬 세션으로 붙는다. 기본 in-memory 카탈로그라 두 번째 `run` 에서 `LOCATION_ALREADY_EXISTS`(테이블 디렉터리는 있는데 카탈로그엔 없음) 로 죽는다. 로컬에서 이어서 돌리려면 `spark.sql.catalogImplementation=hive`(Derby `metastore_db` 가 cwd 에 생김) 가 필요하다.
- static conf(`spark.sql.warehouse.dir`, `spark.ui.enabled`, `catalogImplementation`) 는 spec 의 `configuration` 으로 못 준다(`CANNOT_MODIFY_STATIC_CONFIG`) — Connect 세션의 SQL conf 로 적용되기 때문. `SPARK_CONF_DIR/spark-defaults.conf` 로 준다.
- `pyspark` 만 설치하면 CLI 가 `grpc` 가 없다고 죽는다. `pyspark[connect]` 로 설치한다.
- 테이블 저장 형식은 기본 parquet(Delta 가 아니다). Databricks 에선 Delta.

## 오해 → 실제
- **오해**: `dry-run` 은 아무것도 만들지 않는다.
  **실제**: 테이블은 안 만들지만 `spark-warehouse/` 빈 디렉터리는 생긴다. (`test_dry_run_builds_the_graph_without_materializing`)
- **오해**: 로그의 flow 이름은 테이블 이름이다.
  **실제**: 스트리밍 테이블은 `append_flow(name=…)` 의 이름(`from_landing`) 으로 찍힌다. MV 만 테이블 이름. (`test_run_executes_flows_in_dependency_order_and_materializes_tables`)
- **오해**: 같은 프로젝트를 두 번 `run` 하면 이어진다.
  **실제**: in-memory 카탈로그라 실패. Hive metastore 설정이 있어야 이어진다. (fixture 의 `spark-defaults.conf`)

## 스스로 답해볼 질문
1. `totals`(MV, 스트리밍 테이블을 읽음) 는 매 실행 전체 재계산이다. 큰 스트리밍 테이블 위의 집계를 싸게 유지하려면? (Databricks 의 MV 증분 갱신은 Enzyme 가 판단, OSS 에는 없음)
2. 소스 파일을 다시 쓰는(덮어쓰는) 업스트림이면 스트리밍 테이블은 어떻게 되나? 그때 `create_auto_cdc_flow` 가 왜 필요한가?
3. 기대치(`@dlt.expect_or_drop`) 가 OSS 에 없다면 로컬에서 데이터 품질 검사를 어디에 두겠나?

## 대응 테스트
- [tests/test_07_pipelines.py](../tests/test_07_pipelines.py)

## 참고
- Lakeflow Declarative Pipelines 개념: https://docs.databricks.com/aws/en/ldp/
- 스트리밍 테이블 vs 구체화 뷰: https://docs.databricks.com/aws/en/ldp/flows
- Python 개발자 레퍼런스(`dp`/`dlt` 데코레이터): https://docs.databricks.com/aws/en/ldp/developer-python-ref
- Apache Spark Declarative Pipelines 프로그래밍 가이드 (`spark-pipelines`): https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html
- 기증 발표(SPIP, SPARK-51727): https://issues.apache.org/jira/browse/SPARK-51727
