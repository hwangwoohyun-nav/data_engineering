# 08. 사용량·쿼리·프로파일러·샘플 데이터·자동 분류

**한 줄 요약**: 메타데이터 ingestion 뒤에 돌리는 세 가지 "분석" 워크플로가 있다. **usage**(`postgres-usage`, 쿼리 로그 → 테이블별 일/주/월 사용 횟수 `usageSummary` + 조인 열 `joins` + Query 엔티티) 는 4 단계(source → query-parser → table-usage stage 파일 → metadata-usage bulkSink), **profiler**(`ProfilerWorkflow` + `orm-profiler` 프로세서, 원천 DB 에 SQL 을 날려 행 수·열 통계를 시계열로 저장), **auto classification**(`AutoClassificationWorkflow`, presidio/spaCy 로 샘플을 보고 PII 태그 제안 + 샘플 데이터 저장) 이다. 프로파일/샘플은 ES 가 아니라 메타데이터 DB(`profiler_data_time_series`, `entity_extension`) 에 쌓이고, 샘플 데이터는 `ViewSampleData` 권한(DataConsumer 의 ViewAll 에 포함) 이 있으면 누구나 본다.

## 핵심 개념

### Usage 워크플로
- 설정: `source.type: postgres-usage`, `sourceConfig.config: {type: DatabaseUsage, queryLogDuration: 1, stageFileLocation, queryLogFilePath?, resultLimit}`, `processor: query-parser`, `stage: table-usage {filename}`, `bulkSink: metadata-usage {filename}` (sink 없음). 실행은 `UsageWorkflow.create(cfg).execute()`.
- 결과: `GET /tables/name/{fqn}?fields=usageSummary,joins` → `usageSummary {dailyStats/weeklyStats/monthlyStats {count, percentileRank}, date}`, `joins {startDate, dayCount: 30, columnJoins[{columnName, joinedWith[{fullyQualifiedName, joinCount}]}], directTableJoins}`. 이력은 `GET /usage/table/name/{fqn}?days=7`.
- `pg_stat_statements` 는 같은 문장을 한 행으로 합치므로 3 번 실행해도 `count` 는 1(문장 종류 수). 쿼리는 **Query 엔티티**(`GET /queries?service=`, `usedBy`, `duration`, `queryUsedIn`) 로 남는다.
- Query 엔티티의 이름은 **쿼리 문자열의 체크섬**이다. 다른 서비스에 같은 문장의 Query 가 있으면 새 서비스엔 안 생긴다(서비스를 recursive hard delete 하면 Query 도 같이 지워진다). 테스트는 별칭을 uuid 로 붙여 문장을 유일하게 만든다.

### Profiler 워크플로
- 설정: `source.type: postgres`, `sourceConfig.config: {type: Profiler, computeTableMetrics, computeColumnMetrics, profileSampleConfig, threadCount, timeoutSeconds, metrics?, schema/tableFilterPattern}`, `processor: orm-profiler`. 2.x 의 샘플링은 `profileSampleConfig: {sampleConfigType: STATIC|DYNAMIC, config: {profileSampleType: PERCENTAGE|ROWS, profileSample, samplingMethodType}}` (DYNAMIC 은 `smartSampling` + 행 수 `thresholds`). 1.x 식 `profileSample/profileSampleType` 을 바로 두면 `Extra inputs are not permitted`.
- 결과: `GET /tables/{fqn}/tableProfile/latest?includeColumnProfile=true` → `profile {timestamp, rowCount, columnCount, sizeInByte, profileSample, profileSampleType, customMetrics}` + `columns[].profile {valuesCount, nullCount/nullProportion, uniqueCount/uniqueProportion(한 번만 나온 값), distinctCount/distinctProportion, min, max, mean, sum, stddev, median, firstQuartile, thirdQuartile, interQuartileRange, nonParametricSkew}`. 문자열 열의 min/max/mean 은 **길이** 기준, 날짜 열은 ISO 문자열. 이력은 `GET /tables/{fqn}/tableProfile?startTs=&endTs=`, 열은 `GET /tables/{열 FQN}/columnProfile`. `systemProfile`(DML 이력) 은 Snowflake/BigQuery/Redshift 등만 채운다.
- **행 수의 출처**: 샘플링 설정이 없으면 DB 통계(`pg_class.reltuples`) 를 쓰므로 ANALYZE 전인 테이블은 `rowCount: -1`. 행 샘플링(`ROWS`) 이면 전체를 세지 않아 `-1`. `STATIC PERCENTAGE 100` 이면 `count(*)` 로 정확히.
- 테이블별 설정 `PUT /tables/{id}/tableProfilerConfig {excludeColumns, includeColumns, profileSampleConfig, profileQuery, sampleDataCount, randomizedSample, partitioning}` 이 워크플로 설정보다 우선한다. 응답엔 기본값(`sampleDataCount: 50`, `computeTableMetrics: true`) 이 채워져 온다. `DELETE` 로 제거.
- 커스텀 메트릭 `PUT /tables/{id}/customMetric {name, expression, columnName?}` → 프로파일러가 그 SQL 을 **테이블 전체**에 실행해 `profile.customMetrics[{name, value}]` 로 저장한다(샘플과 무관).
- 저장: 메타데이터 DB `profiler_data_time_series`(extension `table.tableProfile`/`table.columnProfile`) 에 실행마다 한 행씩 쌓인다(보존 정리는 Data Retention 앱).

### Auto classification + 샘플 데이터
- `uv sync --group pii`(`openmetadata-ingestion[pii-processor]` + spaCy `en_core_web_md` 휠). 모델이 없으면 첫 실행 때 pip 로 받으려 하는데 uv venv 엔 pip 이 없어 `No module named pip` → pyproject 에 휠 URL 을 고정했다(`metadata install-classification-models --languages en` 도 pip 필요).
- 설정: `sourceConfig.config: {type: AutoClassification, storeSampleData, enableAutoClassification, confidence: 80, sampleDataCount: 10, classificationLanguage}`, `processor: orm-profiler`. 실행 `AutoClassificationWorkflow`.
- 결과: 열 태그 `{tagFQN: PII.Sensitive|PII.NonSensitive, labelType: Generated, state: Suggested}`. 점수는 **샘플 값마다 recognizer 점수의 최대**(spaCy NER 추정은 여러 값에서 확인돼야 인정, 열 이름 recognizer 와 비교해 큰 쪽) 라 데이터와 샘플에 달려 있다: email 은 항상 1.0, country 는 'US' 만 LOCATION, signed_up_at 은 DATE_TIME(같은 값이 PHONE_NUMBER 로도 잡힌다) → 기본 `confidence: 80` 에서는 샘플에 따라 붙기도 안 붙기도 하므로 테스트는 70 으로 내려 NonSensitive 제안을 확인한다. 이름/전화는 점수 0. `tableProfilerConfig`(excludeColumns, profileSample) 가 있으면 분류 샘플도 그 설정(무작위 행) 을 따르고, 없으면 `LIMIT 10`(물리 순서) 이다. 샘플 `GET /tables/{id}/sampleData → sampleData {columns, rows}`(`DELETE` 로 제거, `PUT` 으로 직접 넣을 수도).
- `tableProfilerConfig.excludeColumns` 는 **자동 분류에도 적용**된다(제외 열은 샘플에서도 빠지고 태그도 안 붙는다).
- 권한: `ViewSampleData`/`ViewDataProfile` 은 DataConsumer 의 `ViewAll` 에 포함 → 기본 사용자도 샘플을 본다. 민감하면 정책에서 그 operation 을 deny.

## 헷갈렸던 점 / 함정
- 프로파일러는 **원천 DB 에 직접 SQL**(count, min/max, percentile …) 을 날린다. 큰 테이블엔 반드시 샘플링(`profileSampleConfig`) 이나 `profileQuery`/`partitioning` 을 준다.
- `uniqueCount` 는 "한 번만 등장한 값의 수" 라 카디널리티가 낮은 열(status 4 종) 은 0 이다. 카디널리티는 `distinctCount`.
- 같은 프로세스에서 같은 테이블을 두 번 프로파일하면 SQLAlchemy `SAWarning: This declarative base already contains a class ...` 가 난다(동작엔 영향 없음).
- Query 엔티티는 워크플로가 끝난 뒤 비동기로 보이므로 `wait_for`.

## 오해 → 실제
- **오해**: 샘플링 설정은 1.x 처럼 `profileSampleConfig: {profileSample: 100, profileSampleType: PERCENTAGE}`.
  **실제**: 2.1 은 `{sampleConfigType: STATIC, config: {...}}` 로 한 겹 더 감싼다. 옛 형식은 파싱 오류 (`test_profiler_table_and_column_metrics`).
- **오해**: 프로파일러가 돌면 `rowCount` 는 항상 정확한 `count(*)`.
  **실제**: 샘플링 설정이 없으면 DB 통계라 ANALYZE 전엔 -1, 행 샘플링이면 -1 (`test_profiler_config_sampling_exclude_and_custom_metric`).
- **오해**: 같은 SELECT 를 3 번 실행하면 usage count 가 3.
  **실제**: `pg_stat_statements` 가 합쳐서 1 (`test_usage_workflow`).
- **오해**: Query 엔티티는 서비스마다 따로 생긴다.
  **실제**: 이름이 문장 체크섬이라 전역으로 하나. 옛 서비스가 남아 있으면 새 서비스에 안 생긴다 (`test_usage_workflow`).
- **오해**: 자동 분류는 email 만 PII 로 잡는다.
  **실제**: 날짜(signed_up_at)·국가 코드(country) 도 `PII.NonSensitive` 로 제안하지만 confidence 80 근처라 샘플에 따라 갈린다. 70 이면 확실히 제안된다 (`test_auto_classification_and_sample_data`).
- **오해**: 분류 결과는 열 이름/타입으로 정해져 늘 같다.
  **실제**: 샘플 값의 recognizer 점수라 원천 데이터·샘플 설정이 바뀌면 결과도 바뀐다 (compose 를 다시 만들어 타임스탬프가 바뀐 뒤 80 에서 날짜 태그가 사라졌다).
- **오해**: `tableProfilerConfig.excludeColumns` 는 프로파일러 메트릭만 뺀다.
  **실제**: 자동 분류/샘플 데이터에서도 그 열이 빠진다 (`test_auto_classification_and_sample_data`).

## 대응 테스트
- [tests/test_08_usage_profiler.py](../tests/test_08_usage_profiler.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/connectors/ingestion/workflows/usage , https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/profiler/workflow , https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/profiler/metrics , https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/profiler/auto-pii-tagging , https://docs.open-metadata.org/latest/connectors/database/postgres/yaml#profiler
