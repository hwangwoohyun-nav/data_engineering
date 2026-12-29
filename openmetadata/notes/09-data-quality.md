# 09. 데이터 품질: TestSuite/TestCase, 실행, 인시던트, 데이터 계약

**한 줄 요약**: 품질 테스트는 **TestDefinition**(25 종 내장: `tableRowCountToBeBetween`, `columnValuesToBeNotNull`, `tableCustomSQLQuery` …) 을 골라 **TestCase**(`entityLink` 로 테이블/열 지정 + `parameterValues`) 로 만들고, 테이블마다 하나인 **basic TestSuite** 에 자동으로 묶인다. 실행은 서버가 아니라 **`TestSuiteWorkflow`**(`orm-test-runner`, 원천 DB 에 SQL) 가 하고 결과(`testCaseResult`) 를 API 로 올린다. 실패하면 **인시던트**(`testCaseResolutionStatus`: New → Ack → Assigned → Resolved) 와 담당자 **태스크**(`TestCaseResolution`) 가 자동으로 생긴다. **Data Contract** 는 스키마/의미 규칙/품질 기대치/SLA 를 한 문서로 선언하고 `validate` 로 평가한다(품질 부분은 Airflow 에 실행을 맡긴다).

## 핵심 개념

### 정의와 생성
- `GET /dataQuality/testDefinitions` → `{name, entityType: TABLE|COLUMN, parameterDefinition[{name, dataType, required, optionValues, validationRule}], supportedDataTypes, testPlatforms}`. 공통 파라미터: `threshold`/`thresholdUnit(ABSOLUTE|PERCENTAGE)` 허용 실패 수, `dimensionFailurePolicy`(차원별 결과 롤업).
- 테이블의 suite: `POST /dataQuality/testSuites/basic {name: "<table fqn>.testSuite", basicEntityReference: <table fqn>}` (한 테이블에 하나, 중복 409; 옛 `PUT /testSuites/executable` 은 500). `GET /tables/{id}?fields=testSuite`.
- `POST /dataQuality/testCases {name, testDefinition, entityLink: "<#E::table::fqn>" | "<#E::table::fqn::columns::col>", parameterValues: [{name, value(문자열)}], computePassedFailedRowCount?}`. 열 테스트 FQN 은 `table.col.name`. 정의에 없는 파라미터 400(`Parameter 'nope' is not defined … Defined parameters are: […]`), 열 정의에 테이블 링크 400.

### 실행과 결과
- YAML: `source: {type: testsuite, serviceName: <table fqn>, sourceConfig.config: {type: TestSuite, entityFullyQualifiedName, testCases?, profileSampleConfig?}}`, `processor: orm-test-runner`, `sink: metadata-rest`. 실행 `TestSuiteWorkflow.create(cfg).execute()`(UI 의 "Run" 은 이걸 Airflow 에서 돌린다, 14장).
- 결과 `GET /dataQuality/testCases/{id}?fields=testCaseResult,incidentId` → `testCaseResult {testCaseStatus: Success|Failed|Aborted|Queued, result(사람이 읽는 문장), testResultValue[{name, value}], passedRows/failedRows(computePassedFailedRowCount), incidentId, timestamp}`. 이력 `GET /testCases/testCaseResults/search/list?testCaseFQN&startTimestamp&endTimestamp`, suite 요약 `GET /testSuites/executionSummary?testSuiteId`(`success/failed/total`, `columnTestSummary`). 테스트 케이스는 `test_case_search_index` 에도 색인된다.
- `columnValuesToBeInSet` 은 "허용 집합의 값이 하나라도 있으면" 통과(allowedValueCount) 이고 `failedRows` 는 집합 밖 행 수. `tableCustomSQLQuery` 는 `strategy: ROWS` + `threshold` 로 "결과 행 ≤ threshold".
- 실패 행 샘플: `GET /dataQuality/testCases/{id}/failedRowsSample → {columns, rows}` (열 테스트 + `computePassedFailedRowCount`).
- 결과를 직접 올릴 수도 있다: `POST /dataQuality/testCases/testCaseResults/{fqn} {timestamp, testCaseStatus, result, testResultValue}`(외부 도구 연동), 삭제 `DELETE …/{fqn}/{timestamp}`.

### 인시던트와 태스크
- 실패 결과가 들어오면 `testCaseResolutionStatus`(상태 `New`, `stateId` 하나로 묶임, `failureSummary`) 와 테이블 `/tasks?entityLink=<#E::table::fqn>` 에 `type: TestCaseResolution, status: Open, about: testCase, createdBy: ingestion-bot` 태스크가 생긴다.
- 상태 전이 `POST /dataQuality/testCases/testCaseIncidentStatus {testCaseReference: fqn, testCaseResolutionStatusType: Ack(severity) | Assigned(details.assignee) | Resolved(details.testCaseFailureReason: FalsePositive|…, testCaseFailureComment, resolvedBy)}`. 같은 `stateId` 로 쌓이고 `GET …/stateId/{id}` 로 이력(최신순). Resolved 되면 태스크 `Completed`. 집계 `GET …/incidentGroups?groupBy=table|testDefinition|owner`.
- 이후 Success 결과가 와도 인시던트는 **자동으로 닫히지 않는다**(New 유지). 사람이 Resolved 로 바꾼다.

### Data Contract
- `POST /dataContracts {name, entity: {id, type: table}, entityStatus: Approved, schema: [Column{name, dataType}], semantics: [{name, description, rule: JSON Logic 문자열, enabled}], qualityExpectations: [{id: testCase, type}], sla: {refreshFrequency {interval, unit: day}, maxLatency {value, unit: hour}}}`. FQN `<table>.dataContract_<name>`, **엔티티당 하나**(400 `A data contract already exists`), 테이블 `fields=dataContract`. 스키마 열은 만들 때 검증(없는 열 400). 품질 기대치는 계약 전용 TestSuite(logical) 로 묶인다.
- `POST /dataContracts/{id}/validate` → `schemaValidation {passed, failed, total}`, `semanticsValidation {failedRules[{ruleName, reason}]}`(JSON Logic 을 엔티티 JSON 에 적용: `{"!!": {"var": "owners"}}` = 소유자 있어야 함), `slaValidation`(프로파일/시스템 메트릭이 없으면 "Not evaluated"), 품질은 Airflow 에 TestSuite 실행을 맡기므로 pipeline 서비스가 없으면 `contractExecutionStatus: Failed`, `result: "Failed to trigger DQ validation: Unable to connect to Airflow APIs"`. Airflow(14장) 가 있으면 TestSuite 파이프라인을 만들어 돌리고 `GET /dataContracts/{id}/results/latest` 가 `Running` → `qualityValidation {passed, failed, total}` 로 채워진다. 단 **서비스에 저장된 접속 정보로 Airflow 컨테이너가 붙는다**: 호스트 주소(`127.0.0.1:15461`) 면 `DQ validation pipeline ended with status failed before recording test results`(컨테이너 로그에 Connection refused) → 테스트는 `source:5432` 로 PATCH 한 뒤 다시 validate 한다.
- ODCS(Open Data Contract Standard v3.1.0) 로 `GET /dataContracts/name/{fqn}/odcs/yaml`(품질은 `mustBeBetween`/`mustBe` 로 변환), `POST /dataContracts/odcs/yaml` 로 가져오기.

## 헷갈렸던 점 / 함정
- `GET /testCaseIncidentStatus?testCaseId=` 는 그 테스트만 주지 않고 **같은 테이블의 다른 인시던트도** 돌려준다. `testCaseReference.id` 로 직접 거른다.
- `parameterValues.value` 는 항상 문자열이다(`"100"`, `'["paid","shipped"]'`).
- 서비스를 recursive hard delete 하면 테이블의 TestSuite/TestCase 도 함께 사라진다(테스트 정리는 서비스 삭제로 충분).

## 오해 → 실제
- **오해**: 품질 테스트는 OpenMetadata 서버가 스케줄대로 직접 실행한다.
  **실제**: 서버는 정의/결과만 저장하고 실행은 ingestion 쪽 `TestSuiteWorkflow`(또는 Airflow 에 배포된 같은 워크플로) 가 한다 (`test_run_test_suite_workflow`).
- **오해**: `columnValuesToBeInSet` 은 집합 밖 값이 하나라도 있으면 실패.
  **실제**: 집합 안 값이 하나라도 있으면 통과(`allowedValueCount`). 엄격히 하려면 `columnValuesToBeNotInSet` 이나 threshold 조합 (`test_run_test_suite_workflow`).
- **오해**: 테스트가 다시 성공하면 인시던트가 자동으로 Resolved 된다.
  **실제**: New 로 남는다 (`test_incident_lifecycle_and_tasks`).
- **오해**: `validate` 가 품질 테스트까지 서버에서 돌려 준다.
  **실제**: 스키마/의미/SLA 는 서버, 품질은 Airflow 트리거 → 없으면 Failed, 있으면 컨테이너에서 닿는 접속 정보여야 결과가 채워진다 (`test_data_contract`).

## 대응 테스트
- [tests/test_09_data_quality.py](../tests/test_09_data_quality.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/quality , https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/quality/tests-yaml , https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/incident-manager , https://docs.open-metadata.org/latest/how-to-guides/data-contracts
