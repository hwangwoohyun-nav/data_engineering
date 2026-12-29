# 08. 데이터 품질: assertion, profile, operation, incident

**한 줄 요약**: 품질 신호는 세 층이다. (1) **timeseries aspect** 로 쌓이는 관측값 — `datasetProfile`(행/열 통계), `operation`(외부 파이프라인이 보고하는 마지막 갱신), `assertionRunEvent`(검사 실행 결과). (2) 검사 정의인 **assertion 엔터티**(`assertionInfo`: DATASET/FRESHNESS/VOLUME/SQL/FIELD 등, 대상 dataset 을 `Asserts` 관계로 가리킴). (3) 사람이 올리는 **incident 엔터티**(`incidentInfo`, ACTIVE/RESOLVED). GraphQL `dataset { health }` 가 "최근 run 이 실패한 assertion" 과 "활성 incident" 로 PASS/FAIL 을 계산하고, incident 와 rowCount/lastOperationTime 은 검색 문서로 비정규화되어 필터가 된다. 실패한 assertion 이 incident 를 **자동으로 만들지는 않는다**(OSS).

## 핵심 개념

- **timeseries 읽기**: `graph.get_aspect` 는 `TypeError` 로 거부한다. `get_latest_timeseries_value(urn, Cls, filter_criteria_map={})`, `get_timeseries_values(urn, Cls, filter={}, limit)`(최신순), rest.li `POST /aspects?action=getTimeseriesAspectValues {urn, entity, aspect, limit, startTimeMillis, endTimeMillis}`, GraphQL `dataset { datasetProfiles(limit, startTimeMillis, endTimeMillis) }`/`operations(limit)`. 저장소는 OpenSearch 의 `dataset_datasetprofileaspect_v1`, `dataset_operationaspect_v1`, `assertion_assertionruneventaspect_v1`.
- **datasetProfile**: `timestampMillis`, `rowCount`, `columnCount`, `fieldProfiles[{fieldPath, nullCount, uniqueCount, min, max, mean, sampleValues}]`, `partitionSpec`. 04장 소스 프로파일링이 이걸 쓴다. 최신값의 `rowCount` 가 검색 문서의 `rowCount`/`hasRowCount` 로 들어가 `rowCount GREATER_THAN` 필터가 된다.
- **operation**: `operationType`(INSERT/UPDATE/DELETE/CREATE/ALTER…), `lastUpdatedTimestamp`(원천의 변경 시각), `timestampMillis`(보고 시각), `numAffectedRows`, `actor`. 검색 문서의 `lastOperationTime` 은 **`lastUpdatedTimestamp`** 다. Airflow/dbt 같은 파이프라인이 "방금 썼다" 를 알리는 용도(14장).
- **assertion 엔터티** `urn:li:assertion:<id>` + `assertionInfo(type, datasetAssertion|freshnessAssertion|volumeAssertion|sqlAssertion|fieldAssertion, description, customProperties)`:
  - `datasetAssertion(dataset, scope DATASET_ROWS/DATASET_COLUMN/DATASET_SCHEMA, aggregation ROW_COUNT/…, operator GREATER_THAN/…, parameters{value{value, type}}, nativeType/nativeParameters)` — Great Expectations 통합이 이 형태.
  - `freshnessAssertion(type DATASET_CHANGE, entity, schedule{type FIXED_INTERVAL, fixedInterval{unit HOUR, multiple}})` 등.
  - `dataPlatformInstance` 로 어느 도구가 만든 검사인지 표시. `Asserts` 관계가 대상 dataset 을 가리켜 `dataset { assertions { … } }` 에 나온다.
- **assertionRunEvent**(timeseries): `assertionUrn, asserteeUrn, runId, status COMPLETE, result{type SUCCESS/FAILURE/ERROR, actualAggValue, nativeResults}`. GraphQL `assertions { runEvents(status: COMPLETE, limit) { total failed succeeded runEvents } }`.
- **health**: `dataset { health { type status message causes } }` → `ASSERTIONS`(최근 run 이 FAILURE 인 assertion 이 하나라도 있으면 FAIL, `causes` 에 그 urn), `INCIDENTS`(ACTIVE incident 가 있으면 FAIL). 읽을 때 계산한다.
- **incident 엔터티** `urn:li:incident:<id>` + `incidentInfo(type OPERATIONAL/FRESHNESS/…/CUSTOM, title, description, entities[], status{state ACTIVE/RESOLVED, message, lastUpdated}, source{type MANUAL/ASSERTION_FAILURE, sourceUrn}, priority 0~3, created)`. GraphQL 뮤테이션 `raiseIncident(input: {type, title, description, resourceUrn, priority: HIGH})` 는 uuid urn 을 돌려주고, `updateIncidentStatus(urn, input: {state: RESOLVED, message})` 로 닫는다. 숫자 priority 1 ↔ GraphQL enum `HIGH`. 검색 문서엔 `activeIncidents/numActiveIncidents/activeIncidentTypes/activeIncidentPriorities/resolvedIncidents…` 로 비정규화 → `hasActiveIncidents` 필터.
- **CLI** `datahub assertions upsert/compile`(YAML) 은 1.9 에서 deprecated 경고가 뜬다. SDK/MCP 로 만든다.

## 헷갈렸던 점 / 함정

- `assertionRunEvent` 는 **timeseries** 다 (versioned 아님). 같은 assertion 의 run 이 전부 남고 GraphQL 이 최신순으로 준다. `assertionInfo` 는 versioned.
- `get_aspect(urn, DatasetProfileClass)` 는 예외. timeseries 전용 getter 를 쓴다.
- 검색 문서엔 assertion 요약(`hasFailingAssertions` 등) 이 **없다**(OSS 1.9.1). health 는 읽을 때 계산하므로 "실패한 검사가 있는 dataset" 을 검색으로 거르려면 incident 를 쓰거나 직접 집계해야 한다.
- GraphQL `incidents.priority` 는 enum(`HIGH`) 이고 aspect 는 정수(1). `raiseIncident(priority: HIGH)` → aspect 1.
- `dataset { assertions }`/`incidents` 는 검색 인덱스를 거치므로 쓰기 직후엔 total 0 → `wait_for`.
- GraphQL `latestFullTableProfile` 같은 필드는 없다(1.9.1 Dataset 필드: `datasetProfiles`, `operations`, `assertions`, `incidents`, `health`, `usageStats`, `statsSummary`).

## 오해 → 실제

- **오해**: 검색 문서의 `lastOperationTime` 은 operation 을 보고한 시각(`timestampMillis`) 이다.
  **실제**: 원천 변경 시각 `lastUpdatedTimestamp`. `test_operation_reports_last_update`.
- **오해**: `hasFailingAssertions` 필터로 실패 중인 dataset 을 찾을 수 있다.
  **실제**: 0건. 인덱스에 assertion 필드가 없다. `test_assertion_and_run_events_drive_health`.
- **오해**: incident 의 `priority` 는 GraphQL 에서도 숫자다.
  **실제**: enum `HIGH`. `test_incidents`.

## 스스로 답해볼 질문

- assertion 결과는 versioned 인가 timeseries 인가? → timeseries(`assertionRunEvent`). 정의(`assertionInfo`) 만 versioned.
- 실패한 assertion 이 incident 를 자동으로 만드나? → 아니다. `incidents.total == 0`. 자동 생성은 Actions 프레임워크(11장) 나 외부에서 `raiseIncident(source: ASSERTION_FAILURE)` 로 한다.

## 대응 테스트

- [tests/test_08_data_quality.py](../tests/test_08_data_quality.py)

## 참고

- assertion 엔터티 모델: https://docs.datahub.com/docs/generated/metamodel/entities/assertion , API 튜토리얼: https://docs.datahub.com/docs/api/tutorials/assertions
- incident: https://docs.datahub.com/docs/incidents/incidents , 모델 https://docs.datahub.com/docs/generated/metamodel/entities/incident , API https://docs.datahub.com/docs/api/tutorials/incidents
- operation API: https://docs.datahub.com/docs/api/tutorials/operations
- Great Expectations 통합(assertion 생성 예): https://docs.datahub.com/docs/metadata-ingestion/integration_docs/great-expectations
- 사용량/프로파일 기능: https://docs.datahub.com/docs/features/dataset-usage-and-query-history
