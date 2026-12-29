# 14. ingestion 배포: IngestionPipeline, Airflow 파이프라인 서비스, 앱

**한 줄 요약**: UI 의 "Add Ingestion → Run" 은 **`IngestionPipeline` 엔티티**(서비스에 붙는 워크플로 설정 + Airflow 스케줄) 를 만들고 서버가 **pipeline service client**(기본 Airflow, `PIPELINE_SERVICE_CLIENT_ENDPOINT`) 에 `deploy` 로 DAG 파일 + 설정 JSON 을 쓰게 한 뒤 `trigger` 로 DAG run 을 만드는 것이다. 실행은 Airflow 워커가 02장과 같은 `metadata` 워크플로를 돌리는 것이고, 결과 요약(`pipelineStatus`) 과 로그는 서버 API 로 돌아온다. 내장 앱(SearchIndexing, DataInsights …) 은 **Airflow 가 아니라 서버 안의 Quartz** 에서 돈다.

## 핵심 개념

### IngestionPipeline 엔티티
- `POST /services/ingestionPipelines {name, pipelineType(metadata|usage|lineage|profiler|autoClassification|TestSuite|dbt|application…), service(EntityReference), sourceConfig.config, airflowConfig{scheduleInterval, startDate(date-time!), retries…}, loggerLevel}`. FQN 은 `<service>.<name>`, `deployed: false, enabled: true` 로 시작한다. `airflowConfig` 기본값: concurrency 1, UTC, retryDelay 300, maxActiveRuns 1, pipelineCatchup false.
- 엔티티에는 `openMetadataServerConnection` 이 없다. **배포 시점**에 서버가 자기 주소(`http://om-server:8585/api`) 와 ingestion-bot JWT 를 넣은 JSON 을 Airflow 에 보낸다.
- `sourceConfig` 는 만들 때 검증하지 않는다(`computeMetrics` 같은 모르는 키도 201). Airflow 쪽 pydantic 이 **deploy 에서** `Extra parameter` 400 을 낸다.

### 배포 → Airflow
| 호출 | Airflow 쪽 | 비고 |
|---|---|---|
| `POST /services/ingestionPipelines/deploy/{id}` | `/opt/airflow/dags/<name>.py`(j2 템플릿 10줄: `WorkflowFactory.create(<json>).generate_dag`) + `/opt/airflow/dag_generated_configs/<name>.json`(엔티티 전체 + 서버 연결; 서비스는 참조만, 접속 정보는 실행 때 서버에서 받는다) | 응답 `{code, platform, reason}`, `deployed: true`. DAG 파싱까지 몇 초 |
| **DAG id = 파이프라인 `name`** | 서비스가 달라도 이름이 같으면 400 `knows it by the same name as the deployed pipeline` | 이름을 서비스별로 유일하게 |
| PATCH(배포된 것) | 서버가 바로 다시 배포한다(timetable 갱신) | deploy 를 또 부를 필요 없음 |
| `trigger/{id}` | `manual__…` DAG run, 응답 `runId` | 태스크는 `ingestion_task` 하나 |
| `toggleIngestion/{id}` | `enabled` ↔ `is_paused` | |
| `kill/{id}` | 도는 run 이 없으면 400 | |
| DELETE | DAG 와 두 파일 삭제 | |
| `bulk/deploy [ids]` | 여러 개 | `/run` 은 쓰지 않는다(400) |
| `GET /status` | `{code 200, platform Airflow, version}` / 못 붙으면 404 본문 | 컨테이너 기동 직후 1~2분 |

### 실행 결과
- `GET /services/ingestionPipelines/{fqn}/pipelineStatus?startTs&endTs` → `[{runId, pipelineState(success|failed|partialSuccess|running), startDate(=timestamp), endDate, status:[{name:"Postgres", records, updated_records, warnings, errors, filtered, failures, operationMetrics}, {name:"OpenMetadata"…}]}]` (02장 `workflow_summary` 와 같은 내용). 실패하면 `status: []`. `fields=pipelineStatuses` 는 마지막 실행 목록.
- 로그: `GET /logs/{id}/last → {ingestion_task: <로그>, total}`, `GET /logs/{fqn}/{runId} → {logs, total, after}`. 실패 원인은 여기서 본다(`password authentication failed`).
- Airflow 3.4 (`/api/v2`, `/auth/token` JWT; `/api/v1` 은 410 비슷한 안내) 에서도 같은 run/task 를 볼 수 있다.
- UI 의 **Test Connection** = `POST /automations/workflows {workflowType: TEST_CONNECTION, request{connection, serviceType: Database, connectionType}}` + `trigger` → Airflow 에서 돌고 `response.steps[{name: CheckAccess, passed, errorLog, diagnosis{title, remediation}}]`.

### 내장 앱 (`/apps`)
- 설치된 앱: `GET /apps`(SearchIndexing, DataInsights, DataRetention, DataContractValidation, AutoPilot, Mcp, RdfIndex). `GET /apps/marketplace` 는 정의 목록(설치 안 된 CacheWarmup 등 포함). `appType: internal`(서버 Quartz) 과 `external`(ingestion 컨테이너, `pipelineType: application`), `scheduleType: ScheduledOrManual|NoSchedule`, 앱마다 봇(`SearchIndexingApplicationBot`).
- `POST /apps/trigger/{name} {config override}` → `GET /apps/name/{name}/status` 에 `AppRunRecord{status, runType: OnDemandJob, triggeredBy, startTime, endTime, config, successContext.stats.jobStats}`. `runs/latest` 와 `logs` 는 같은 마지막 기록이다(로그 텍스트가 아니다).
- 스케줄 변경은 PATCH `/appSchedule/cronExpression`. `POST /apps/schedule/{name}` 은 "App is Scheduled." 만 돌려주고 설정은 안 바꾼다(잡 재등록). marketplace 의 앱을 `POST /apps` 로 설치하려면 서버 설정에서 enabled 여야 한다(아니면 400 `App is not enabled`).

## 헷갈렸던 점 / 함정
- `ingestion` 컨테이너(5GB 이미지) 는 `--profile airflow` 로 따로 띄운다. 서버는 못 붙으면 `status` 에 404 를 돌려주고 다음 호출 때 다시 시도한다.
- 생성된 DAG 파일은 `airflow` 사용자 소유라 `docker exec` 기본 사용자로는 안 보인다(`-u root`).
- `MASK_PASSWORDS_API=false` 여도 admin 의 서비스 조회는 마스킹(02장). 배포 JSON 에도 접속 정보는 없고 봇 JWT 만 있다.
- `/apps/name/{name}/extension` 은 2.1.2 에서 500 (`extensionType` null).

## 오해 → 실제
- **오해**: `startDate` 는 `"2026-12-29"` 처럼 날짜만 줘도 된다.
  **실제**: date-time 만 받는다(400 Invalid request format) (`test_client_status_and_pipeline_entity`).
- **오해**: PATCH 로 스케줄을 바꾸면 다시 `deploy` 해야 Airflow 에 반영된다.
  **실제**: 배포된 파이프라인은 PATCH 때 서버가 바로 재배포한다 (`test_deploy_writes_dag_and_config`).
- **오해**: DAG id 는 FQN 이라 서비스가 다르면 같은 이름을 써도 된다.
  **실제**: `name` 이 그대로 DAG id 라 충돌하면 400 (`test_deploy_writes_dag_and_config`).
- **오해**: `POST /apps/schedule/{name}` 으로 cron 을 바꾼다.
  **실제**: 설정은 안 바뀌고 PATCH 가 바꾼다 (`test_internal_apps`).
- **오해**: `/apps/name/{name}/logs` 는 실행 로그다.
  **실제**: 마지막 `AppRunRecord` 와 같다 (`test_internal_apps`).

## 대응 테스트
- [tests/test_14_ingestion_pipeline.py](../tests/test_14_ingestion_pipeline.py) (`docker compose --profile airflow up -d --wait`, 없으면 skip)

## 참고
- https://docs.open-metadata.org/latest/deployment/ingestion/openmetadata (OpenMetadata 가 관리하는 ingestion = Airflow 컨테이너)
- https://docs.open-metadata.org/latest/deployment/ingestion/external (외부 스케줄러에서 `metadata ingest`)
- https://docs.open-metadata.org/swagger.html#tag/Ingestion-Pipelines
- https://docs.open-metadata.org/latest/how-to-guides/admin-guide/data-insights (앱 예: Data Insights)
