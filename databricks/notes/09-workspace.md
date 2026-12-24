# 09. 워크스페이스 실습: 로컬에서 배운 것을 실 서비스에 대어 보기 (계정 필요, 미검증)

**한 줄 요약**: 00~08장은 전부 로컬 대체물(mock REST, UC OSS, Spark Declarative Pipelines, sqlite MLflow) 이었다. 이 장은 같은 SDK 코드를 실제 워크스페이스에 대어 본다 — 통합 인증, SQL Statement Execution API, Files API(볼륨), 서버리스 일회성 실행. **이 레포를 만든 세션엔 워크스페이스가 없어 테스트는 skip 상태만 확인했다. 아래 내용은 공식 문서와 SDK 시그니처(0.180.0) 기준이며 통과를 본 적이 없다.** `.env` 를 채우면 돌고, 틀린 부분이 있으면 그때 고친다.

## 준비 (Free Edition 으로 가능)
1. https://www.databricks.com/learn/free-edition 에서 계정을 만든다 (서버리스 전용, SQL 웨어하우스 포함).
2. 워크스페이스 설정 → Developer → Access tokens 에서 PAT 를 만든다. 또는 서비스 주체 OAuth(`DATABRICKS_CLIENT_ID/SECRET`).
3. `databricks/.env` (`.env.example` 참고): `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `LEARN_DATABRICKS_WAREHOUSE_ID`(SQL Warehouses 의 id), `LEARN_DATABRICKS_VOLUME`(`/Volumes/<catalog>/<schema>/<volume>`, 쓰기 권한 필요).
4. `uv run pytest tests/test_09_workspace.py -v`. 운영 워크스페이스엔 절대 돌리지 않는다 (사용자 홈과 볼륨에 임시 파일을 만들고 지운다).

## 핵심 개념 (문서 기준)
- **통합 인증**: `WorkspaceClient()` 가 `.env` 의 `DATABRICKS_*` 를 읽는다(01장). `w.current_user.me()` 가 SCIM `Me`. `w.config.auth_type` 은 `pat` 또는 `oauth-m2m`.
- **SQL Statement Execution API**: `w.statement_execution.execute_statement(statement, warehouse_id, wait_timeout="30s")` → `StatementResponse(status.state, manifest.schema.columns, result.data_array)`. 기본 `format=JSON_ARRAY` 는 값이 전부 문자열. `wait_timeout` 안에 못 끝나면 `PENDING`/`RUNNING` 으로 돌아오고 `get_statement(statement_id)` 로 폴링. **SQL 오류는 예외가 아니라 `status.state == FAILED` + `status.error.message`** 다 (06장의 run 과 같은 패턴). 큰 결과는 `disposition=EXTERNAL_LINKS` 로 presigned URL 청크.
- **Files API (볼륨)**: `w.files.upload(path, BinaryIO, overwrite=)`, `download(path).contents.read()`, `delete(path)`. 경로는 `/Volumes/<catalog>/<schema>/<volume>/…`. 03장의 UC OSS 엔 볼륨 메타데이터만 있고 Files API 는 없다 — 실 서비스 전용.
- **서버리스 일회성 실행**: `w.workspace.upload(path, bytes, format=AUTO)` 로 스크립트를 사용자 홈에 올리고, `w.jobs.submit_and_wait(run_name, environments=[JobEnvironment(environment_key, spec=Environment(client="2"))], tasks=[SubmitTask(task_key, environment_key, spark_python_task)], timeout=…)`. `new_cluster` 없이 `environment_key` 만 주면 서버리스. 06장처럼 `result_state` 를 직접 본다.

## 헷갈렸던 점 / 함정 (예상)
- Free Edition 은 클래식 클러스터(`new_cluster`) 를 못 만든다. 서버리스(`environment_key`) 만.
- `wait_timeout` 은 `"5s"`~`"50s"` 문자열이고 `0s` 면 비동기.
- 볼륨 쓰기엔 `WRITE VOLUME` 권한, 사용자 홈 `/Workspace/Users/<me>` 는 기본 쓰기 가능.

## 오해 → 실제
- 실행하지 못해 비어 있다. `.env` 를 채워 돌린 뒤 틀린 예측을 여기에 적는다.

## 스스로 답해볼 질문
1. 로컬 mock 으로 검증한 02장의 재시도/에러 매핑이 실 서비스에서도 같은가? 429 를 실제로 받아 보려면?
2. Statement Execution API 와 `pipeline_task`/서버리스 잡의 비용 단위(DBU) 는 어디서 보나?
3. 03장에서 UC OSS 로 만든 카탈로그 구조가 실 UC 와 같은 REST 로 보이나? `full_name` 같은 빠진 필드는?

## 대응 테스트
- [tests/test_09_workspace.py](../tests/test_09_workspace.py) — `.env` 없으면 전부 skip

## 참고
- Free Edition: https://docs.databricks.com/aws/en/getting-started/free-edition
- 통합 인증: https://docs.databricks.com/aws/en/dev-tools/auth/unified-auth
- Statement Execution API: https://docs.databricks.com/api/workspace/statementexecution
- Files API (볼륨): https://docs.databricks.com/api/workspace/files
- 서버리스 잡 환경: https://docs.databricks.com/aws/en/jobs/run-serverless-jobs
- Python SDK: https://databricks-sdk-py.readthedocs.io/
