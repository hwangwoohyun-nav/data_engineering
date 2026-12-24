# 03. Unity Catalog 모델: 3단계 이름공간, securable 종류, REST 와 SDK (OSS 서버로)

**한 줄 요약**: Unity Catalog 는 `catalog.schema.object` 3단계 이름공간에 테이블·볼륨·함수(·모델) 를 나란히 두는 **메타데이터 서비스** 다. OSS 서버(docker) 가 Databricks 와 같은 `/api/2.1/unity-catalog/*` 경로를 구현하므로 `databricks-sdk` 의 `w.catalogs/schemas/tables/volumes/functions` 가 그대로 통한다. 외부 테이블 등록은 파일을 만들지 않고 위치와 스키마만 기록한다.

## 핵심 개념
- **OSS 서버**: `unitycatalog/unitycatalog:v0.8.0` 이미지, 8080 포트, 기본 인증 끔(`server.authorization=disable`), 샘플 카탈로그 `unity` + 스키마 `default` + 테이블 4개(`numbers`/`user_countries` EXTERNAL DELTA, `marksheet` MANAGED, `marksheet_uniform`), 볼륨 2개(`json_files` EXTERNAL, `txt_files` MANAGED), 함수 2개(`lowercase`, `sum` — Python 본문이 `routine_definition`). 테스트는 `conftest.UCServer` 가 임시 디렉터리를 `/data` 로 마운트해 띄우고 끝나면 지운다.
- **REST 경로**: `GET/POST /catalogs`, `/schemas?catalog_name=`, `/tables?catalog_name=&schema_name=`, `/volumes`, `/functions`, 단건은 3단계 이름 `GET /tables/learn.s1.t1`, 삭제는 `DELETE /tables/<full_name>`. 에러는 `{"error_code": "CATALOG_ALREADY_EXISTS" | "FAILED_PRECONDITION" …, "message"}`.
- **테이블 등록**: `table_type`(EXTERNAL/MANAGED), `data_source_format`(DELTA/PARQUET/…), `storage_location`, `columns[]`(`name`, `type_name`, `type_text`, `type_json`, `position`). EXTERNAL 등록은 **메타데이터만** — 데이터 디렉터리는 비어 있다(실제 데이터는 04장에서 엔진이 쓴다). MANAGED 는 카탈로그/스키마에 `storage_root` 가 있어야 하며 없으면 500(`stagingLocation is null`).
- **삭제 순서**: 테이블이 있는 스키마는 지울 수 없다(`Cannot delete schema with tables`). 테이블 → 볼륨 → 스키마 → 카탈로그 순.
- **자격 증명 vending**: `POST /temporary-table-credentials {table_id, operation}` 이 저장소 임시 자격 증명과 `url` 을 준다. `file://` 위치엔 자격 증명이 `None` 이고 url 만 온다. 클라우드 저장소(S3 등) 에서는 여기서 STS 토큰을 받아 엔진이 직접 읽는다 — Databricks 외부에서 UC 테이블을 읽는 방식.
- **SDK**: `WorkspaceClient(config=Config(host="http://127.0.0.1:<port>", token="unused"))` 로 OSS 서버에 붙는다. `w.tables.get("unity.default.numbers").columns` 의 `type_name` 은 `ColumnTypeName` enum. 워크스페이스 전용 API(`current_user.me()` SCIM) 는 OSS 에 없어 `NotFound`.

## 헷갈렸던 점 / 함정
- OSS 의 목록/생성 응답엔 테이블의 `full_name` 이 없다(스키마엔 있다). SDK 객체의 `full_name` 이 `None` 이므로 `f"{catalog_name}.{schema_name}.{name}"` 으로 만든다.
- 00장 함정 그대로: SDK 는 생성 시 `/.well-known/databricks-config` 를 조회하는데 OSS 는 404 라 경고만 찍고 진행한다. `retry_timeout_seconds` 를 짧게 둔다.
- 컨테이너 안 경로(`/data/...`) 와 호스트 경로가 다르면 `storage_location` 을 호스트 엔진이 못 연다. 04장에서 같은 절대 경로로 마운트한다.

## 오해 → 실제
- **오해**: SDK 의 `tables.delete()` 는 OSS 서버에서도 그냥 된다.
  **실제**: 서버가 본문으로 `"200 OK"` 텍스트를 보내 SDK 가 `JSONDecodeError` 를 던진다. 하지만 삭제는 이미 됐다. (`test_sdk_delete_succeeds_but_raises_because_the_oss_body_is_not_json`)
- **오해**: EXTERNAL 테이블을 만들면 `_delta_log` 가 생긴다.
  **실제**: 카탈로그는 위치만 기록한다. 디렉터리는 비어 있다. (`test_rest_create_is_metadata_only_and_managed_needs_a_storage_root`)
- **오해**: MANAGED 테이블은 위치를 안 주면 서버가 알아서 정한다.
  **실제**: `storage_root` 가 없으면 500. (같은 테스트)

## 스스로 답해볼 질문
1. Databricks 의 UC 와 OSS UC 가 공유하는 것은 API 와 모델이다. 공유하지 않는 것(권한 모델, lineage, 거버넌스 UI) 은 무엇이고 어디까지 OSS 로 배울 수 있나?
2. 자격 증명 vending 이 있으면 저장소 키를 엔진에 나눠 줄 필요가 없다. 어떤 보안 문제를 없애나?
3. 외부 테이블의 데이터를 UC 를 거치지 않고 파일로 직접 바꾸면 카탈로그는 어떻게 되나? (04장에서 확인)

## 대응 테스트
- [tests/test_03_unity_catalog.py](../tests/test_03_unity_catalog.py)

## 참고
- Unity Catalog OSS 문서: https://docs.unitycatalog.io/
- UC OSS REST API (OpenAPI): https://github.com/unitycatalog/unitycatalog/blob/main/api/all.yaml
- Databricks Unity Catalog 개념 (object model): https://docs.databricks.com/aws/en/data-governance/unity-catalog/
- Tables API (Databricks): https://docs.databricks.com/api/workspace/tables
- Credential vending: https://docs.databricks.com/aws/en/external-access/
