# 02. 카탈로그, 스키마, 커넥터

**한 줄 요약**: Trino 의 이름은 항상 `catalog.schema.table` 세 단이고, **카탈로그 = 커넥터 인스턴스** 다. 어떤 SQL 이 되는지는 커넥터가 정하며(tpch 는 읽기 전용, memory 는 행 수정 불가), `catalog.management=dynamic` 이면 카탈로그를 재시작 없이 SQL 로 만들고 지운다.

## 핵심 개념
- **세 단 이름과 USE**: 연결에 catalog/schema 가 없으면 `nation` 처럼 한 단만 쓰면 `MISSING_SCHEMA_NAME` 이다. `USE tpch.tiny` 를 실행하면 서버가 `X-Trino-Set-Catalog/Schema` 헤더를 돌려주고 클라이언트가 세션에 기억한다(`conn._client_session.catalog`). 연결할 때 `catalog=`, `schema=` 로 기본값을 줄 수도 있다 (`test_three_part_names_and_use`).
- **메타데이터는 카탈로그마다 따로**: `SHOW SCHEMAS FROM tpch`, `SHOW TABLES FROM tpch.tiny`, `SHOW CREATE TABLE`, 그리고 `tpch.information_schema.tables` 처럼 **information_schema 가 카탈로그마다 하나씩** 있고 그 카탈로그만 안다. 전체 카탈로그 목록은 `system.metadata.catalogs`(connector_name 포함), 커넥터가 받는 `WITH (...)` 속성은 `system.metadata.table_properties` 에서 본다 (`test_metadata_is_per_catalog`).
- **지원 범위는 커넥터가 정한다**: tpch 는 `CREATE TABLE` 이 `NOT_SUPPORTED`("does not support creating tables"). memory 는 CTAS/INSERT/TRUNCATE 는 되지만 `DELETE ... WHERE`, `UPDATE`, 심지어 조건 없는 `DELETE` 도 "does not support modifying table rows" 다. 통째로 비우려면 `TRUNCATE TABLE` (`test_connectors_differ_in_what_they_support`). 행 단위 DML 은 Iceberg/Delta/JDBC 같은 커넥터에서 (05, 07, 08장).
- **동적 카탈로그**: `CREATE CATALOG x USING tpch WITH ("tpch.splits-per-node" = '2')` 는 즉시 `SHOW CATALOGS` 에 보이고 **worker 도 바로 안다**(쿼리가 실행되고 split 수가 2로 바뀐 것이 증거). `catalog.store=file`(기본) 이라 `etc/catalog/x.properties` 파일이 생기고 `DROP CATALOG` 하면 지워진다. 같은 이름은 `ALREADY_EXISTS` (`test_create_catalog_without_restart`).
- **커넥터 플러그인 목록**: 없는 커넥터 이름을 주면 "No factory for connector ... Available factories: [hive, delta_lake, lakehouse, memory, postgresql, iceberg, duckdb, kafka, …]" 로 이미지에 든 플러그인 38개가 나온다. 단, 이건 `GENERIC_INTERNAL_ERROR`(TrinoQueryError)로 분류된다.

## 헷갈렸던 점 / 함정
- `conn.catalog` 같은 공개 속성은 USE 를 반영하지 않는다. 세션 상태는 `conn._client_session` 에 있다.
- 동적 카탈로그 파일은 coordinator 가 쓴다. compose 에서 `etc/catalog` 를 coordinator 에만 쓰기 가능으로 마운트했다(worker 는 읽기 전용). 테스트가 실패하면 파일이 남을 수 있으니 `ls etc/catalog` 로 확인한다.
- `DELETE FROM t`(조건 없음)도 memory 에서는 안 된다. "비우기" 와 "행 삭제" 는 다른 기능(TRUNCATE vs DELETE)이다.

## 오해 → 실제
- **오해**: 한 단 이름을 쓰면 `MISSING_CATALOG_NAME` 이 난다.
  **실제**: `MISSING_SCHEMA_NAME`. 스키마가 정해지지 않았다는 쪽으로 보고한다. (`test_three_part_names_and_use`)
- **오해**: memory 커넥터에서 조건 없는 `DELETE` 는 테이블 비우기로 동작한다.
  **실제**: 조건이 있든 없든 "modifying table rows" 라 `NOT_SUPPORTED`. `TRUNCATE TABLE` 만 된다. (`test_connectors_differ_in_what_they_support`)
- **오해**: 없는 커넥터는 사용자 오류(NOT_FOUND)다.
  **실제**: `GENERIC_INTERNAL_ERROR`(INTERNAL_ERROR 타입)로 온다. 클라이언트 예외도 `TrinoQueryError` 다. (`test_create_catalog_without_restart`)
- **예측 (맞음)**: 동적 CREATE CATALOG 는 재시작 없이 worker 까지 반영되고 파일이 생긴다. tpch 는 CREATE TABLE 불가.

## 대응 테스트
- [tests/test_02_catalogs.py](../tests/test_02_catalogs.py)

## 참고
- 개념(catalog/schema/table): https://trino.io/docs/current/overview/concepts.html#catalog
- 카탈로그 관리 속성: https://trino.io/docs/current/admin/properties-catalog.html , CREATE CATALOG: https://trino.io/docs/current/sql/create-catalog.html
- memory 커넥터: https://trino.io/docs/current/connector/memory.html , system 커넥터(`metadata.*`): https://trino.io/docs/current/connector/system.html
- 커넥터 목록: https://trino.io/docs/current/connector.html
