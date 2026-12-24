# 02. 카탈로그, 스키마, 커넥터

**한 줄 요약**: 테이블은 항상 `catalog.schema.table` 세 단이고, **카탈로그는 `etc/catalog/<이름>.properties` 파일 하나** 다. 파일을 추가하면 재시작해야 보이고(Presto 엔 `CREATE CATALOG` 이 없다), 같은 SQL 이라도 커넥터마다 되는 것이 다르다.

## 핵심 개념
- **세 단 이름**: `tpch.tiny.nation` 처럼 카탈로그(커넥터 인스턴스)·스키마·테이블. 카탈로그 이름은 파일 이름이고 커넥터는 그 안의 `connector.name` 이라 둘이 다를 수 있다 (`hive` 카탈로그의 커넥터는 `hive-hadoop2`, `postgres` 는 `postgresql`). `system.metadata.catalogs` 가 `catalog_name`/`connector_name` 을 같이 보여 준다.
- **정적 카탈로그**: `CREATE CATALOG` 은 문법 오류(`mismatched input 'CATALOG'`). 파일을 `etc/catalog` 에 넣어도 `SHOW CATALOGS` 엔 안 나오고, coordinator 와 worker 를 **모두** 재시작해야 나온다 (worker 도 같은 카탈로그 파일이 있어야 split 을 처리한다). Trino 의 `catalog.management=dynamic` 같은 것은 없다.
- **메타데이터 보는 법**: `SHOW SCHEMAS FROM c`, `SHOW TABLES FROM c.s`, `SHOW COLUMNS`/`DESCRIBE`(같은 결과), `SHOW CREATE TABLE`, 그리고 카탈로그마다 있는 `information_schema`(`tables`, `columns` 등). `system.metadata.table_properties`/`schema_properties` 는 `WITH (...)` 에 쓸 수 있는 속성을 커넥터별로 알려 준다 (스키마 `location` 은 hive/iceberg 만).
- **내장 카탈로그**: `system`(스키마 `runtime`/`metadata`/`jdbc`/`information_schema`), `tpch`(스키마 `tiny`=sf0.01, `sf1`…`sf100000`; 생성 데이터, 읽기 전용), `memory`(worker RAM 에 저장, `memory.max-data-per-node`), `jmx`(스키마 `current`/`history`; MBean 이 테이블이라 `"java.lang:type=runtime"` 처럼 따옴표로 감싼다. `node` 열로 노드마다 한 행).
- **커넥터마다 지원 범위**: 같은 `INSERT` 가 tpch 에선 `NOT_SUPPORTED: This connector does not support inserts`, memory 에선 된다. memory 는 `CREATE SCHEMA/TABLE AS/INSERT/SELECT/DROP` 만 되고 `DELETE`/`UPDATE` 는 `NOT_SUPPORTED`. 에러 이름 `NOT_SUPPORTED` 가 "SQL 은 맞는데 이 커넥터가 못 한다" 의 신호다.
- **`USE` 의 실체**: `USE tpch.tiny` 는 서버가 `X-Presto-Set-Catalog: tpch`, `X-Presto-Set-Schema: tiny` 응답 헤더를 돌려주는 것이고, **클라이언트가 그 헤더를 다음 요청에 반영해야** 기본 스키마가 바뀐다. `presto-python-client 0.8.4` 는 `X-Presto-Set-Session` 은 처리하지만 Set-Catalog/Schema 는 처리하지 않아 `USE` 뒤에도 `Schema must be specified when session schema is not set` 이 난다. 기본 카탈로그/스키마는 `connect(catalog=, schema=)` 로 준다.

## 헷갈렸던 점 / 함정
- `SHOW SCHEMAS FROM tpch` 엔 `tiny` 외에 `sf300`, `sf3000`, `sf30000` 도 있다 (문서의 sf1~sf100000 사이사이).
- `etc/catalog` 를 `:ro` 로 바인드 마운트했으므로 호스트에서 파일을 넣으면 두 컨테이너에 바로 보인다. 그래도 재시작 전엔 로드되지 않는다. 테스트는 `learn_tpcds.properties` 를 만들고 `docker compose restart presto presto-worker` 를 두 번(추가/제거) 한다 (약 1분).
- `DESCRIBE` 와 `SHOW COLUMNS` 의 결과엔 `Comment`/`Extra` 외에 precision/scale/길이 열도 붙어 7열이다. 이름·타입만 비교한다.

## 오해 → 실제
- 이 장의 예측(동적 카탈로그 없음, `USE` 가 python 클라이언트에선 안 먹음, tpch 읽기 전용, memory 의 DELETE/UPDATE 불가, jmx 노드 2행)은 모두 맞았다. 다만 "USE 가 안 먹는 이유" 를 클라이언트 쪽으로 짐작만 했는데, `requests` 로 `/v1/statement` 를 직접 호출해 서버가 `X-Presto-Set-Catalog/Schema` 를 **보내긴 한다** 는 것까지 확인했다 (`test_use_is_sent_by_server_as_header_but_this_client_ignores_it`).

## 대응 테스트
- [tests/test_02_catalogs.py](../tests/test_02_catalogs.py)

## 참고
- 커넥터 목록: https://prestodb.io/docs/current/connector.html
- system 커넥터: https://prestodb.io/docs/current/connector/system.html , memory: https://prestodb.io/docs/current/connector/memory.html , jmx: https://prestodb.io/docs/current/connector/jmx.html , tpch: https://prestodb.io/docs/current/connector/tpch.html
- USE: https://prestodb.io/docs/current/sql/use.html , SHOW SCHEMAS/TABLES/COLUMNS: https://prestodb.io/docs/current/sql.html
- 클라이언트 프로토콜 헤더(Set-Catalog/Set-Schema): https://github.com/prestodb/presto/blob/0.300/presto-client/src/main/java/com/facebook/presto/client/PrestoHeaders.java
