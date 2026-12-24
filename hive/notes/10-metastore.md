# 10. Metastore: Thrift API 와 백엔드 DB

**한 줄 요약**: HiveServer2 는 메타데이터를 하나도 갖고 있지 않다. 테이블·열·파티션·통계는 전부 Hive Metastore(HMS) 가 PostgreSQL 의 `DBS/TBLS/SDS/COLUMNS_V2/PARTITIONS/…` 에 저장하고, HS2 도 Spark 도 Trino 도 Thrift(9083) 로 HMS 에 묻는다. HMS 는 **파일을 모르므로** 파일을 지우거나 LOCATION 을 바꿔도 메타데이터는 그대로다.

## 핵심 개념
- **Thrift API**: `pymetastore` 의 `HMS.create(host, 9083)` 로 `list_databases/get_database/list_tables/list_partitions/get_partitions` 는 된다. 그러나 **`get_table`(그리고 그걸 쓰는 `list_columns`)은 Hive 4 HMS 에서 `Invalid method name`** — 옛 Thrift 메서드가 제거됐고 `get_table_req(GetTableRequest)` 로 바뀌었다. 원시 클라이언트(`hms.client`) 로 `get_table_req`, `get_partition_names(db, t, -1)`, `get_config_value('metastore.warehouse.dir', …)` 를 부른다.
- **Table 객체** (`get_table_req(...).table`): `tableType`, `owner`(doAs 가 꺼져 있어 HS2 프로세스 사용자 `hive`), `sd`(StorageDescriptor: `location`, `inputFormat`, `serdeInfo.serializationLib`, `cols`), `partitionKeys`, `parameters`(TBLPROPERTIES + 통계). 파티션 테이블의 `numRows` 는 테이블이 아니라 **파티션별** `parameters` 에 있다.
- **백엔드 테이블** (psycopg 로 PostgreSQL `metastore` DB, 식별자는 대문자라 따옴표 필요):
  | 테이블 | 내용 |
  |---|---|
  | `DBS` | 데이터베이스 (`NAME`, `DB_LOCATION_URI`) |
  | `TBLS` | 테이블 (`TBL_NAME`, `TBL_TYPE`, `DB_ID`, `SD_ID`) |
  | `SDS` | 저장 정보 (`LOCATION`, `INPUT_FORMAT`, `CD_ID`, SerDe 는 `SERDES`) |
  | `COLUMNS_V2` | 열 (`CD_ID` 로 SDS 와, `INTEGER_IDX` 순서). **파티션 열은 없다** |
  | `PARTITION_KEYS` | 파티션 열 (`TBL_ID`) |
  | `PARTITIONS` + `PARTITION_PARAMS` | 파티션(`PART_NAME`) 과 파티션별 통계 |
  | `TABLE_PARAMS` | TBLPROPERTIES + 테이블 통계 |
  | `TAB_COL_STATS` | 열 통계 (`LONG_LOW/HIGH_VALUE`, `NUM_NULLS`, `NUM_DISTINCTS`, HLL `BIT_VECTOR`). Hive 4 는 `TBL_ID` 로 잇는다 (옛 `DB_NAME/TABLE_NAME` 열 없음) |
  | `VERSION` | `SCHEMA_VERSION` (schematool 이 관리, `4.x`) |
  | `TXNS/HIVE_LOCKS/COMPACTION_QUEUE/…` | ACID 트랜잭션·락·compaction 도 같은 DB |
- **메타스토어와 파일이 어긋날 때**:
  - 파티션 디렉터리의 **파일만 지우면** 파티션은 남고 쿼리는 0행. **디렉터리까지 지우면** 파티션은 남지만 읽기가 `FileNotFoundException` 으로 실패. `MSCK REPAIR TABLE t DROP PARTITIONS` 가 파일 기준으로 메타스토어를 맞춘다 (`ADD`/`SYNC` 도 있다).
  - `ALTER TABLE t SET LOCATION` 은 메타데이터만 바꾼다. 파일은 안 움직이고, **기존 파티션은 자기 위치를 따로 기억**하므로 그대로 읽히며, 새 파티션만 새 위치에 생긴다.
  - `RENAME TO` 는 (번역된 external/managed) 디렉터리를 실제로 옮기고 `TBLS` 행을 바꾼다 (01장).
- **HS2 와 HMS**: `hive.metastore.uris=thrift://…` 로 HS2 가 HMS 를 가리킨다. HS2 는 캐시 없이 매번 묻는다 (HMS 가 죽으면 `SELECT` 도 실패).

## 헷갈렸던 점 / 함정
- pymetastore 0.4.2 는 Hive 3 Thrift 기준이라 Hive 4 HMS 에 일부 메서드가 없다. 에러가 `Invalid method name` 이면 원시 클라이언트의 `_req` 변형을 쓴다.
- PostgreSQL 에서 식별자는 전부 대문자(`"TBLS"`) 라 따옴표 없이는 못 찾는다. 에러가 난 트랜잭션은 롤백 전까지 모든 쿼리를 거부하므로 테스트는 `autocommit=True` 로 연다.
- `DESCRIBE FORMATTED t PARTITION (dt='…')` 로 파티션 자체의 Location/Parameters 를 본다 (`conftest.describe_formatted(partition=)`).

## 오해 → 실제
- **오해**: 파티션 디렉터리를 지워도 "파일 지움" 과 같이 0행이다.
  **실제**: 파일만 지우면 0행, 디렉터리를 지우면 `does not exist` 에러. `test_metastore_and_files_can_disagree`.
- **오해**: `TAB_COL_STATS` 는 `DB_NAME/TABLE_NAME` 으로 찾는다 (Hive 3).
  **실제**: Hive 4 는 `TBL_ID` 뿐. `test_column_stats_live_in_tab_col_stats`.
- **오해**: `pymetastore.get_table` 이 된다.
  **실제**: `Invalid method name: 'get_table'`, `get_table_req` 로. `test_pymetastore_wrappers_that_still_work_on_hive4`.
- (맞은 예측) 파티션 열은 `COLUMNS_V2` 가 아니라 `PARTITION_KEYS`, 파티션 테이블 통계는 파티션에, SET LOCATION 은 파일 안 옮김, 기존 파티션은 옛 위치 유지.

## 대응 테스트
- [tests/test_10_metastore.py](../tests/test_10_metastore.py)

## 참고
- Metastore 관리/스키마: https://cwiki.apache.org/confluence/display/Hive/AdminManual+Metastore+Administration , Hive 4 schema tool: https://cwiki.apache.org/confluence/display/Hive/Hive+Schema+Tool
- Thrift IDL (`get_table_req` 등): https://github.com/apache/hive/blob/rel/release-4.2.1/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift
- MSCK REPAIR: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-RecoverPartitions(MSCKREPAIRTABLE)
- pymetastore: https://github.com/kmassada/pymetastore
