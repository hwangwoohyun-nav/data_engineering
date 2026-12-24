# 01. 데이터베이스, 테이블, 웨어하우스 레이아웃

**한 줄 요약**: 테이블 = 메타스토어의 한 줄(열·포맷·SerDe·Location·파라미터) + 웨어하우스의 디렉터리 하나. Hive 4 는 `CREATE TABLE` 로 만든 ACID 아닌 테이블을 **EXTERNAL + purge 로 번역해 저장**하므로, "managed 인지 external 인지" 보다 **DROP 때 파일이 지워지는지(`external.table.purge`)** 를 봐야 한다.

## 핵심 개념
- **데이터베이스 = 디렉터리**: `CREATE DATABASE d` 는 `<warehouse>/d.db/` 를 만든다. `LOCATION` 으로 다른 곳을 줄 수 있고 `DESCRIBE DATABASE` 가 알려 준다. 테이블이 있으면 `DROP DATABASE` 는 `is not empty` 로 거부되고 `CASCADE` 가 필요하다.
- **테이블 = 메타데이터 + 디렉터리**: `DESCRIBE FORMATTED` 의 `Location:`, `Table Type:`, `InputFormat:`/`OutputFormat:`, `SerDe Library:`, `Table Parameters:` 가 전부다. 기본 포맷은 TEXTFILE(`TextInputFormat` + `LazySimpleSerDe`). 이름은 전부 소문자로 저장된다 (`MixedCase` → `mixedcase`, 디렉터리도).
- **세 종류의 테이블** (Hive 4 기준):
  | 만드는 법 | Table Type | 파라미터 | DROP 하면 파일 |
  |---|---|---|---|
  | `CREATE TABLE t ...` (ACID 아님) | `EXTERNAL_TABLE` | `TRANSLATED_TO_EXTERNAL=TRUE`, `external.table.purge=TRUE` | 지워진다 |
  | `CREATE EXTERNAL TABLE t ... LOCATION` | `EXTERNAL_TABLE` | (없음) | 남는다. 같은 LOCATION 에 다시 만들면 데이터가 보인다 |
  | `CREATE EXTERNAL TABLE ... TBLPROPERTIES('external.table.purge'='true')` | `EXTERNAL_TABLE` | `external.table.purge=true` | 지워진다 |
  | `... STORED AS ORC TBLPROPERTIES('transactional'='true')` | `MANAGED_TABLE` | `transactional=true` | 지워진다 |
  번역은 메타스토어의 `metastore.metadata.transformer.class`(기본 `MetastoreDefaultTransformer`) 가 한다. `SHOW CREATE TABLE` 도 번역된 결과(`CREATE EXTERNAL TABLE` + `TRANSLATED_TO_EXTERNAL`)를 돌려준다.
- **진짜 managed 는 ACID 뿐**: `transactional=true` 는 ORC 여야 한다 (`The table must be stored using an ACID compliant format`). `transactional_properties=insert_only` 면 TEXTFILE 도 된다 (insert-only ACID).
- **RENAME**: 번역된 테이블(purge)은 디렉터리도 같이 옮겨진다. 진짜 EXTERNAL 은 Location 이 그대로다.
- **TRUNCATE**: 번역된 테이블은 되고(파일만 지움, 테이블은 남음), 진짜 EXTERNAL 은 `Cannot truncate non-managed table`.
- **`CREATE TABLE LIKE`**: 스키마/포맷만 복사, 데이터는 0 행.

## 헷갈렸던 점 / 함정
- `hive.support.concurrency` 와 `hive.txn.manager` 는 **세션 `SET` 이 조용히 무시된다** (다른 설정은 먹힌다). 공식 이미지 기본은 `DummyTxnManager` 라 ACID 테이블을 만들 수조차 없다 (`This command is not allowed on an ACID table ... with a non-ACID transaction manager`). 그래서 compose 의 `SERVICE_OPTS`(`-Dhive.support.concurrency=true -Dhive.txn.manager=...DbTxnManager`) 와 로컬 템플릿 `etc/hive-site.local.xml` 에서 서버 설정으로 켰다. 06장 compaction 을 위해 metastore 쪽 `hive.compactor.initiator.on/cleaner.on` 도 켰다.
- impyla 는 컴파일 단계 오류(SemanticException)는 `HiveServer2Error`, 실행 단계 오류(DDLTask 의 MetaException 등)는 `OperationalError` 로 낸다. 둘 다 `impala.error.Error` 의 하위라 넓게 잡으려면 그걸 쓴다.
- 로컬 파일시스템이라 `fs.trash.interval=0`, DROP 은 바로 지운다 (HDFS 에서는 `.Trash` 로 가고 `PURGE` 로 건너뛴다).

## 오해 → 실제
- **오해**: 세션에서 `SET hive.txn.manager=DbTxnManager` 를 주면 ACID 테이블을 만들 수 있다.
  **실제**: 읽어 보면 값이 바뀌지 않는다. 서버 설정으로만 바꿀 수 있다. `test_txn_manager_cannot_be_changed_per_session`.
- **오해**: `transactional=true` 를 TEXTFILE 에 주면 컴파일 단계에서 거부된다.
  **실제**: 메타스토어가 테이블을 만들 때 거부한다 (실행 단계, `OperationalError`). `test_truly_managed_table_requires_acid`.
- **오해**: `SHOW CREATE TABLE` 은 `db.table` 로 이름을 붙인다.
  **실제**: `CREATE EXTERNAL TABLE \`sct\`(` 처럼 테이블 이름만 나온다. `test_show_create_table_round_trips`.
- (맞은 예측) `CREATE TABLE` 은 `EXTERNAL_TABLE` + `TRANSLATED_TO_EXTERNAL=TRUE` 로 저장되고 DROP 하면 파일이 지워진다. `test_plain_create_table_is_translated_to_external`, `test_drop_translated_table_deletes_files`.

## 대응 테스트
- [tests/test_01_tables_layout.py](../tests/test_01_tables_layout.py)

## 참고
- DDL: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL
- Hive 3/4 의 managed/external 과 translated 테이블: https://cwiki.apache.org/confluence/display/Hive/Managed+vs.+External+Tables , HIVE-22158 (MetastoreDefaultTransformer)
- ACID 설정 (`hive.txn.manager`, `hive.support.concurrency`): https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions#HiveTransactions-Configuration
