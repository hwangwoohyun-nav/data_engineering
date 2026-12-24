# 05. 메타데이터 테이블과 data skipping

**한 줄 요약**: `.hoodie/metadata` 는 테이블 자신의 파일 목록(files)·컬럼 통계(column_stats)·파티션 통계(partition_stats) 를 담은 **또 하나의 Hudi MOR 테이블(HFile)** 이고, 1.2 에서는 기본으로 켜져 있다. 읽기는 이것으로 파일시스템 listing 을 피하고, 컬럼 통계로 필터에 안 맞는 parquet 을 건너뛴다(data skipping, 기본 on). record index / secondary index / expression index 도 이 테이블의 파티션으로 추가된다.

## 핵심 개념
- **구조**: `.hoodie/metadata/.hoodie/hoodie.properties` 에 `table.type=MERGE_ON_READ`, `table.name=<이름>_metadata`, `base.file.format=HFILE`. 데이터 커밋마다 메타데이터 테이블에 `deltacommit` 이 쌓인다. `spark.read.format("hudi").load(".../.hoodie/metadata")` 로 읽을 수 있다 (`key`, `type`, `filesystemMetadata`, `ColumnStatsMetadata` …; type 2 = 파일 목록).
- **파티션(= 인덱스 종류)**: 기본 `files`, `column_stats`, `partition_stats`. 옵션으로 `record_index`(04장), `secondary_index_<이름>`, `expr_index_<이름>`. 정의는 `.hoodie/.index_defs/index.json`, 목록은 `SHOW INDEXES FROM t`.
- **끄기**: `hoodie.metadata.enable=false` 로 만들면 `.hoodie/metadata` 가 없고 `hoodie.table.metadata.partitions` 키 자체가 없다. 읽기는 listing. 나중에 켠 쓰기가 bootstrap 한다.
- **읽는 파일 수 보기**: 실행 뒤 `executedPlan().collectLeaves()` 의 `Scan HudiFileGroup` 노드 메트릭 `numFiles`. 파티션 프루닝(`part='p1'`) 은 메타데이터와 무관하게 되고, `id < 10` 같은 컬럼 필터는 column_stats 로 파일 하나만 읽는다. `hoodie.enable.data.skipping=false` 로 읽으면 전부 읽는다.
- **보조 인덱스 (secondary index)**: record index 가 있는 테이블에서 `CREATE INDEX idx ON t (col)` — 타입을 쓰지 않는다. 컬럼이 레코드 키면 record_index, 아니면 secondary_index 로 유추된다. `name = 'n3'` 등호 필터가 파일 하나로 줄어든다.
- **expression index**: `CREATE INDEX idx ON t USING column_stats(ts) OPTIONS(expr='from_unixtime', format='yyyy-MM-dd')`, `USING bloom_filters(name)`. 컬럼만 주는 `column_stats(name)` 은 거부된다(기본 column_stats 는 datasource 설정으로).
- **lock provider**: CREATE/DROP INDEX 는 비동기 인덱싱 경로라 `hoodie.write.lock.provider` 가 없으면 `Failed to create write client` 로 실패한다. 단일 writer 면 `org.apache.hudi.client.transaction.lock.InProcessLockProvider` 를 세션에 두면 된다.

## 헷갈렸던 점 / 함정
- bulk_insert 는 입력 DataFrame 파티션마다 parquet 을 만든다 (`local[2]` 라 배치당 2개). 파일 수를 세는 테스트는 `coalesce(1)` 로 맞췄다. `hoodie.bulkinsert.shuffle.parallelism=1` 은 효과가 없었다.
- `spark.conf.set` 으로 둔 Hudi 설정은 세션 전체에 남는다. 테스트에서는 `finally: spark.conf.unset`.
- `DROP INDEX` 도 lock provider 가 필요하다. CREATE 뒤에 unset 하면 DROP 에서 다시 실패한다.

## 오해 → 실제
- **오해**: `CREATE INDEX idx ON t USING secondary_index(name)` 으로 보조 인덱스를 만든다.
  **실제**: `secondary_index is not supported`. 타입 없이 `CREATE INDEX idx ON t (name)` 이다. `USING` 뒤에 올 수 있는 건 column_stats / bloom_filters(expression index) 뿐. (`test_secondary_index_sql`)
- **오해**: 인덱스 생성은 단일 writer 에서 설정 없이 된다.
  **실제**: 비동기 인덱싱 코드 경로라 lock provider 가 필수. 메시지가 친절하게 InProcessLockProvider 를 알려준다. (`test_secondary_index_sql`, `test_expression_index_needs_lock_provider`)
- **오해**: 메타데이터를 끈 테이블은 `hoodie.table.metadata.partitions` 가 빈 문자열이다.
  **실제**: 키 자체가 없다. (`test_metadata_disabled_table_has_no_metadata_dir`)

## 스스로 답해볼 질문
- column_stats 는 어떤 컬럼까지 모으나? (`index.json` 의 sourceFields: 메타 컬럼 3개 + 데이터 컬럼 전부)
- 메타데이터 테이블(MOR) 의 compaction/clean 은 누가 돌리나? (10장)

## 대응 테스트
- [tests/test_05_metadata_table.py](../tests/test_05_metadata_table.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/metadata/ , https://hudi.apache.org/docs/metadata_indexing/ , https://hudi.apache.org/docs/sql_ddl/#create-index , https://hudi.apache.org/docs/configurations/#Metadata-Configs
