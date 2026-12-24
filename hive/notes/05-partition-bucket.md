# 05. 파티셔닝과 버킷팅

**한 줄 요약**: 파티션은 `k=v/` **디렉터리 + 메타스토어의 파티션 항목** 한 쌍이다. 값은 파일 안에 없고 디렉터리 이름에서 읽어 오며, 메타스토어가 모르는 디렉터리는 존재하지 않는 것과 같다 (`MSCK REPAIR`/`ADD PARTITION`). 버킷은 디렉터리 안의 **파일 번호**로, 해시(bucketing v2 = murmur3)로 행을 나눈다.

## 핵심 개념
- **파티션 열은 스키마의 일부지만 파일에 없다**. `PARTITIONED BY (dt STRING)` 테이블에 넣으면 `dt=2024-01-01/000000_0` 이 생기고 파일 내용은 `id\x01v` 뿐. `SELECT dt` 는 디렉터리 이름에서 채운다. `DESCRIBE FORMATTED` 의 `# Partition Information` 에 따로 나온다.
- **정적 vs 동적 파티션**: `PARTITION (dt = '…')` 는 값을 고정, `PARTITION (dt)` 는 SELECT 의 **마지막 열**에서 값을 가져온다 (이름이 아니라 위치). `hive.exec.dynamic.partition.mode` 는 Hive 4 기본이 `nonstrict`. `strict` 면 정적 파티션이 하나는 있어야 한다.
- **메타스토어가 모르면 안 보인다**: 디렉터리를 손으로 만들고 파일을 넣어도 쿼리에 안 나온다. `MSCK REPAIR TABLE t` 가 디렉터리를 훑어 등록하고, `ALTER TABLE t ADD PARTITION (dt='…')` 는 하나씩 등록(빈 디렉터리를 만든다). `DROP PARTITION (dt < '…')` 처럼 비교 연산자로 여러 개를 지울 수 있다. purge 되는 테이블(01장의 번역된 테이블)은 디렉터리도 지우고, 진짜 EXTERNAL 은 메타데이터만 지운다.
- **특수 값**: `/` 같은 글자는 URL 인코딩(`dt=a%2Fb c`, 공백은 그대로). NULL 은 `__HIVE_DEFAULT_PARTITION__` 디렉터리(`hive.exec.default.partition.name`)로 가고, **읽으면 NULL 이 아니라 그 문자열**이 온다. `WHERE dt IS NULL` 로는 못 찾고 `dt = '__HIVE_DEFAULT_PARTITION__'` 로 찾는다.
- **파티션 프루닝**: `EXPLAIN EXTENDED` 의 `Path -> Partition` 에 읽을 디렉터리가 나온다. `WHERE dt = …`/범위 비교는 물론 `substr(dt,1,4) = '2024'` 처럼 **결정적 함수를 씌운 조건도** 파티션 값에 미리 계산해 프루닝한다. 일반 열 조건만 있으면 전부 읽는다.
- **다단계 파티션** `PARTITIONED BY (y INT, m INT)` → `y=2024/m=1/`. 파티션 열에 타입이 있어 `m > 1` 같은 비교가 되고 `m = '12'` 도 변환돼 된다. `SHOW PARTITIONS t PARTITION (m = 1)` 로 일부만.
- **버킷** `CLUSTERED BY (id) INTO 4 BUCKETS`: INSERT 하면 버킷마다 파일 `000000_0` … `000003_0` (파일 이름 앞 숫자 = 버킷 번호). 두 번째 INSERT 는 데이터가 간 버킷에만 `_copy_1` 파일을 더한다. `bucketing_version=2`(Hive 3+) 는 murmur3 해시라 `id % 4` 가 아니다. `TABLESAMPLE (BUCKET 1 OUT OF 4 ON id)` 는 버킷 0 의 파일만 읽고, `1 OUT OF 2` 는 버킷 0,2 를 읽는다. `ON rand()` 면 전체를 읽어 무작위 표본.

## 헷갈렸던 점 / 함정
- 동적 파티션 열은 **위치**로 매칭된다. SELECT 열 순서를 바꾸면 엉뚱한 값이 파티션이 된다.
- NULL 파티션이 문자열로 읽히는 것은 집계/조인에서 조용히 틀린 결과를 만든다. 적재 전에 NULL 을 처리하는 편이 안전하다.
- 파티션 값은 메타스토어에는 원래 값(`a/b c`)으로, 디렉터리는 인코딩된 이름으로 저장된다. 디렉터리 이름으로 값을 추측하지 말고 `SHOW PARTITIONS` 를 본다.
- Spark 등 다른 엔진은 bucketing v2 의 해시를 모르므로 Hive 버킷을 그대로 못 쓴다 (12장).

## 오해 → 실제
- **오해**: NULL 파티션은 읽을 때 다시 NULL 이 된다.
  **실제**: `'__HIVE_DEFAULT_PARTITION__'` 문자열이다. `test_special_characters_and_null_in_partition_values`.
- **오해**: 파티션 열을 함수로 감싸면 프루닝이 안 된다.
  **실제**: 결정적 함수면 파티션 값에 적용해 프루닝한다. `test_partition_pruning_reads_only_matching_directories`.
- **오해**: 버킷 테이블은 INSERT 마다 모든 버킷 파일(빈 것 포함)을 만든다.
  **실제**: 데이터가 간 버킷에만 파일이 생긴다 (첫 INSERT 는 100행이라 4개 다 생겼을 뿐). `test_bucketed_table_writes_one_file_per_bucket`.
- **오해**: 버킷 번호 = `id % 버킷 수`.
  **실제**: bucketing v2 는 murmur3 해시. 버킷 1 에 2, 6, 7, 10… 이 들어 있다. `test_tablesample_bucket_reads_only_that_bucket`.
- (맞은 예측) 파티션 값은 파일에 없음, 손으로 만든 디렉터리는 MSCK 전엔 안 보임, `/` 는 URL 인코딩, 필터 있으면 경로 하나, TABLESAMPLE 은 파일 하나만.

## 대응 테스트
- [tests/test_05_partition_bucket.py](../tests/test_05_partition_bucket.py)

## 참고
- 파티션 DDL/MSCK: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-AlterPartition , https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-RecoverPartitions(MSCKREPAIRTABLE)
- 동적 파티션: https://cwiki.apache.org/confluence/display/Hive/DynamicPartitions
- 버킷/샘플링: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL+BucketedTables , https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Sampling
