# 06. 파티셔닝과 키 생성기

**한 줄 요약**: 키 생성기(KeyGenerator) 가 레코드에서 "레코드 키" 와 "파티션 경로" 두 문자열을 만든다. 파티션 경로가 디렉터리 이름이 되고, Hudi 리더는 파티션 컬럼 값을 parquet 이 아니라 **경로에서 복원** 한다. 그래서 변환된 경로(timestamp, hive style, urlencode, null) 를 쓰면 읽히는 값/타입이 원본과 달라질 수 있다.

## 핵심 개념
- **키 생성기 타입 (`hoodie.table.keygenerator.type`)**: 레코드 키 1개 + 파티션 1개면 `SIMPLE`, 둘 중 하나라도 여러 필드면 `COMPLEX`, 파티션 없음은 `NON_PARTITION`, `TimestampBasedKeyGenerator` 는 `TIMESTAMP`. 테이블 속성으로 굳는다.
- **복합 레코드 키**: `recordkey.field=id,name` → `_hoodie_record_key = "id:1,name:a"` (필드 이름 포함).
- **복합 파티션**: `partitionpath.field=part,region` → `p1/east` 중첩 디렉터리, `.hoodie_partition_metadata` 의 `partitionDepth=2`. `_hoodie_partition_path` 는 `p1/east`.
- **hive style**: `hoodie.datasource.write.hive_style_partitioning=true` → `part=p1/region=east`. 메타 컬럼도 그 형태. 테이블 속성으로 남는다. 읽으면 컬럼 값은 `p1`, `east` 로 복원된다.
- **값에 `/`**: 기본은 그냥 디렉터리가 깊어진다(`2024/01` → `2024/01/`). `partitionpath.urlencode=true` 면 `2024%2F01` 한 디렉터리. 읽을 때는 디코딩되어 `2024/01`.
- **TimestampBasedKeyGenerator**: epoch/문자열 컬럼을 `yyyy-MM-dd` 등으로 바꿔 파티션 경로를 만든다 (`hoodie.keygen.timebased.timestamp.type`, `output.dateformat`, `timezone`). 파티션 필터는 `_hoodie_partition_path` 로 건다.
- **파티션 없음**: parquet 이 base path 바로 아래, `_hoodie_partition_path=""`, `hoodie.table.partition.fields=""`(키는 있음). 메타데이터 테이블에 `partition_stats` 파티션이 생기지 않는다.
- **null / 빈 문자열 파티션 값**: 디렉터리 `__HIVE_DEFAULT_PARTITION__`. 읽으면 둘 다 null.
- **`hoodie.datasource.write.drop.partition.columns=true`**: parquet 에서 파티션 컬럼을 빼고 경로에서만 복원한다(저장 공간 절약, 다른 엔진 호환성은 떨어진다).

## 헷갈렸던 점 / 함정
- 파티션 컬럼 값은 경로에서 온다. 그래서 (1) `""` 로 쓴 값이 null 로 읽히고, (2) TimestampBasedKeyGenerator 의 `ts` 가 string 으로 읽힌다. parquet 안에는 원래 값/타입이 그대로 있다 (`pq.read_table` 로 확인).
- hive style 여부는 테이블 속성이라 나중에 바꿀 수 없다. 처음 만들 때 정해야 한다.

## 오해 → 실제
- **오해**: TimestampBasedKeyGenerator 를 써도 `ts` 컬럼은 long 으로 읽힌다.
  **실제**: `string` 타입 `'1705276800000'` 으로 읽힌다. parquet 안은 int64. (`test_timestamp_based_key_generator`)
- **오해**: 파티션 없는 테이블은 `hoodie.table.partition.fields` 키가 없다.
  **실제**: 키가 있고 값이 빈 문자열이다. (`test_non_partitioned_table`)
- **오해**: null 파티션 값은 `default` 디렉터리로 가고, 빈 문자열은 빈 문자열로 읽힌다.
  **실제**: 둘 다 `__HIVE_DEFAULT_PARTITION__` 디렉터리이고 읽으면 둘 다 null. parquet 안에는 `""` 가 남아 있다. (`test_null_partition_value_goes_to_default_dir`)

## 스스로 답해볼 질문
- 파티션 컬럼을 경로에서 복원한다면, 다른 엔진(hudi-rs, DuckDB) 은 어떻게 읽나? (12장)
- 시간 파티션을 `yyyy-MM-dd` 로 자르면 파티션 수와 작은 파일은 어떻게 되나? (10장 clustering)

## 대응 테스트
- [tests/test_06_partition_keygen.py](../tests/test_06_partition_keygen.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/key_generation/ , https://hudi.apache.org/docs/configurations/#KEY_GENERATOR_CLASS_NAME , https://hudi.apache.org/docs/configurations/#Key-Generator-Options
