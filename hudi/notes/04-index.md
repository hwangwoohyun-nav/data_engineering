# 04. 인덱스

**한 줄 요약**: 인덱스는 "레코드 키 → 파일 그룹" 을 찾는 장치라 upsert/delete 가 어느 파일을 다시 쓸지 정한다. 비글로벌 인덱스는 파티션 안에서만 키가 유일하고, 글로벌 인덱스(GLOBAL_SIMPLE/GLOBAL_BLOOM/RECORD_INDEX) 는 테이블 전체에서 유일하다. 인덱스 타입은 테이블 속성이 아니라 쓰기 설정이라 쓰기마다 달라질 수 있고, 그래서 사고도 난다.

## 핵심 개념
- **왜 필요한가**: Hudi 는 키 단위 갱신을 위해 "이 키가 이미 어느 파일 그룹에 있나" 를 알아야 한다. insert/bulk_insert 가 인덱스를 건너뛰는 것(02장) 과 대비.
- **타입 (`hoodie.index.type`)**
  - `SIMPLE`(Spark 기본): 기존 파일의 키 컬럼을 읽어 조인. `BLOOM`: parquet footer 의 bloom filter + 키 범위(01장에서 본 400KB 의 정체) 로 후보 파일을 줄인다.
  - `GLOBAL_SIMPLE` / `GLOBAL_BLOOM`: 파티션을 넘어 키를 찾는다. 같은 키를 다른 파티션으로 쓰면 기본(`hoodie.simple.index.update.partition.path=true`) 은 옛 파티션에서 지우고 새 파티션으로 옮긴다(옛 파티션 파일도 다시 쓴다). false 면 값만 갱신하고 옛 파티션에 머문다.
  - `RECORD_INDEX`: 메타데이터 테이블의 `record_index` 파티션(키 → 위치 해시맵) 을 쓴다. `hoodie.metadata.record.index.enable=true` 필요. 글로벌이다.
  - `BUCKET`: 키 해시 % 버킷 수로 파일 그룹을 고정한다(조회 비용 0). fileId 가 `00000000-`, `00000001-` … 버킷 번호로 시작. `hoodie.bucket.index.num.buckets`, `hoodie.bucket.index.hash.field`.
- **인덱스는 쓰기 설정**: `hoodie.properties` 에 `hoodie.index.type` 도 버킷 수도 남지 않는다. 같은 테이블에 BLOOM → SIMPLE 을 번갈아 써도 된다 (둘 다 파일을 보고 찾으므로 결과는 같다).
- **MOR 과 인덱스**: RECORD_INDEX 라도 Spark 의 신규 키는 parquet(base) 으로 간다. 로그로 가는 것은 갱신뿐.

## 헷갈렸던 점 / 함정
- 비글로벌 인덱스에서 파티션 컬럼 값이 바뀌면 같은 키가 두 파티션에 2행 생긴다. "키 유일" 은 파티션 안에서의 얘기다.
- RECORD_INDEX 는 쓰기마다 `hoodie.metadata.record.index.enable=true` 를 줘야 한다. 안 주면 그 쓰기가 인덱스를 지운다(아래).
- BUCKET 의 버킷 수를 바꾸는 것을 Hudi 가 막지 않는다. 같은 키가 다른 버킷으로 가 중복이 생길 수 있는데 예외 없이 지나간다.

## 오해 → 실제
- **오해**: RECORD_INDEX 는 글로벌이니 GLOBAL_SIMPLE 처럼 레코드를 새 파티션으로 옮긴다.
  **실제**: `hoodie.record.index.update.partition.path` 기본값이 false 라 옛 파티션에 머문 채 값만 바뀐다. true 로 주면 옮긴다. 인덱스마다 기본값이 다르다. (`test_record_index_lives_in_metadata_table_and_is_global`)
- **오해**: record index 가 있는 테이블에 다른 인덱스 타입으로 써도 메타데이터의 `record_index` 파티션은 남는다.
  **실제**: enable 플래그 없는 쓰기가 `record_index` 파티션을 삭제하고 `hoodie.table.metadata.partitions` 에서도 뺀다. 플래그를 다시 주면 다음 쓰기에서 다시 만든다. (`test_record_index_lives_in_metadata_table_and_is_global`)
- **오해**: BUCKET 인덱스의 버킷 수를 바꿔 쓰면 예외.
  **실제**: 그냥 써진다. 새 해시로 계산된 `00000004-` 파일 그룹이 생겨 레이아웃이 섞인다. (`test_bucket_index_fixed_file_groups`)

## 스스로 답해볼 질문
- 메타데이터 테이블이 꺼져 있으면 RECORD_INDEX 는? (05장)
- 파티션 1,000 개 × 작은 파일에서 SIMPLE 과 BLOOM 중 무엇이 유리한가?

## 대응 테스트
- [tests/test_04_index.py](../tests/test_04_index.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/indexes/ , https://hudi.apache.org/docs/record_index/ , https://hudi.apache.org/docs/configurations/#Index-Configs
