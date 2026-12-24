# 02. 쓰기 연산과 레코드 병합

**한 줄 요약**: `mode("append")` 의 기본 연산은 upsert(인덱스로 기존 레코드를 찾아 병합) 이고, insert/bulk_insert 는 인덱스를 보지 않아 같은 키가 여러 행이 될 수 있다. "누가 이기나" 는 테이블 속성 merge mode 가 정한다: 기본 EVENT_TIME_ORDERING(precombine/ordering 필드가 큰 쪽) 이라 늦게 도착한 옛 레코드는 새 값을 덮지 못한다.

## 핵심 개념
- **연산 (`hoodie.datasource.write.operation`)**
  - `upsert`(기본): 인덱스 조회 → 기존 파일 그룹의 레코드와 병합. 배치 안의 같은 키는 쓰기 전에 precombine 으로 하나로 합친다(`hoodie.combine.before.upsert=true`).
  - `insert`: 인덱스 조회 없음. 기존 키와 중복돼도 그냥 들어간다. 작은 파일 그룹이 있으면 거기에 끼워 넣는다(small file handling) → 같은 파일 안에 같은 키가 여러 행.
  - `bulk_insert`: 인덱스도, 작은 파일 병합도 없이 새 파일을 만든다. 초기 적재용. 메타 컬럼은 채워진다.
  - `delete`: 키(와 파티션 경로)만 보고 지운다. 나머지 컬럼 값은 무시. COW 는 해당 파일 그룹만 새 슬라이스로 다시 쓴다. 타임라인 액션은 그냥 `commit`.
  - `insert_overwrite`: 배치에 등장한 파티션만 통째로 교체. 액션은 `replacecommit`. 옛 파일은 디스크에 남는다(clean 전까지).
  - `insert_overwrite_table`: 전체 교체. 등장하지 않은 파티션 디렉터리와 파일도 남아 있지만 읽히지 않는다.
- **SaveMode.overwrite vs insert_overwrite_table**: 전자는 테이블을 지우고 새로 만들어 타임라인이 리셋된다(01장). 후자는 타임라인을 이어가므로 이력/증분 읽기가 살아 있다.
- **merge mode (`hoodie.record.merge.mode`, 테이블 속성)**
  - `EVENT_TIME_ORDERING`: ordering 필드(precombine) 가 큰 레코드가 이긴다. precombine 을 주면 기본.
  - `COMMIT_TIME_ORDERING`: 나중 커밋이 무조건 이긴다. precombine 이 없으면 기본.
  - 테이블을 만들 때 정해지고 이후 쓰기에서 바꾸면 `Config conflict` 예외.
  - 쓰기 옵션으로 줄 때의 키는 `hoodie.write.record.merge.mode` 다. 옛 방식(`hoodie.datasource.write.payload.class=OverwriteWithLatestAvroPayload`) 을 주면 COMMIT_TIME_ORDERING 으로 추론된다.

## 헷갈렸던 점 / 함정
- 옛 ts 의 upsert 는 "거부" 되는 게 아니라 커밋은 정상으로 남고 내용만 안 바뀐다. 타임라인만 보면 뭔가 쓴 것처럼 보인다.
- `insert` 로 생긴 중복 키는 이후 upsert 로도 정리되지 않는다 (아래 오해 참고). 중복을 없애려면 `insert_overwrite` 로 파티션을 다시 쓰거나 처음부터 upsert 를 써야 한다.
- `hoodie.datasource.write.insert.drop.duplicates=true` 같은 옵션도 있지만 이 장에서는 기본값만 확인했다.

## 오해 → 실제
- **오해**: `hoodie.record.merge.mode=COMMIT_TIME_ORDERING` 을 쓰기 옵션으로 주면 그렇게 만들어진다.
  **실제**: precombine 필드가 있으면 조용히 무시되고 EVENT_TIME_ORDERING 이 된다. 쓰기 옵션 키는 `hoodie.write.record.merge.mode`. (`test_commit_time_ordering_always_takes_latest_commit`)
- **오해**: insert 로 같은 키가 3행 들어간 뒤 upsert 하면 셋 다 새 값으로 바뀐다.
  **실제**: 파일 그룹 안에서 처음 만난 하나만 바뀌고 나머지 둘은 그대로 남는다. 결과는 3행(b, c, d). (`test_insert_skips_index_and_allows_duplicates`)

## 스스로 답해볼 질문
- MOR 테이블에서 delete 는 parquet 을 다시 쓰나? (03장)
- insert 가 "작은 파일 그룹에 끼워 넣는" 기준 크기는? (10장 clustering 과 `hoodie.parquet.small.file.limit`)

## 대응 테스트
- [tests/test_02_write_operations.py](../tests/test_02_write_operations.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/write_operations/ , https://hudi.apache.org/docs/record_merger/ (merge mode), https://hudi.apache.org/docs/configurations/#Write-Options
