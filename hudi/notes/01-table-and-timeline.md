# 01. 테이블 구조와 타임라인

**한 줄 요약**: Hudi 테이블은 `base_path/<파티션>/<fileId>_<writeToken>_<instant>.parquet` 데이터 파일과 `.hoodie/` 메타데이터(테이블 속성 + 타임라인) 로 이루어진다. 쓰기 한 번(커밋)은 타임라인에 `requested → inflight → 완료` 세 파일을 남기고, 레코드마다 `_hoodie_*` 메타 컬럼이 parquet 안에 물리적으로 저장된다.

## 핵심 개념
- **base path 레이아웃**: `.hoodie/`(메타데이터) + 파티션 디렉터리(`p1/`, `p2/`; 기본은 hive style 이 아니라 값 그대로). 파티션 디렉터리마다 `.hoodie_partition_metadata`(commitTime, partitionDepth) 가 있다.
- **`.hoodie/hoodie.properties`**: 테이블의 불변 설정. `hoodie.table.type`(COPY_ON_WRITE/MERGE_ON_READ), `recordkey.fields`, `ordering.fields`(= precombine 필드의 1.x 이름), `partition.fields`, `hoodie.table.version=9`(Hudi 1.2), `timeline.layout.version=2`.
- **타임라인 (`.hoodie/timeline/`)**: instant 는 `yyyyMMddHHmmssSSS` 17자리. 커밋 하나가 `<instant>.commit.requested`, `<instant>.inflight`, `<instant>_<완료시각>.commit` 세 파일. 1.x 부터 완료 파일 이름에 완료 시각이 붙는다 (`show_commits` 의 `state_transition_time`).
- **파일 그룹 / 파일 슬라이스**: 파일 이름 `<fileId>_<writeToken>_<instant>.parquet`. 같은 `fileId` 가 파일 그룹이고, 커밋마다 새로 쓰인 파일이 그 그룹의 새 파일 슬라이스다. COW upsert 는 옛 슬라이스를 지우지 않고(cleaner 몫, 10장) 새 슬라이스를 만들며, 리더는 그룹마다 최신 슬라이스만 읽는다.
- **메타 컬럼 5개** (항상 맨 앞): `_hoodie_commit_time`, `_hoodie_commit_seqno`, `_hoodie_record_key`(문자열), `_hoodie_partition_path`, `_hoodie_file_name`. parquet 에 실제 컬럼으로 들어 있어 `spark.read.parquet` 로도 보인다.
- **쓰기 필수 옵션**: `hoodie.table.name` 만 진짜 필수. `recordkey.field` / `precombine.field` / `partitionpath.field` 는 1.x 에서 생략 가능(키 없는 테이블, 파티션 없는 테이블).
- **`mode("overwrite")`** 는 테이블을 통째로 새로 만든다: 타임라인이 초기화되고 옛 파티션 디렉터리도 사라진다. `mode("append")` 가 기본 upsert 경로다 (02장).
- **커밋 메타데이터 보기**: `CALL show_commits(table => '...')`, `CALL show_commit_files(table => ..., instant_time => ...)`. 둘 다 카탈로그에 등록된 테이블 이름이 필요하다 (`CREATE TABLE x USING hudi LOCATION '...'` 로 등록하면 된다).

## 헷갈렸던 점 / 함정
- Spark 4.1 배포본에는 `parquet-variant` jar 가 없어서 Hudi 번들(parquet-avro 1.16) 의 인덱스 조회가 `NoClassDefFoundError: org/apache/parquet/variant/VariantConverters` 로 죽는다. 첫 쓰기(insert) 는 되고 두 번째 쓰기(upsert, 기존 파일을 읽어야 함) 에서 터져서 원인 찾기가 어렵다. `conftest.py` 가 `org.apache.parquet:parquet-variant:1.16.0` 을 함께 받는다. 또 pyspark 4.1.2+ 의 Jackson 2.21 은 번들의 Jackson Scala 모듈 2.20 과 충돌하므로(09장) pyspark 는 4.1.1 로 고정한다.
- 행 1개짜리 parquet 이 400KB 가 넘는다. footer 에 bloom filter(`org.apache.hudi.bloomfilter`) 와 키 범위(`hoodie_min/max_record_key`) 를 넣기 때문이다. 작은 테스트 테이블에서 "파일 크기" 로 뭔가를 판단하면 안 된다.
- `_hoodie_record_key` 는 int 키여도 문자열 `"1"` 이다.
- 두 번째 `overwrite` 에서 드물게 `Failed to rename ...commit.<uuid> to ...commit` 이 났다 (7회 중 1회). 재발하면 추적한다.

## 오해 → 실제
- **오해**: 완료 커밋 파일(`*.commit`)은 JSON 이라 열어 보면 쓴 파일 목록이 보인다.
  **실제**: 1.x(timeline layout 2) 는 Avro 컨테이너(`Obj\x01` 매직) 다. 사람이 보려면 `show_commits` 프로시저. (`test_commit_metadata_is_avro_not_json`)
- **오해**: `CALL show_commits(path => '...')` 로 경로만 주고 볼 수 있다.
  **실제**: `Argument: table is required`. 카탈로그 테이블로 등록해야 한다. (`test_commit_metadata_is_avro_not_json`)
- **오해**: COW 는 파일 전체를 다시 쓰니, 안 바뀐 행도 새 커밋의 `_hoodie_commit_time` 을 갖는다.
  **실제**: 안 바뀐 행은 원래 커밋 시각과 seqno 를 그대로 복사해 온다. `_hoodie_file_name` 만 새 파일을 가리킨다. 즉 `_hoodie_commit_time` 은 "그 레코드가 마지막으로 바뀐 커밋" 이다. (`test_upsert_makes_new_file_slice_in_same_file_group`)

## 스스로 답해볼 질문
- 커밋이 inflight 에서 멈춘 채 프로세스가 죽으면 다음 쓰기는 어떻게 하나? (12장 rollback)
- 옛 파일 슬라이스는 누가 언제 지우나? (10장 cleaning)

## 대응 테스트
- [tests/test_01_table_and_timeline.py](../tests/test_01_table_and_timeline.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/overview/ (타임라인/파일 레이아웃), https://hudi.apache.org/docs/timeline/ , https://hudi.apache.org/docs/storage_layouts/ , https://hudi.apache.org/docs/procedures/ (show_commits)
- 설정: https://hudi.apache.org/docs/configurations/ (`hoodie.table.name`, `hoodie.datasource.write.*`)
