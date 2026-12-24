# 04. 적재 2: FILES() 와 S3

**한 줄 요약**: `FILES("path" = "s3://...", "format" = "parquet", 자격 증명...)` 은 객체 저장소의 파일을 **테이블처럼** 돌려주는 테이블 함수다. 테이블을 만들지 않고 `SELECT` 로 바로 보고, `INSERT INTO ... SELECT FROM FILES()` 나 CTAS 로 적재하고, 반대로 `INSERT INTO FILES()` 로 쿼리 결과를 파일로 내린다. Broker Load 는 같은 일을 **비동기 잡** 으로 하는 옛 방식이다.

## 핵심 개념
- **조회**: parquet 은 파일 스키마를 그대로 쓴다 (`DESC FILES(...)`: int64→`bigint`, string→`varchar(1048576)`, double→`double`). CSV 는 열 이름이 `$1, $2, ...` 이고 타입은 샘플 행(`auto_detect_sample_rows`, 기본 500) 으로 추측한다(`auto_detect_types=false` 면 전부 varchar). `csv.skip_header=1` 로 헤더를 건너뛰지만 헤더가 열 이름이 되지는 않는다.
- **경로에서 열 뽑기**: `dt=2026-01-01/x.parquet` 같은 Hive 식 경로는 `columns_from_path = "dt"` 로 열이 된다 (문자열). `list_files_only = "true"` 면 데이터 대신 `PATH/SIZE/...` 목록을 돌려준다 (format 불필요).
- **적재**: `INSERT INTO t SELECT ... FROM FILES()` 가 가장 단순하고 `information_schema.loads` 에 `INSERT` 로 남는다. CTAS 는 파일 스키마로 테이블을 만들지만 **FLOAT/DOUBLE 은 DECIMAL(38,9)** 로 바꾸고 열 타입을 지정할 수 없다(열 이름/키/분산/속성만). 타입을 지키려면 `CREATE TABLE` + `INSERT SELECT`.
- **언로드**: `INSERT INTO FILES("path" = "s3://b/out/", "format" = "parquet", "compression" = "zstd", "single" = "true") SELECT ...`. `single=false`(기본) 면 512MB 단위로 쪼개고 `partition_by` 로 Hive 식 경로를 만든다. CSV 는 `uncompressed` 만.
- **Broker Load**: `LOAD LABEL db.lbl (DATA INFILE("s3://...") INTO TABLE t FORMAT AS "parquet") WITH BROKER (자격 증명)`. 문장은 바로 돌아오고 `SHOW LOAD ... WHERE LABEL = ...` 의 `State` 가 `PENDING → LOADING → FINISHED` 로 간다. 대용량·여러 파일·재시도가 필요할 때. 2.5 부터 브로커 프로세스는 없어도 `WITH BROKER` 키워드는 남긴다.
- **S3 호환 저장소 속성**: `aws.s3.endpoint`, `aws.s3.enable_path_style_access=true`, `aws.s3.enable_ssl=false`, `aws.s3.access_key/secret_key`, `aws.s3.region`. 엔드포인트는 **BE 가 보는 주소**(`http://rustfs:9000`, 컨테이너 네트워크) 라 호스트의 `127.0.0.1:19000` 과 다르다. 자격 증명이 틀리면 `Access storage error`.

## 헷갈렸던 점 / 함정
- CTAS 가 `double` 을 `decimal(38, 9)` 로 바꾸는 것. 집계 성능과 저장 크기가 달라진다. 명시적 CREATE 가 안전하다.
- 키 기본 규칙(00장) 이 CTAS 에도 적용돼 `DUPLICATE KEY(id, name)` 이 된다 (VARCHAR 에서 끊김).
- `FILES()` 를 쓰는 문장마다 자격 증명을 적어야 한다. 반복이 싫으면 외부 카탈로그(12장) 나 storage volume(14장) 에 한 번 넣는다.
- 파일이 하나도 안 잡히면 조회가 아니라 오류("No files were found matching the pattern"). 와일드카드 경로를 먼저 `list_files_only` 로 확인한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: CTAS 는 파일 스키마를 그대로 테이블 스키마로 쓴다 (`score double`).
  **실제**: `score decimal(38, 9)`. 열 타입은 CTAS 문법에 없어서 바꿀 수도 없다. (`test_insert_from_files_and_ctas`)
- **오해**: `CREATE TABLE ctas2 (score DOUBLE) AS SELECT ...` 처럼 열 정의를 줄 수 있다.
  **실제**: 문법 오류. 열 **이름** 만 줄 수 있고 개수도 SELECT 와 같아야 한다. (같은 테스트)

## 대응 테스트
- [tests/test_04_files_s3.py](../tests/test_04_files_s3.py) (RustFS 와 `.env` 가 없으면 skip)

## 참고
- FILES(): https://docs.starrocks.io/docs/sql-reference/sql-functions/table-functions/files/
- INSERT INTO FILES 언로드: https://docs.starrocks.io/docs/unloading/unload_using_insert_into_files/
- CTAS: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE_AS_SELECT/
- BROKER LOAD: https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/BROKER_LOAD/
