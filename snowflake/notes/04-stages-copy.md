# 04. 스테이지와 COPY INTO

**한 줄 요약**: 대량 적재는 `INSERT` 가 아니라 **파일을 스테이지에 올리고(PUT) `COPY INTO` 로 읽는** 것이다. `PUT` 은 커넥터가 로컬에서 gzip 해 올리고, `COPY INTO` 는 파일 단위 결과를 돌려주며 **읽은 파일을 기억해** 같은 파일을 다시 읽지 않는다(`FORCE` 로 무시). `write_pandas` 도 내부적으로 임시 스테이지 + parquet 업로드 + `COPY INTO` 다.

## 핵심 개념
- **내부 스테이지 세 종류**: named(`CREATE STAGE st` → `@st`), table(`@%t`, 테이블마다 자동 존재, `SHOW STAGES` 에 안 나옴), user(`@~`, 사용자마다). 외부 스테이지는 S3/GCS/Azure 를 가리킨다. 경로는 `@st/sub/dir/` 처럼 접두어로 나눈다.
- **PUT**: `PUT file:///path @st [AUTO_COMPRESS=TRUE] [OVERWRITE=FALSE]`. 결과 행 = (source, target, source_size, target_size, source_compression, target_compression, status, message). 기본 `AUTO_COMPRESS=TRUE` 라 `.gz` 가 붙어 올라간다 (16바이트 CSV 가 44바이트 — 아주 작은 파일은 커진다). parquet 은 이미 압축 포맷이라 그대로 올라간다. `LIST @st` 로 이름/크기/md5/시각.
- **COPY INTO <table>**: 파일마다 한 행 (file, status, rows_parsed, rows_loaded, error_limit, errors_seen, first_error, ...). 포맷은 인라인 `FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1 ...)` 또는 스키마 객체 `CREATE FILE FORMAT csv_hdr ...` 를 `FILE_FORMAT=(FORMAT_NAME='csv_hdr')` 로.
  - **로드 이력**: 같은 테이블에 같은 파일(이름+내용 기준, 64일)을 다시 COPY 하면 `0 files processed`. 그래서 재실행이 멱등이다. `FORCE=TRUE` 는 이력을 무시해 중복을 만든다. 이력은 `information_schema.load_history` 에서 본다.
  - **원자성**: `ON_ERROR` 기본 `ABORT_STATEMENT`. 파일 안의 한 행이 깨지면 문장 전체가 실패하고 좋은 행도 안 들어간다. `CONTINUE`/`SKIP_FILE`/`SKIP_FILE_<n>` 으로 바꾼다 (fakesnow 미구현이라 테스트는 기본값만).
  - **JSON**: NDJSON 한 줄이 한 행, `VARIANT` 열 하나로 들어간다. 그 뒤 `v:id::int` 로 꺼낸다 (05장). 열로 펼쳐 넣으려면 `MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE` (parquet 에서 확인) 또는 변환 로드.
  - **변환 로드**: `COPY INTO t FROM (SELECT $1:id + 100, UPPER($1:name) FROM @st/pq/)`. 스테이지 파일의 한 행이 `$1`(parquet/JSON 은 VARIANT, CSV 는 `$1,$2,...` 열) 로 보인다.
- **write_pandas(conn, df, "TABLE")** 가 보내는 것 (테스트가 커서를 감싸 기록): ① `CREATE TEMP STAGE identifier(?) FILE_FORMAT=(TYPE=PARQUET COMPRESSION=gzip)` ② 청크를 parquet 로 써서 업로드 (4.x 커넥터는 `PUT` 문장이 아니라 `cursor._upload()` API, `source_compression=auto_detect`) ③ `COPY INTO identifier(?) ("ID","NAME") FROM (SELECT $1:"ID",$1:"NAME" FROM @"SNOWPARK_TEMP_STAGE_...") FILE_FORMAT=(TYPE=PARQUET ...) PURGE=TRUE ON_ERROR=?`. 열 이름을 따옴표로 묶으므로 (`quote_identifiers=True` 기본) DataFrame 열 이름의 대소문자가 그대로 Snowflake 식별자가 된다 — 소문자 열이면 테이블도 소문자 따옴표 열이어야 한다. `auto_create_table=True` 면 `INFER_SCHEMA` 로 DDL 을 만든다.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_04_stages_copy.py -v
printf 'id,name\n1,x\n' > /tmp/a.csv
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.server() as kw:
    cur = snowflake.connector.connect(**kw, database='D', schema='S').cursor()
    cur.execute('create stage st'); cur.execute('create table t (id int, name varchar)')
    print(cur.execute('put file:///tmp/a.csv @st').fetchall())
    print(cur.execute('list @st').fetchall())
    print(cur.execute('copy into t from @st file_format=(type=csv skip_header=1)').fetchall())
    print(cur.execute('copy into t from @st file_format=(type=csv skip_header=1)').fetchall())"
```

## 헷갈렸던 점 / 함정
- COPY 의 멱등성은 **파일 이름+내용(etag/md5)** 기준이다. 같은 이름으로 내용을 바꿔 올리면 다시 읽는다. 반대로 이름만 바꿔 같은 파일을 올리면 또 읽는다.
- `PUT` 은 커넥터가 처리하는 **클라이언트 명령** 이다. Snowflake 웹 UI 워크시트에서는 못 쓰고, 커넥터/CLI(`snow stage copy`) 로만 된다.
- 변환 로드 `COPY INTO t FROM (SELECT ...)` 는 `MATCH_BY_COLUMN_NAME` 과 같이 못 쓰고 `$1:col` 로 직접 매핑한다.
- `write_pandas` 는 컬럼 이름을 따옴표로 묶는다. pandas 열이 `id` 면 Snowflake 는 `"id"` 를 찾는다. 대문자로 바꾸거나 `quote_identifiers=False`.
- fakesnow 기준 차이: `PUT` 중복 업로드가 `SKIPPED` 가 아니라 늘 `UPLOADED`, `@~` 유저 스테이지·`ON_ERROR`·`PATTERN`·`FILES`·`REMOVE`·`GET`·스테이지 직접 조회(`SELECT $1 FROM @st`)·언로드(`COPY INTO @st FROM t`)·`write_pandas` 서버 모드 미지원. JSON 배열 파일을 `STRIP_OUTER_ARRAY` 없이도 행으로 펼친다 (Snowflake 는 한 행).

## 오해 → 실제 (테스트로 확인)
- **오해**: `write_pandas` 는 `PUT file://... @stage` 문장을 보낸다.
  **실제**: 4.8 커넥터는 `cursor._upload(local_file_name, stage_location, options)` 라는 내부 업로드 API 를 부른다 (PUT 과 같은 일을 하지만 SQL 문장으로 보이지 않는다). `CREATE TEMP STAGE` → 업로드 → `COPY INTO ... PURGE=TRUE` 순서는 맞았다. (`test_write_pandas_is_put_plus_copy`)
- **오해**: gzip 압축이니 스테이지의 파일은 원본보다 작다.
  **실제**: 16바이트 CSV 는 44바이트가 됐다. gzip 헤더 오버헤드. 수 KB 이상이어야 줄어든다. (`test_put_gzips_by_default_and_list_shows_the_staged_name`)
- 맞은 예측: 기본 `AUTO_COMPRESS=TRUE` 로 `.gz`, 두 번째 COPY 는 `0 files processed`, `FORCE=TRUE` 면 중복, `@%t` 는 CREATE 없이 존재, JSON 은 VARIANT 한 열, 기본 `ON_ERROR` 는 문장 전체 실패.

## 스스로 답해볼 질문
1. 매일 새 CSV 가 S3 에 떨어진다. `COPY INTO` 를 cron 으로 매시간 돌리면 중복이 생기나? 어떤 경우에 생기나?
2. 1억 행 DataFrame 을 `write_pandas` 로 넣을 때 `chunk_size` 와 `parallel` 은 무엇을 바꾸나?
3. 잘못된 행 몇 개 때문에 1GB 파일 전체가 거부됐다. `ON_ERROR` 와 `VALIDATION_MODE` 중 무엇을 언제 쓰나?

## 대응 테스트
- [tests/test_04_stages_copy.py](../tests/test_04_stages_copy.py)

## 참고
- 스테이지 종류: https://docs.snowflake.com/en/user-guide/data-load-local-file-system-create-stage
- `PUT`: https://docs.snowflake.com/en/sql-reference/sql/put
- `COPY INTO <table>` (ON_ERROR, FORCE, MATCH_BY_COLUMN_NAME, 변환): https://docs.snowflake.com/en/sql-reference/sql/copy-into-table
- 로드 메타데이터(64일 이력): https://docs.snowflake.com/en/user-guide/data-load-considerations-load#load-metadata
- `CREATE FILE FORMAT`: https://docs.snowflake.com/en/sql-reference/sql/create-file-format
- `write_pandas`: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#write_pandas
