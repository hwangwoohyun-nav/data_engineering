# 08. httpfs 와 객체 저장소

**한 줄 요약**: `httpfs` 확장은 HTTP/S3 위의 파일을 **Range 요청** 으로 읽는다. parquet 하나를 읽는 순서는 `HEAD`(크기) → 파일 끝 Range(footer) → **필요한 열의 chunk 만** row group 마다 Range 하나. 2.0 의 외부 파일 캐시는 읽은 범위를 기억하고 두 번째부터는 `HEAD`(ETag 검증) 한 번으로 끝낸다. S3 는 `CREATE SECRET` 으로만 인증하고(URL 파라미터 키는 2.0 에서 꺼짐), `COPY TO s3://`·glob·hive 파티션이 로컬 파일과 똑같이 동작한다. 전부 로컬 HTTP 서버(Range/ETag 지원 핸들러) 와 moto S3 서버로 재현한다.

## 핵심 개념

### 원격 parquet 을 읽는 순서 (`test_http_reads_footer_then_only_needed_column_chunks`)
| 쿼리 (41 MB, 10 row group) | 요청 |
|---|---|
| `sum(i)` | `HEAD` + footer Range(파일 끝 ~69 KB, 가끔 2 번) + **i 열 chunk 10 개**(각 ≈405 KB) |
| `where i between …` (row group 1 개) | `HEAD` + footer + chunk **1 개** |
| `where s like 'ab%'` | md5 열 chunk 10 개, 각 수 MB |

- 요청 수 = 1 + footer + (읽는 열 × 통과한 row group). 05장의 `bytes_scanned` 가 네트워크 요청으로 그대로 바뀐 것. 열을 적게 고르고 정렬된 열로 거르는 습관이 원격에서 수십 배 차이가 된다.

### 외부 파일 캐시 (`test_external_file_cache_revalidates_with_head`)
- `enable_external_file_cache`(기본 true, 2.0 은 async I/O 와 함께 기본): 받은 범위를 buffer manager 에 둔다. 같은 파일을 다시 읽으면 **`HEAD` 한 번** 으로 ETag/크기가 같은지 보고 끝. `duckdb_external_file_cache()` 에 11 개 항목(footer + chunk 10) ≈ 4.1 MB, `loaded=true`. 끄면 처음과 같은 요청 수.
- 서버가 **ETag 나 Last-Modified 를 안정적으로 주지 않으면 캐시가 안 먹는다**(처음 만든 핸들러가 Range 응답마다 현재 시각을 Last-Modified 로 보내자 매번 다시 받았다). S3(moto) 는 ETag 를 주므로 바로 캐시된다. 덮어쓰면(PUT) ETag 가 달라져 다음 읽기에 다시 받는다.
- 블록 크기 설정: `external_file_cache_remote_min/max_block_size`(4 KB~2 MB), `external_file_cache_spill`.

### HTTP 로깅 (`test_http_logging`)
- 1.x 의 `enable_http_logging` 설정은 없어졌다(`unrecognized configuration parameter`). 2.0 은 `CALL enable_logging('HTTP')` → `duckdb_logs()`(type HTTP) 와 **`duckdb_logs_parsed('HTTP')`** 의 `request{type,url,headers}`/`response{status,headers}` struct. `response.status` 는 `OK_200`/`PartialContent_206`. `CALL truncate_duckdb_logs()`, `CALL disable_logging()`.
- 관련 설정: `async_threads`(기본 스레드 × 4 = 192), `http_retries 3`, `http_keep_alive`, `httpfs_client_implementation default`(1.5 부터 curl 기반), `http_client_pool_capacity`.

### S3 (`test_s3_needs_secret_and_url_parameters_are_disabled`, `test_s3_copy_glob_partition_and_range_reads`)
- secret 없이 → `HTTP 403`. `s3://b/k?s3_access_key_id=…` URL 파라미터도 2.0 에선 무시돼 403 (`s3_enable_deprecated_url_parameters` 로만 되살림).
- `CREATE SECRET s3m (TYPE s3, KEY_ID, SECRET, REGION, ENDPOINT '127.0.0.1:port', URL_STYLE 'path', USE_SSL false)` — S3 호환(moto/MinIO/RustFS) 은 path style + 비 SSL 이 핵심. `duckdb_secrets()`(provider config, persistent false, scope `s3://,s3n://,s3a://`), `which_secret('s3://…', 's3')`. 인증 뒤 없는 객체는 `HTTP 404`.
- `COPY ... TO 's3://learn/data/p.parquet'`(멀티파트 업로드), `PARTITION_BY` 로 `part/k=c0/data_0.parquet`, `glob('s3://learn/part/**')`, `read_parquet('s3://…/**/*.parquet') where k='c1'`(05장과 같은 파일 프루닝).
- S3 에서 필터 읽기 = `HEAD`, footer `GET`, chunk `GET` 세 번. 두 번째 읽기는 `HEAD` 뿐.

## 헷갈렸던 점 / 함정
- 로컬 테스트 서버로 캐시를 보려면 Range 응답에도 **일정한 ETag** 를 넣어야 한다. 요청마다 바뀌는 헤더는 "파일이 바뀌었다" 로 읽힌다.
- footer Range 가 1 번일 때도 2 번일 때도 있다(스레드가 동시에 footer 를 요청). 요청 수 단정은 범위로.
- `current_setting('s3_enable_deprecated_url_parameters')` 는 설정 전엔 NULL 이다.
- moto 서버는 `python -m moto.server -p <port>` 로 띄우고 boto3 로 버킷을 만든다. DuckDB 쪽 키는 아무 값이나 된다(moto 는 검증 안 함) 지만 secret 자체는 있어야 한다.

## 오해 → 실제
- **오해**: 외부 파일 캐시는 URL 만 같으면 쓴다.
  **실제**: 매번 `HEAD` 로 ETag/크기를 확인하고, 서버가 그 정보를 안정적으로 안 주면 캐시를 버린다 (`test_external_file_cache_revalidates_with_head`).
- **오해**: `select sum(i)` 는 footer 1 번 + chunk 10 번, 정확히 11 GET 이다.
  **실제**: 11~13 사이에서 흔들린다 (`test_http_reads_footer_then_only_needed_column_chunks`).
- **오해**: 덮어쓰기 전에 DuckDB 가 `HEAD` 로 존재 여부를 본다.
  **실제**: `PUT` 만 보낸다(작은 파일은 멀티파트 없이 한 번). 다음 읽기의 `HEAD` 가 새 ETag 를 보고 `GET` 한다 (`test_s3_copy_glob_partition_and_range_reads`).

## 대응 테스트
- [tests/test_08_httpfs_s3.py](../tests/test_08_httpfs_s3.py)

## 참고
- httpfs 확장: https://duckdb.org/docs/stable/core_extensions/httpfs/overview , HTTP(S): https://duckdb.org/docs/stable/core_extensions/httpfs/https , S3: https://duckdb.org/docs/stable/core_extensions/httpfs/s3api
- secret 관리: https://duckdb.org/docs/stable/configuration/secrets_manager
- 외부 파일 캐시/원격 I/O 튜닝: https://duckdb.org/docs/stable/guides/performance/io , 2.0 async I/O: https://duckdb.org/2026/10/21/announcing-duckdb-200.html
- 로깅: https://duckdb.org/docs/stable/operations_manual/logging/overview
- moto 서버 모드: https://docs.getmoto.org/en/latest/docs/server_mode.html
