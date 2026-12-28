# 01. 저장 구조: 페이지, 튜플, TOAST

한 줄 요약: 힙 테이블은 **8KB 페이지** 의 나열이고, 페이지 앞에서 라인 포인터(4B) 가, 뒤에서 튜플(헤더 23B → 정렬 24B + 데이터) 이 자라며 만난다. 행 하나의 크기는 열의 **정렬 패딩** 에 좌우되고, 2KB 를 넘는 값은 **TOAST**(압축 → 그래도 크면 별도 테이블에 2KB 청크로) 로 빠진다. 파일은 `base/<db oid>/<relfilenode>` 에 1GB 세그먼트(`.1`, `.2`…) 로 쪼개지고 `_fsm`/`_vm` 포크가 따로 붙는다.

## 핵심 개념

### 페이지 (pageinspect)
- `page_header(get_raw_page('t', 0))`: `pagesize 8192`, 레이아웃 `version 4`, `lower`(라인 포인터 끝 = 24 + 4×n), `upper`(튜플 시작), `special`(힙은 8192 = special 영역 없음; B-tree 는 있다). 페이지 헤더는 24B.
- `heap_page_items`: 라인 포인터 번호 `lp`, 위치 `lp_off`, 길이 `lp_len`, 상태 `lp_flags`(1 = LP_NORMAL), 튜플 헤더 `t_xmin`/`t_xmax`/`t_ctid`/`t_infomask`/`t_infomask2`/`t_hoff`. 첫 튜플이 페이지 맨 끝(8192 − 길이) 에 놓이고 앞으로 쌓인다.
- `(int4, int4)` 행은 헤더 24 + 8 = 32B, 라인 포인터 4B 를 더해 36B → (8192 − 24) / 36 = **226 행/페이지**. 1000 행이면 5 페이지.
- `ctid = (페이지, 라인 포인터)`. 한 INSERT 문의 행은 같은 `xmin`. DELETE 는 튜플을 지우지 않고 `t_xmax` 만 찍는다 (라인 포인터도 LP_NORMAL 그대로) — 실제 제거는 VACUUM(3장).
- NULL 이 하나라도 있으면 `HEAP_HASNULL` 비트와 NULL 비트맵(열마다 1비트, 1 = 값 있음, 바이트 패딩 → 3열이면 `10000000`) 이 헤더 23B 뒤에 붙는다. 열이 8개 이하면 비트맵 1B 가 패딩 자리에 들어가 `t_hoff` 는 24 그대로. NULL 열은 데이터 공간 0.
- `pg_column_size()`: int4 → 4, `'x'` → 2(1B 짧은 varlena 헤더 + 1), `row(a,b,c)` → 34(튜플 헤더 포함). `heap_tuple_infomask_flags()` 로 비트를 이름(`raw_flags`/`combined_flags`) 으로 본다.

### 정렬 패딩과 열 순서
- `pg_attribute.attalign`: int4 는 `i`(4B 정렬), int8/timestamp/float8 은 `d`(8B 정렬). `(int4, int8, int4, int8)` 은 int4 뒤마다 4B 패딩이 들어가 데이터 32B, `(int8, int8, int4, int4)` 는 24B. 같은 1만 행인데 테이블 크기가 다르다. **8B 타입 → 4B → 2B → 가변 길이 순으로 열을 배치** 하면 패딩이 최소.
- `fillfactor = 50` 이면 페이지의 절반(113 행) 만 채우고 나머지는 같은 페이지 UPDATE(HOT, 3장) 용으로 남긴다. 페이지 수는 거의 두 배.

### 파일 레이아웃
- `pg_relation_filepath('t')` = `base/<db oid>/<relfilenode>`. 1GB(`RELSEG_SIZE`) 를 넘으면 `<relfilenode>.1`, `.2` … 로 쪼개진다 (1.1GB 테이블: 첫 파일 정확히 1073741824B + `.1`).
- 포크: `_fsm`(free space map: 페이지별 빈 공간, 3 페이지부터), `_vm`(visibility map: 페이지별 all-visible/all-frozen 비트, 1 페이지). **큰 INSERT 는 페이지를 늘리면서 `_fsm` 을 만들고, `_vm` 은 VACUUM 이 처음 만든다.** 100 행짜리 작은 테이블은 main 파일 하나뿐.
- 크기 함수: `pg_relation_size(t[, 'main'|'fsm'|'vm'])` 는 포크 하나, `pg_table_size` = main + fsm + vm + TOAST, `pg_indexes_size` = 인덱스 전부, `pg_total_relation_size` = 테이블 + 인덱스. 빈 테이블은 0B, 인덱스 하나(B-tree) 는 최소 2 페이지(meta + 루트).

### TOAST
- text/bytea/jsonb 같은 가변 길이 열이 있으면 테이블 생성 때 `pg_toast.pg_toast_<oid>` 테이블이 같이 생긴다 (`pg_class.reltoastrelid`).
- 행이 약 2KB(`TOAST_TUPLE_THRESHOLD` ≈ 2000B) 를 넘으면 큰 열부터 (1) 압축해 보고 (2) 그래도 크면 TOAST 테이블에 ~2000B 청크(`chunk_id`, `chunk_seq`) 로 나눠 저장하고 힙에는 18B 포인터만 남긴다. 1500B 는 손대지 않는다.
- **19.0 의 `default_toast_compression` 기본은 `lz4`** (18 까지 `pglz`). `pg_column_compression(v)` 로 행마다 어느 알고리즘인지 보인다. `repeat('a', 100000)` 은 lz4 로 2KB 아래로 압축돼 인라인에 남고, 무작위 3000B 는 압축이 안 먹어 그대로 out-of-line(청크 2개). `pg_column_size` 는 out-of-line 값엔 외부 저장 크기(3000) 를 돌려준다.
- `ALTER TABLE ... ALTER col SET COMPRESSION pglz` 는 **새로 쓰는 값부터** 적용되고 기존 행은 그대로(한 테이블에 lz4/pglz 행이 섞인다). 같은 반복 문자열에서 lz4 가 pglz 보다 작았다.
- 저장 전략 `attstorage`: `p`(plain: int 등 고정 길이, TOAST 안 함), `x`(extended: 압축 + out-of-line, text 기본), `e`(external: 압축 없이 out-of-line → `substr` 이 필요한 청크만 읽는다), `m`(main: 압축만). `ALTER ... SET STORAGE PLAIN` 으로 text 를 강제로 인라인에 두면 2KB 넘는 행도 힙에 남는다 (1GB 세그먼트 실험에 사용).

## 헷갈렸던 점 / 함정
- `_fsm` 이 있다고 VACUUM 이 돈 게 아니다. INSERT 가 페이지를 확장하며 만든다. `_vm` 이 생겼으면 VACUUM(autovacuum 포함; `autovacuum_vacuum_insert_threshold = 1000` 이라 1000 행만 넣어도 5초 안에 돈다) 이 있었던 것.
- `pg_column_size` 는 압축/외부 저장 뒤의 크기라 `octet_length`(원본 바이트) 와 다르다.
- 열 순서는 CREATE TABLE 뒤에 못 바꾼다. 처음부터 패딩을 고려해 배치하거나 새 테이블로 복사한다.
- NULL 비트맵은 열 수가 8 을 넘으면 헤더를 8B 단위로 키운다(`t_hoff` 32).

## 오해 → 실제
- 오해: 새 테이블에 INSERT 만 하면 main 파일 하나고 `_fsm`/`_vm` 은 VACUUM 이 만든다. → 실제: 1000 행 이상 INSERT 가 페이지를 늘리며 **`_fsm` 을 먼저 만든다**. `_vm` 만 VACUUM 이 만든다 (`test_forks_appear_on_bulk_insert_and_vacuum`).
- 오해: 기본 TOAST 압축은 pglz 다. → 실제: 19.0 은 `lz4` 가 기본 (`test_toast_threshold_compression_and_out_of_line`).
- 오해: out-of-line 값의 `pg_column_size` 는 원본 + 4B 헤더(3004) 다. → 실제: 외부 저장 크기 3000 (헤더 없음).
- 오해: 3열 NULL 비트맵은 `100` 으로 보인다. → 실제: 바이트 단위로 패딩된 `10000000`.

## 대응 테스트
- [tests/test_01_storage.py](../tests/test_01_storage.py)

## 참고
- 데이터베이스 페이지 레이아웃: https://www.postgresql.org/docs/19/storage-page-layout.html
- 파일 레이아웃(세그먼트, 포크): https://www.postgresql.org/docs/19/storage-file-layout.html
- TOAST: https://www.postgresql.org/docs/19/storage-toast.html , `default_toast_compression`: https://www.postgresql.org/docs/19/runtime-config-client.html#GUC-DEFAULT-TOAST-COMPRESSION
- pageinspect: https://www.postgresql.org/docs/19/pageinspect.html
- 크기 함수: https://www.postgresql.org/docs/19/functions-admin.html#FUNCTIONS-ADMIN-DBSIZE
- `pg_attribute`(attalign/attstorage): https://www.postgresql.org/docs/19/catalog-pg-attribute.html
