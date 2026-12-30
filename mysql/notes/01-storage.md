# 01. InnoDB 저장 구조: 클러스터드 인덱스, 페이지, 테이블스페이스, 행 포맷

한 줄 요약: InnoDB 테이블은 **PK 순서로 정렬된 B+tree(클러스터드 인덱스) 그 자체** 이고(리프 페이지 = 행 전체, 보조 인덱스 리프 = 키 + PK), 모든 것은 16KB 페이지 단위로 `.ibd` 파일에 놓인다. 그래서 랜덤 PK 는 페이지 분할로 공간을 낭비하고, 긴 PK 는 모든 보조 인덱스를 키우며, 큰 열은 LOB 페이지로 빠진다. `.ibd` 의 FIL 헤더(페이지 번호/타입/LSN) 와 INDEX 헤더(레코드 수/레벨/index id) 를 직접 디코딩하면 이 구조가 그대로 보인다.

## 핵심 개념

### 클러스터드 인덱스
- 풀스캔(`SELECT id FROM t`) 결과가 삽입 순서가 아니라 **PK 순서** 로 나온다. 행은 클러스터드 인덱스 리프에 PK 순으로 놓여 있다.
- `information_schema.INNODB_INDEXES.TYPE`: 1 = clustered, 2 = unique, 3 = clustered+unique(PRIMARY), 0 = 보조. PK 가 없으면 첫 번째 **NOT NULL UNIQUE** 인덱스가 클러스터드(TYPE 3) 가 되고, 그것도 없으면 숨은 6바이트 `DB_ROW_ID` 로 `GEN_CLUST_INDEX`(TYPE 1) 를 만든다(이때 풀스캔은 삽입 순서). NULL 허용 UNIQUE 는 클러스터드가 못 된다.
- `INNODB_INDEXES.N_FIELDS`: 클러스터드 인덱스는 **모든 열 + 숨은 `DB_TRX_ID`/`DB_ROLL_PTR`**(예: `id, DB_TRX_ID, DB_ROLL_PTR, k, v` = 5), 보조 인덱스는 **키 열 + PK 열**(`k, id` = 2). `INNODB_FIELDS`/`INNODB_COLUMNS` 는 사용자가 정의한 것만 보여 준다. 숨은 열은 `ibd2sdi` 의 SDI 에서 보인다(`columns`: `id, name, DB_TRX_ID, DB_ROLL_PTR`).
- 보조 인덱스 리프에 PK 값이 따라 들어가므로 `SELECT id FROM t WHERE k = ?` 는 보조 인덱스만으로 끝난다(`Covering index lookup` / `Using index`). 다른 열이 필요하면 PK 로 클러스터드 인덱스를 한 번 더 찾는다(`Index lookup`). 그래서 **PK 가 길면 모든 보조 인덱스가 커진다**: BIGINT PK vs CHAR(36) PK 로 같은 보조 인덱스를 만들면 리프 페이지 수가 2.5배 넘게 차이난다(`mysql.innodb_index_stats` 의 `n_leaf_pages`).

### 페이지와 .ibd 바이트
- `innodb_page_size = 16384`. 모든 페이지는 38바이트 **FIL 헤더** 로 시작한다: checksum(4) · page_no(4) · prev(4) · next(4) · LSN(8) · type(2) · flush_lsn(8) · space_id(4). 타입 값은 `fil0fil.h`: FSP_HDR 8, IBUF_BITMAP 5, INODE 3, SDI 17853, INDEX 17855, ALLOCATED 0, 그리고 8.0 의 LOB 페이지 **LOB_INDEX 22 / LOB_DATA 23 / LOB_FIRST 24**(옛 BLOB 은 10).
- 새 테이블의 `.ibd` 는 **7 페이지(112KB)**: 0 FSP_HDR(테이블스페이스 헤더+익스텐트 기술자), 1 IBUF_BITMAP, 2 INODE(세그먼트), 3 SDI(데이터 사전 복사본), 4 INDEX(클러스터드 인덱스 루트), 5~6 ALLOCATED(아직 안 씀: 헤더 전부 0, LSN 0). 루트 페이지 번호는 `INNODB_INDEXES.PAGE_NO`(= 4) 로도 보인다.
- INDEX 페이지 헤더(FIL 헤더 뒤 36바이트): `n_dir_slots, heap_top, n_heap, free, garbage, last_insert, direction, n_direction, n_recs, max_trx_id, level, index_id`. 빈 테이블은 루트가 곧 리프(level 0, n_recs 0). 5000행(≈220B) 을 넣으면 높이 2: 루트(level 1) 의 `n_recs` = 리프 페이지 수, 리프(level 0) 들의 `n_recs` 합 = 5000.
- 서버가 열어 둔 `.ibd` 는 더티 페이지가 버퍼 풀에만 있을 수 있다. `FLUSH TABLES t FOR EXPORT`(+`UNLOCK TABLES`) 로 내려야 파일이 일관되고, `ibd2sdi` 도 그 뒤에야 읽힌다. `innochecksum` 은 복사본에 돌린다(`--page-type-summary`; 26.10 의 innochecksum 은 새 LOB 타입을 "Other type of page" 로만 센다).
- 파일은 32 페이지 뒤부터 **64 페이지 익스텐트(1MB) 단위** 로 자란다. `mysql.innodb_index_stats` 의 `size` 는 인덱스에 할당된 페이지(익스텐트 포함) 라 실제 쓴 페이지보다 크다. `n_leaf_pages` 는 정확하다.

### 테이블스페이스 종류
- `innodb_file_per_table = ON`(기본): 테이블마다 `<db>/<table>.ibd`(`SPACE_TYPE = Single`). `CREATE TABLESPACE ts ADD DATAFILE 'ts.ibd'` 로 만든 **범용**(General) 테이블스페이스는 datadir 바로 아래 한 파일에 여러 테이블(`TABLESPACE ts`) 을 담는다. `TABLESPACE innodb_system` 이면 `ibdata1`(space 0) 에 들어가고 파일이 안 생긴다. 그 밖에 `mysql`(데이터 사전), `innodb_undo_00N`, `innodb_temporary`.
- 범용 테이블스페이스는 테이블이 남아 있으면 `3120 Tablespace ... is not empty` 로 못 지운다. 이름이 서버 전역이라 테스트는 DB 이름을 붙여 유일하게 만든다.

### 행 포맷
- `innodb_default_row_format = dynamic`. 페이지보다 큰 값(40KB TEXT) 은 행 포맷과 상관없이 **LOB 페이지**(LOB_FIRST 1 + LOB_DATA 2) 로 나간다. 차이는 리프 레코드 안에 있다: DYNAMIC 은 20바이트 포인터만 두고, COMPACT 는 **768바이트 접두사 + 20바이트 포인터** 를 둔다(리프 페이지 `heap_top` 이 약 768 차이). 3000바이트짜리 TEXT 는 페이지 안에 들어가고 LOB 페이지가 안 생긴다.
- 행 크기 상한은 **65535바이트(BLOB/TEXT 제외)**: `VARCHAR(4000)` utf8mb4 는 16000바이트로 계산되어 20개면 `1118 Row size too large (> 65535)`. 4개(64000) 는 되고 `VARCHAR(400)` 하나 더하면 넘는다. `TEXT` 는 off-page 라 안 센다.
- `ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=4` 는 페이지를 4KB 로 압축해 저장한다(`INNODB_TABLESPACES.ZIP_PAGE_SIZE = 4096`, 파일이 4KB 배수, 반복 데이터는 절반 이하). `COMPRESSION='zlib'`(페이지 압축, 파일시스템 hole punch) 은 별개 기능이고 지원 안 되면 경고 138 이 난다.

### 순차 PK vs 랜덤 PK
- 2만 행을 순차 INT PK 로 넣으면 리프 페이지가 거의 가득(순차 삽입은 15/16 까지 채우고 다음 페이지로; 첫 리프 `heap_top` > 85%) 이고, 랜덤 UUID(`BINARY(16)`) PK 로 넣으면 **페이지 분할** 때문에 리프 수가 1.5배, 페이지당 레코드가 65% 수준이다. `ALTER TABLE ... ENGINE=InnoDB` 로 리빌드(정렬된 인덱스 빌드, `innodb_fill_factor = 100`) 하면 랜덤 테이블도 꽉 찬다(리프 수 20%+ 감소).

### SDI 와 테이블 크기 통계
- `ibd2sdi <ibd>` 가 `.ibd` 안의 데이터 사전 복사본(JSON: 테이블/열/인덱스/옵션, `mysqld_version_id`) 을 꺼낸다. 데이터 사전(`mysql.ibd`) 이 깨져도 테이블 정의를 복구할 수 있는 근거.
- `information_schema.TABLES` 의 `TABLE_ROWS`/`DATA_LENGTH`/`INDEX_LENGTH` 는 **캐시**(`information_schema_stats_expiry` 기본 86400초) 다: 한 번 조회하면 하루 동안 그 값(0행, 1페이지) 이 그대로 보인다. `SET SESSION information_schema_stats_expiry = 0` 이면 엔진에 다시 묻고, `ANALYZE TABLE` 은 영속 통계와 캐시를 모두 갱신한다. `DATA_LENGTH` 는 페이지 수 × 16KB, `TABLE_ROWS` 는 샘플 추정치.
- `INNODB_TABLESTATS`(메모리 사전 통계) 는 `ANALYZE TABLE` 직후 `Uninitialized` 로 비워지고 다음 접근 때 다시 채워진다. 믿을 건 `mysql.innodb_table_stats`/`innodb_index_stats`(영속 통계; `n_diff_pfx01` 카디널리티는 20페이지 샘플 추정치라 5000행이 4795 로 나온다).

## 헷갈렸던 점 / 함정
- `EXPLAIN` 기본 출력이 **TREE** 다(`explain_format = TREE`). 전통 표(`type`/`key`/`Extra` 열) 는 `EXPLAIN FORMAT=TRADITIONAL`.
- 재귀 CTE 로 행을 만들 땐 `cte_max_recursion_depth`(기본 1000) 를 올려야 한다(`3636`).
- `INNODB_DATAFILES.PATH` 는 기동 때 연 파일은 `./undo_001` 처럼 `./` 가 붙고 기동 뒤 만든 파일은 안 붙는다. `SPACE` 열은 bytes 로 온다.
- 범용 테이블스페이스 테스트가 중간에 실패하면 서버에 테이블스페이스가 남아 다음 실행의 `CREATE TABLESPACE` 가 `1813 exists` 로 깨진다. 이름을 유일하게 만들고 남은 건 손으로 지운다.

## 오해 → 실제
- 오해: `EXPLAIN` 은 전통 표(id/select_type/type/key/Extra) 를 돌려준다. → 실제: 26.10 기본은 TREE 한 줄(`Covering index lookup on t_pk using k`). `FORMAT=TRADITIONAL` 을 줘야 표 (`test_rows_are_stored_in_primary_key_order`).
- 오해: 보조 인덱스의 `N_FIELDS` 는 정의한 열 수(1) 이고 클러스터드는 PK 열 수(1) 다. → 실제: 보조는 키 + PK = 2, 클러스터드는 모든 열 + `DB_TRX_ID` + `DB_ROLL_PTR` = 5 (`test_rows_are_stored_in_primary_key_order`).
- 오해: COMPACT 행 포맷은 옛 BLOB(타입 10) 페이지를, DYNAMIC 은 새 LOB 페이지를 쓴다. → 실제: 8.0+ 는 둘 다 LOB_FIRST/LOB_DATA(24/23) 를 쓴다. 차이는 리프 레코드의 768바이트 접두사 유무 뿐 (`test_row_format_dynamic_vs_compact_off_page`).
- 오해: FIL 타입 22/23/24 는 LOB_FIRST/LOB_INDEX/LOB_DATA 순서다. → 실제: 22 = LOB_INDEX, 23 = LOB_DATA, 24 = LOB_FIRST (`fil0fil.h`; 40KB 값이 FIRST 1 + DATA 2 로 디코딩돼야 맞는다).
- 오해: `ibd2sdi` 는 `CREATE TABLE` 직후 바로 읽힌다. → 실제: SDI 페이지가 아직 버퍼 풀에만 있어 `Unexpected SDI version ... Couldn't find valid root page number` 로 실패한다. `FLUSH TABLES ... FOR EXPORT` 뒤에 읽힌다 (`test_ibd2sdi_reads_the_dictionary_copy_inside_ibd`).
- 오해: `ANALYZE TABLE` 뒤 `INNODB_TABLESTATS` 의 `CLUST_INDEX_SIZE`/`OTHER_INDEX_SIZE` 가 갱신된다. → 실제: 행이 `Uninitialized`(전부 0) 로 비워진다. 페이지 수는 `mysql.innodb_index_stats` 의 `n_leaf_pages`/`size` 로 본다 (`test_long_primary_key_inflates_secondary_indexes`).
- 오해: 랜덤 PK 테이블의 `.ibd` 파일이 순차 PK 보다 20% 이상 크다. → 실제: 리프 페이지 수는 1.5배지만 파일은 1MB 익스텐트 단위로 자라 크기 차이가 들쭉날쭉하다. 페이지 수로 비교해야 한다 (`test_random_primary_key_splits_pages_and_wastes_space`).
- 오해: `information_schema.TABLES` 통계는 `CREATE TABLE` 시점부터 캐시된다. → 실제: **첫 조회** 가 캐시를 채운다. 조회 없이 넣고 바로 보면 최신 값이 나오고, 한 번 보고 나서 넣으면 하루 동안 옛 값 (`test_information_schema_tables_stats_are_cached`).
- 오해: 비어 있지 않은 테이블스페이스 DROP 은 `1529` 다. → 실제: `3120 Tablespace ... is not empty` (`test_tablespace_kinds`).

## 대응 테스트
- [tests/test_01_storage.py](../tests/test_01_storage.py) — `fil_header`/`index_header`/`page_type_counts`/`export_snapshot`/`innochecksum_summary` 헬퍼는 뒤 장에서도 import 한다.

## 참고
- 클러스터드/보조 인덱스: https://dev.mysql.com/doc/refman/26.10/en/innodb-index-types.html , B-tree 물리 구조: https://dev.mysql.com/doc/refman/26.10/en/innodb-physical-structure.html
- 테이블스페이스: https://dev.mysql.com/doc/refman/26.10/en/innodb-tablespace.html , 범용 테이블스페이스: https://dev.mysql.com/doc/refman/26.10/en/general-tablespaces.html , file-per-table: https://dev.mysql.com/doc/refman/26.10/en/innodb-file-per-table-tablespaces.html
- 행 포맷: https://dev.mysql.com/doc/refman/26.10/en/innodb-row-format.html , 행 크기 제한: https://dev.mysql.com/doc/refman/26.10/en/column-count-limit.html , 테이블 압축: https://dev.mysql.com/doc/refman/26.10/en/innodb-compression.html , 페이지 압축: https://dev.mysql.com/doc/refman/26.10/en/innodb-page-compression.html
- `INNODB_INDEXES`/`INNODB_FIELDS`/`INNODB_TABLESTATS`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-indexes-table.html , https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-tablestats-table.html
- `innochecksum`: https://dev.mysql.com/doc/refman/26.10/en/innochecksum.html , `ibd2sdi`: https://dev.mysql.com/doc/refman/26.10/en/ibd2sdi.html , `FLUSH TABLES ... FOR EXPORT`: https://dev.mysql.com/doc/refman/26.10/en/innodb-table-import.html
- `information_schema_stats_expiry`: https://dev.mysql.com/doc/refman/26.10/en/information-schema-optimization.html , 영속 통계: https://dev.mysql.com/doc/refman/26.10/en/innodb-persistent-stats.html
- `innodb_fill_factor`: https://dev.mysql.com/doc/refman/26.10/en/innodb-parameters.html#sysvar_innodb_fill_factor , `explain_format`: https://dev.mysql.com/doc/refman/26.10/en/server-system-variables.html#sysvar_explain_format
- 페이지 타입 상수(소스): https://github.com/mysql/mysql-server/blob/trunk/storage/innobase/include/fil0fil.h
