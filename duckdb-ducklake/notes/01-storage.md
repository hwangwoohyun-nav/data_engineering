# 01. 저장 포맷: 단일 파일, 블록, row group, WAL

**한 줄 요약**: DuckDB 파일은 **256 KiB 블록** 의 배열이고(앞 12 KiB 는 헤더 3 개), 테이블은 **122,880 행 row group** 으로 잘려 열마다 세그먼트로 들어간다. 세그먼트마다 압축 방식(BitPacking/RLE/Constant/DICT_FSST/ALP/ALPRD/Roaring) 과 min/max 통계가 붙는다. 커밋은 `.wal` 에 먼저 가고 CHECKPOINT(명시·16 MiB 자동·close) 때 본체로 들어간다. DELETE 는 블록을 free list 로 보낼 뿐이고 파일은 **그 다음 체크포인트** 에서 꼬리의 빈 블록만 잘린다.

## 핵심 개념

### 블록과 row group
- `pragma_database_size()`: `block_size 262144`, `total_blocks`/`used_blocks`/`free_blocks`. 파일 크기 = 12,288 + total_blocks × 262,144 가 정확히 맞는다 (`test_row_groups_and_compression_choice`).
- row group = 60 벡터 × 2,048 = **122,880 행**. 100 만 행이면 9 개. `ATTACH ... (ROW_GROUP_SIZE 10240)` 로 DB 단위로 바꿀 수 있다 (10 만 행 → 10 개). 2.0 의 `default_block_size` 는 16 KiB~256 KiB.
- `pragma_storage_info('t')` 가 세그먼트 단위로 다 보여준다: `row_group_id, column_name, segment_type(타입 또는 VALIDITY), start, count, compression, stats(min/max/has_null...), block_id, block_offset, persistent`. 한 블록에 여러 세그먼트가 들어간다(`block_offset`). `duckdb_tables().estimated_size` 는 행 수.

### 열마다 고르는 압축 (체크포인트 때 결정)
| 데이터 | 선택된 압축 |
|---|---|
| 연속 정수 `i` | BitPacking (delta + FOR) |
| 상수 열 | Constant (세그먼트에 값 하나) |
| 길게 반복(`i // 1000`) | RLE |
| 문자열(카디널리티 낮든 높든) | **DICT_FSST** — 2.0 은 dictionary 와 FSST 를 한 알고리즘으로 합쳤다 |
| `random()` double | ALPRD (ALP 의 "real double" 변형; 십진수에 가까운 실수면 ALP) |
| validity (null 없음) | Constant — 비트맵을 저장하지 않는다 |
| validity (1/3 null) | Uncompressed 비트맵 |
| validity (1/1000 null) | Roaring |

- `SET force_compression='Uncompressed'` 로 쓰면 같은 100 만 행(정수 + 5 종 문자열) 이 **67 블록(16.8 MB) vs auto 3 블록**, 20 배 넘게 차이. 옛 이름 `'Dictionary'`/`'FSST'` 를 강제하면 문자열이 Uncompressed 가 된다 (그 이름의 알고리즘이 이제 없다). `disabled_compression_methods` 로 특정 방식만 뺄 수도 있다.
- 세그먼트마다 `stats` 에 min/max/has_null 이 있다 → 03장 zonemap 프루닝의 재료.

### WAL 과 CHECKPOINT
- 커밋은 `<db>.wal` 에 append 된다. 본체 파일은 CHECKPOINT 전까지 그대로다(00장: 1,000 행 CREATE 뒤에도 12 KiB).
- CHECKPOINT 는 (1) 명시적 `CHECKPOINT`, (2) WAL 이 `checkpoint_threshold`(= `wal_autocheckpoint`, 기본 16 MiB) 를 넘긴 커밋 직후 자동, (3) 마지막 연결 close 때 일어난다. 끝나면 WAL 파일이 지워진다.
- 프로세스가 `os._exit` 로 죽어도 WAL 이 남아 있으면 다음 `connect` 때 **재생** 한다 (`test_wal_crash_recovery_and_auto_checkpoint`: 1,000 행 복구). 재생 직후에도 WAL 은 남아 있고 다음 체크포인트/close 에 지워진다.

### 파일은 언제 줄어드나
1. 100 만 행 → 70 블록. `DELETE FROM t` + `CHECKPOINT` → `used 1, free 69`, **파일 크기 그대로**. 직전 체크포인트 상태(더블 버퍼 헤더가 가리키는 블록) 를 보존해야 하기 때문.
2. `VACUUM` + `CHECKPOINT` → 변화 없음. DuckDB 의 VACUUM 은 공간 회수가 아니라 통계 재계산용이고, 바뀐 게 없는 CHECKPOINT 는 no-op.
3. 한 행 INSERT + `CHECKPOINT` → **2 블록(524 KiB) 로 잘린다**. 체크포인트가 파일 꼬리의 free 블록을 truncate 한다. 중간에 낀 free 블록은 재사용될 뿐 잘리지 않는다.

### 그 밖에
- **암호화**: `ATTACH 'f.duckdb' (ENCRYPTION_KEY 'k')` → 블록을 AES-GCM 으로 암호화(`duckdb_databases().encrypted=true, cipher='GCM'`). 헤더의 `DUCK` 매직과 버전은 평문이라 DuckDB 파일인 건 보이고, 키 없이 열면 `Cannot open encrypted database ... without a key`.
- **호환 모드의 타입 제한**: `storage_compatibility_version='v1.0.0'` DB 에 VARIANT 열을 만들면 `VARIANT columns are not supported in storage versions prior to v1.5.0`. 옛 포맷으로 쓰겠다는 약속이 타입까지 막는다.
- **`read_duckdb(path, table_name=)`** (1.5): ATTACH 없이 다른 DuckDB 파일의 테이블을 테이블 함수로 읽는다. `duckdb_databases()` 에 붙지 않는다. glob/`hive_partitioning`/`union_by_name` 도 받아 parquet 처럼 여러 파일을 읽을 수 있다.

## 헷갈렸던 점 / 함정
- "삭제했는데 파일이 안 줄어든다" 는 체크포인트를 한 번 더(뭔가 쓴 뒤) 하면 꼬리만 잘린다. 중간 블록까지 회수하려면 `COPY FROM DATABASE a TO b` 로 새 파일을 만든다.
- `pragma_storage_info` 의 `GROUP BY ALL` 은 SELECT 목록만 묶는다. `ORDER BY column_id` 처럼 목록에 없는 열을 쓰면 binder 오류(`min(column_id)` 로 우회).
- 압축 결정은 **체크포인트 때** 난다. WAL 에만 있는 데이터는 `pragma_storage_info` 에 안 보이거나 Uncompressed 다. 테스트는 항상 `CHECKPOINT` 뒤에 본다.

## 오해 → 실제
- **오해**: 문자열은 카디널리티가 낮으면 Dictionary, 높으면 FSST 로 따로 고른다.
  **실제**: 2.0 은 둘 다 `DICT_FSST` 하나다. `force_compression='Dictionary'` 는 Uncompressed 로 떨어진다 (`test_force_compression_and_size`).
- **오해**: null 이 섞인 validity 는 Roaring 으로 압축된다.
  **실제**: 1/3 이 null 이면 Uncompressed 비트맵, 1/1000 처럼 희소할 때만 Roaring (`test_row_groups_and_compression_choice`).
- **오해**: DELETE 뒤 CHECKPOINT 해도 파일은 영영 안 줄어든다.
  **실제**: 다음에 뭔가 쓰고 CHECKPOINT 하면 꼬리의 free 블록이 잘려 18 MB → 524 KiB 가 된다 (`test_delete_frees_blocks_but_file_shrinks_only_at_next_checkpoint`).
- **오해**: `random()` double 은 ALP 로 압축된다.
  **실제**: ALPRD 다. ALP 는 십진수 자릿수가 적은 실수용이고 완전 난수는 RD(real double) 변형으로 간다.

## 대응 테스트
- [tests/test_01_storage.py](../tests/test_01_storage.py)

## 참고
- 저장 포맷 내부: https://duckdb.org/docs/stable/internals/storage
- 경량 압축(블로그): https://duckdb.org/2022/10/28/lightweight-compression , ALP: https://duckdb.org/2024/02/13/announcing-duckdb-0100 (ALP 도입)
- `pragma_storage_info`/`pragma_database_size`: https://duckdb.org/docs/stable/configuration/pragmas
- 체크포인트/WAL: https://duckdb.org/docs/stable/sql/statements/checkpoint
- 암호화: https://duckdb.org/docs/stable/operations_manual/securing_duckdb/encryption
- `read_duckdb`: https://duckdb.org/docs/stable/guides/file_formats/duckdb_import (1.5)
