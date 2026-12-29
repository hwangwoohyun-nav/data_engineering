# 09. 컬럼 프루닝

**한 줄 요약**: `columns=` 로 열을 고르면 pyarrow 는 footer 에서 그 열 chunk 의 (오프셋, 길이) 를 찾아 **정확히 그 범위만** 읽는다. 100 열짜리 80 MB 파일에서 한 열은 0.87 MB(=chunk 2 개 + footer 64 KiB) 다. 단, 중첩 열은 `read_table(columns=["s.a"])` 가 struct 전체를 읽은 뒤 잘라내고, `ParquetFile.read(columns=["s.a"])` 만 leaf chunk 를 골라 읽는다.

## 핵심 개념
- **읽는 범위 = chunk 목록**: `ReadTracker.ranges()` 가 `[footer 64 KiB] + [row group 마다 c050 chunk]` 와 정확히 일치한다. 열 chunk 가 파일 어디에 있는지는 footer 의 `dictionary_page_offset`/`data_page_offset` + `total_compressed_size` 뿐이다.
- **`pre_buffer=True`(기본)**: 읽을 범위들을 모아 **인접한 것은 한 번에** 읽는다. `c050,c051` 은 row group 마다 1 번(총 3 번), `c000,c099` 는 떨어져 있어 chunk 마다… 단 rg0 의 마지막 열과 rg1 의 첫 열은 이어져 있어 하나로 합쳐진다(4 번). `pre_buffer=False` 면 인접해도 chunk 마다(5 번). 객체 저장소(S3) 에서는 요청 수가 곧 지연이므로 이 병합이 중요하다.
- **결과 열 순서는 요청 순서**, 같은 열을 두 번 요청하면 두 번 나오고, 없는 열은 `ArrowInvalid: No match for FieldRef.Name`.
- **footer 비용**: footer 크기 ≈ 열 수 × row group 수 × ~100 바이트. 1,000 열 × 20 row group 이면 **2 MB** 이고, 64 KiB prefetch 에 안 들어가므로 `[64 KiB 읽기, footer 길이만큼 다시 읽기]` 두 번이 된다. 열 하나를 읽어도 이 2 MB 를 먼저 읽는다 — 넓은 테이블은 row group 을 크게 해야 하는 이유.
- **중첩 열** (파일에는 leaf 마다 chunk: `s.a`, `s.b`, `s.c`, `l.list.element`, `x`):
  - `pq.read_table(columns=["s.a"])` → 결과는 평탄화된 `a` 열. 그러나 I/O 는 `s.b`(5 MB) 까지 **struct 전체**를 읽는다 (Dataset 투영 `pc.field("s","a")` 과 같은 경로).
  - `pq.ParquetFile(...).read(columns=["s.a"])` → 결과 `s: struct<a>` 구조를 유지하고 **leaf chunk 만** 읽는다 (0.9 MB). 넓은 struct 에서 필드 하나만 필요하면 이 경로.
- **행 저장과 비교**: 같은 2 만 행을 CSV 로 쓰고 `include_columns=["c050"]` 로 읽으면 바이트 **전부**(26 MB) 를 훑는다. parquet 은 1/50 미만.
- 시간도 비례한다: 1 열 1.4 ms vs 100 열 10.6 ms.

## 헷갈렸던 점 / 함정
- `columns=` 는 "결과 열" 이지 "읽는 열" 이 아니다. 필터 열(08장) 과 중첩 부모는 추가로 읽힌다.
- `ReadTracker.ranges()` 로 비교할 때 footer prefetch 는 항상 `(len-65536, len)` 하나다 (footer 가 64 KiB 를 넘으면 둘).

## 오해 → 실제
- **오해**: `read_table(columns=["s.a"])` 는 `s.a` leaf chunk 만 읽을 것이다.
  **실제**: struct `s` 의 모든 leaf(7 MB) 를 읽고 메모리에서 `a` 만 꺼낸다. leaf 단위 I/O 는 `ParquetFile.read(columns=["s.a"])` 가 한다. `test_read_table_with_dotted_path_reads_the_whole_struct`, `test_parquet_file_reader_prunes_nested_leaves`.
- **오해**: 멀리 떨어진 두 열은 row group 마다 2 번씩 읽을 것이다 (5 번).
  **실제**: 범위 병합이 row group 경계를 넘어 rg0 의 끝 열과 rg1 의 첫 열을 한 번에 읽는다 (4 번). `test_pre_buffer_coalesces_adjacent_chunks`.

## 대응 테스트
- [tests/test_09_column_pruning.py](../tests/test_09_column_pruning.py)

## 참고
- `read_table(columns=, pre_buffer=)`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.read_table.html
- `ParquetFile.read(columns=)`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetFile.html
- Dataset 투영: https://arrow.apache.org/docs/python/dataset.html#projecting-columns
