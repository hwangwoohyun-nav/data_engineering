# 03. row group 과 page 크기

**한 줄 요약**: row group 은 "한 번에 읽는 단위이자 통계로 건너뛰는 단위", page 는 "인코딩/압축/체크섬의 단위" 다. pyarrow 기본값은 row group 1,048,576 행, page 20,000 행(또는 1 MiB) 이며, 작은 row group 은 건너뛰기엔 좋지만 footer 와 조립 비용이 선형으로 는다.

## 핵심 개념
- **row group 규칙**
  - `write_table(row_group_size=N)` (= `ParquetWriter` 의 `max_row_group_length`) 기본 **1,048,576** 행. 250 만 행 → [1048576, 1048576, 402848].
  - 입력 Table 이 여러 청크여도 row group 으로 쪼개지지 않는다 (청크 2 개 → row group 1 개).
  - `ParquetWriter.write_table()`/`write_batch()` 는 **호출마다** 자기 row group 을 만든다. 작은 배치를 여러 번 쓰면 작은 row group 이 그 수만큼 생긴다 (스트리밍 쓰기의 흔한 함정). 호출 안에서 `row_group_size` 를 주면 더 쪼갠다.
  - footer 는 row group × 열 수에 비례한다: 2 열 기준 row group 하나당 약 200 바이트. 1,000 개면 200 KB, 파일도 2% 쯤 커지고, 전체 읽기는 10 배쯤 느려진다 (chunk 조립 + 페이지 헤더 파싱 × 1000).
- **page 규칙**
  - 기본 `max_rows_per_page=20000`, `data_page_size=1 MiB`. 둘 중 먼저 걸리는 쪽에서 자른다. int64 PLAIN 은 20,000 행이 160 KB 라 행 수 제한이 먼저 걸린다.
  - `data_page_size` 검사는 `write_batch_size`(기본 1024 행) 마다 한다. 그래서 64 KiB 를 주면 8,192 행(= 65,536 + 레벨 4 바이트) 에서 끊긴다 — 한 배치만큼 **초과한 뒤** 끊는다. 배치를 100 행으로 줄이면 8,200 행.
  - `max_rows_per_page` 는 정확히 그 행 수로 자른다.
- **읽기 단위**
  - `read_table()` 결과의 청크 = row group (`to_batches()` 도 같다).
  - `ParquetFile.iter_batches(batch_size)` 는 row group 경계를 **넘어서** 요청한 크기로 이어 붙인다. `row_groups=[…]` 로 범위를 줄일 수 있다.
  - `read_row_group(i)` 는 그 row group 의 바이트 + footer 만 읽는다 (`ReadTracker` 로 확인). 필터로 한 행만 찾아도 **row group 하나를 통째로** 읽으므로 row group 이 하나면 파일 전체를 읽는다.
- **content-defined chunking** (`use_content_defined_chunking=True`, pyarrow 21+): 페이지 경계를 고정 행 수가 아니라 내용 해시로 정해서, 앞에 한 행이 삽입돼도 대부분의 페이지 바이트가 그대로다 (300k 행 실험: 고정 경계는 34 페이지 중 8 개만 동일, CDC 는 39 중 26 개 동일). 내용 주소 저장소(dedup) 에 쓰려고 만든 옵션이고 `{"min_chunk_size", "max_chunk_size", "norm_level"}` 로 조절한다.

## 헷갈렸던 점 / 함정
- "row group 을 작게 하면 pushdown 이 잘 된다" 는 맞지만, 비용은 footer 크기(모든 읽기가 먼저 읽는다) 와 조립 횟수로 돌아온다. 보통 수십~수백 MB 단위 row group 이 권장되는 이유.
- `data_page_size` 는 "정확한 상한" 이 아니라 배치 단위 검사다. 정확히 맞추려면 `max_rows_per_page` 나 `write_batch_size` 를 같이 준다.

## 오해 → 실제
- **오해**: `iter_batches(batch_size=2000)` 은 row group(3000 행) 경계를 넘지 않아 [2000, 1000, 2000, 1000, …] 이 될 것이다.
  **실제**: [2000, 2000, 2000, 2000, 2000] — row group 을 이어 붙여 요청 크기를 채운다. 경계를 지키는 건 `read_table().to_batches()` 쪽이다. `test_read_table_chunks_follow_row_groups_but_iter_batches_does_not`.
- **오해**: 페이지는 `data_page_size`(1 MiB) 로 잘릴 것이다.
  **실제**: 기본 `max_rows_per_page=20000` 이 먼저 걸려 int64 열은 160 KB 페이지가 된다. `test_default_page_cap_is_20000_rows`.

## 대응 테스트
- [tests/test_03_row_groups_pages.py](../tests/test_03_row_groups_pages.py)

## 참고
- write_table 옵션: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
- ParquetWriter: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetWriter.html
- content-defined chunking: https://arrow.apache.org/docs/python/parquet.html#content-defined-chunking
- Parquet 설정 가이드(row group/page 권장 크기): https://parquet.apache.org/docs/file-format/configurations/
