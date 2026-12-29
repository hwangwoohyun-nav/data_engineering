# 10. Bloom filter

**한 줄 요약**: bloom filter 는 통계(min/max) 가 못 거르는 **정렬 안 된 열의 등치 조건**(`col = x`) 을 row group 단위로 거르기 위한 것이다. column chunk 마다 split block bloom filter(xxHash64, 32 바이트 블록) 가 데이터 뒤·page index 앞에 저장되고, 바이트만으로 멤버십을 다시 계산할 수 있다. pyarrow 27 은 **쓰기만** 하고 읽을 때 쓰지 않으며, DuckDB 는 읽을 때 쓴다.

## 핵심 개념
- 쓰기: `bloom_filter_options={"col": {"ndv": 예상 유일값 수, "fpp": 허용 오탐률}}`. 기본은 쓰지 않는다 (`bloom_filter_offset` 없음). boolean 은 `OSError: BloomFilterBuilder does not support boolean type`, 정수/실수/문자열/binary 는 된다.
- **위치와 구조** (https://github.com/apache/parquet-format/blob/master/BloomFilter.md): `[row groups 데이터][모든 chunk 의 bloom filter][ColumnIndex/OffsetIndex][footer]`. `ColumnMetaData.bloom_filter_offset/length`(필드 14/15) 가 가리키고, 거기엔 Thrift `BloomFilterHeader{numBytes, algorithm=BLOCK, hash=XXHASH, compression=UNCOMPRESSED}`(17 바이트, 작은 필터면 15) 뒤에 비트셋이 온다. row group(=column chunk) 마다 하나.
- **크기**: 비트 수 = `-8·ndv / ln(1 - fpp^(1/8))` 을 **2 의 거듭제곱 바이트로 올림**. ndv 10 만·fpp 0.01 → 121 KB → 128 KiB; fpp 0.1 은 72 KB 인데 올림하면 같은 128 KiB. **상한 128 KiB** 라 ndv 100 만은 잘려 실제 fpp 가 나빠진다. 옵션 없이 `{}` 만 주면 상한 크기. 최소는 1 블록 32 바이트.
- **멤버십 계산** (테스트의 `contains`):
  1. 값의 PLAIN 바이트(int64 LE 8 바이트, double LE, 문자열은 길이 접두사 없는 바이트) 를 `xxh64(seed=0)`.
  2. 블록 번호 = `((h >> 32) * 블록 수) >> 32`, 블록 = 32 바이트 = u32 × 8.
  3. key = 하위 32 비트. i 번째 워드의 비트 `(key × SALT[i]) mod 2^32 >> 27` 이 8 개 전부 켜져 있으면 "있을 수도", 하나라도 꺼져 있으면 "확실히 없음".
  - 10 만 개 값 전부 True(false negative 없음), 없는 값 2 만 개 중 1.1% 가 True (fpp 0.01 과 일치).
- **누가 쓰나**:
  - pyarrow `read_table(filters=[("rnd","=",x)])`: bloom 이 있어도 10 개 chunk 전부(8 MB) 읽는다. 쓰기 전용.
  - DuckDB: `Row Groups Scanned: 1 / 10`, 읽은 양 = bloom 10 개(1.3 MB) + chunk 1 개. 없는 값이면 footer + bloom 만 읽고 row group 0 개(65 KB). 문자열도 된다. 범위 조건(`>`) 엔 소용없다(10/10). `parquet_bloom_probe(file, col, value)` 로 chunk 마다 `bloom_filter_excludes` 를 볼 수 있다. bloom 없는 같은 파일은 10/10.
- 통계 vs bloom: 정렬된 열은 통계만으로 충분하고(08장), bloom 은 "정렬 못 하는 두 번째 키"(id, 해시, 이메일 등) 의 point lookup 용이다. 비용은 chunk 마다 ≤128 KiB 의 추가 바이트와 읽기 시 그것을 먼저 읽는 I/O.

## 헷갈렸던 점 / 함정
- 헤더 길이는 고정 17 바이트가 아니다 (`numBytes` 가 varint 라 작은 필터는 15). `bloom_filter_length - numBytes` 로 계산한다.
- fpp 를 낮춘다고 꼭 커지지 않는다 — 2 의 거듭제곱 올림과 128 KiB 상한 사이에서 같은 크기로 떨어지는 구간이 넓다.

## 오해 → 실제
- **오해**: bloom filter 가 있으면 pyarrow 도 row group 을 건너뛸 것이다.
  **실제**: pyarrow 27 의 읽기 경로는 bloom filter 를 보지 않는다. 같은 파일을 DuckDB 로 읽어야 1/10 이 된다. `test_pyarrow_reader_ignores_bloom_filters`, `test_duckdb_uses_bloom_filters`.
- **오해**: ndv 를 크게 주면 그만큼 커질 것이다.
  **실제**: 128 KiB 에서 잘린다 (ndv 100 만 = 10 만과 같은 크기). `test_bitset_size_from_ndv_and_fpp`.

## 대응 테스트
- [tests/test_10_bloom_filter.py](../tests/test_10_bloom_filter.py)

## 참고
- Bloom filter 명세: https://github.com/apache/parquet-format/blob/master/BloomFilter.md
- pyarrow `bloom_filter_options`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
- DuckDB bloom filter 읽기/`parquet_bloom_probe`: https://duckdb.org/docs/stable/data/parquet/metadata
