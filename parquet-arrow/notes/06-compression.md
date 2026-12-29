# 06. 압축

**한 줄 요약**: 압축은 **페이지 본문 단위**로 codec 을 적용한다 (헤더는 평문, dictionary page 도 압축). 인코딩이 먼저이므로 dictionary/델타로 이미 작아진 페이지는 codec 이 거의 못 줄이고, PLAIN 텍스트는 snappy 3 배·gzip 6 배 줄어든다. pyarrow 기본은 snappy 이고, gzip 은 기본 레벨 9 라 100 배 느리며, zstd 는 기본 레벨 1 이다.

## 핵심 개념
- **codec**: `compression=` 에 `none/snappy/gzip/brotli/zstd/lz4` (lz4 는 Parquet 의 `LZ4_RAW`(7) 로 쓰인다. 옛 Hadoop 프레임 `LZ4`(5) 가 아니다). `lzo` 는 포맷에는 있지만 pyarrow 가 `OSError` 로 거부. 열별로 dict 를 줄 수 있고 `ColumnMetaData.codec` 에 열마다 남는다.
- **크기/속도 (텍스트 2.1 MB 열, 20 만 행)**:
  | codec | 압축 크기 | 쓰기 |
  |---|---|---|
  | none | 10.5 MB | 0.01 s |
  | lz4 | 3.75 MB | 0.02 s |
  | snappy | 3.40 MB | 0.02 s |
  | zstd(기본 1) | 2.05 MB | 0.03 s |
  | zstd 19 | 1.33 MB | 2.3 s |
  | brotli | 1.60 MB | 0.44 s |
  | gzip(기본 9) | 1.57 MB | 4.1 s |
  읽기는 모두 0.01 초 안팎 (해제는 싸다).
- **`compression_level`**: zstd 1/3/9/19 로 갈수록 작고 느리다. gzip 기본이 **9** 라 같은 가성비로 쓸 거면 레벨을 낮춰야 한다. snappy 는 레벨을 주면 `ArrowInvalid: Codec 'snappy' doesn't support setting a compression level`. 레벨도 열별 dict 가능.
- **페이지 단위**: `PageHeader`(Thrift) 는 압축되지 않아 크기가 codec 과 무관하게 같다(72 바이트). 페이지 본문이 곧 codec 프레임이라 zstd 매직 `28 b5 2f fd`, gzip 매직 `1f 8b 08` 이 본문 첫 바이트에 보인다. dictionary page 도 압축된다. v2 데이터 페이지는 레벨을 본문 밖(평문) 에 둔다.
- **`min_compression_savings`** (기본 0.01): 페이지 하나를 압축해 본 결과가 이 비율만큼 못 줄이면 `is_compressed=False` 로 원본을 저장한다. 16 바이트 랜덤 FIXED_LEN_BYTE_ARRAY 는 snappy 가 오히려 키우므로 전부 raw 저장(`compressed == uncompressed`). 0.9 를 주면 68% 줄어드는 텍스트도 포기한다. v1 페이지는 이 선택지가 없어 커져도 압축본을 저장한다 (02장).
- **인코딩 → 압축 순서** (`ints` 0~999 랜덤 20 만 개):
  | | none | snappy | zstd |
  |---|---|---|---|
  | dictionary | 259 KB | 255 KB | 253 KB |
  | PLAIN | 1,601 KB | 588 KB | 322 KB |
  dictionary 인덱스(비트 패킹) 는 codec 이 1~2% 밖에 못 줄이고, dictionary 만으로 PLAIN+zstd 보다 작다. "압축을 세게" 보다 "인코딩이 맞게" 가 먼저다.

## 헷갈렸던 점 / 함정
- 파일 크기만 보고 codec 을 고르면 gzip 이 좋아 보이지만 쓰기 100 배 비용이다. 쓰기·읽기 균형은 zstd(레벨 3~9), 쓰기 속도는 snappy/lz4.
- `compression="lz4"` 로 쓴 파일을 옛 리더가 `LZ4`(Hadoop 프레임) 로 기대하면 못 읽는다. 메타데이터 codec 이 `LZ4_RAW` 인지 확인.

## 오해 → 실제
- **오해**: zstd 가 gzip 보다 작을 것이다.
  **실제**: pyarrow 기본 레벨이 zstd 1, gzip 9 라 gzip(1.57 MB) < brotli(1.60) < zstd(2.05). zstd 를 19 로 올리면 1.33 MB 로 가장 작다. 기본값끼리 비교하면 안 된다. `test_codec_sizes_and_names`, `test_compression_level`.
- **오해**: 압축 불가 데이터는 `binary` 랜덤 바이트로 충분히 만들 수 있다.
  **실제**: 가변 길이 `binary` 는 PLAIN 에 4 바이트 길이 접두사가 반복되어 6% 는 줄어든다(그래서 압축된다). 정말 안 줄어드는 건 `binary(16)`(FIXED_LEN_BYTE_ARRAY). `test_min_compression_savings_decides_per_page`.

## 대응 테스트
- [tests/test_06_compression.py](../tests/test_06_compression.py)

## 참고
- 압축 codec 명세: https://github.com/apache/parquet-format/blob/master/Compression.md
- pyarrow `compression`/`compression_level`/`min_compression_savings`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
