# 04. 인코딩

**한 줄 요약**: 인코딩은 압축 **전에** 값을 어떻게 바이트로 늘어놓느냐다. pyarrow 기본은 "모든 열 dictionary(불리언은 RLE), 사전이 1 MiB 를 넘으면 그 열의 나머지 페이지는 PLAIN" 이고, 데이터 성질을 알면 `column_encoding` 으로 DELTA_BINARY_PACKED(정렬 정수 300 배), DELTA_BYTE_ARRAY(공통 접두사 문자열 8 배), BYTE_STREAM_SPLIT(실수, 압축률 개선) 을 고를 수 있다.

## 핵심 개념
- 인코딩 목록 (https://parquet.apache.org/docs/file-format/data-pages/encodings/): PLAIN(0), RLE(3), DELTA_BINARY_PACKED(5), DELTA_LENGTH_BYTE_ARRAY(6), DELTA_BYTE_ARRAY(7), RLE_DICTIONARY(8), BYTE_STREAM_SPLIT(9). 열마다 `ColumnMetaData.encodings`(쓰인 것의 집합) 와 `encoding_stats`(페이지 종류 × 인코딩 × 수) 에 남고, 페이지 헤더에도 각각 적힌다.
- **기본값**: 모든 타입 dictionary (`encodings == {PLAIN, RLE, RLE_DICTIONARY}` — PLAIN 은 dictionary page 의 값 목록, RLE 는 definition level, RLE_DICTIONARY 는 데이터 페이지의 인덱스). boolean 만 값 자체를 RLE. `use_dictionary=False` 면 PLAIN.
- **dictionary fallback**: 사전(dictionary page) 이 `dictionary_pagesize_limit`(기본 1 MiB) 에 닿으면 그 column chunk 의 **남은 페이지는 PLAIN** 으로 쓴다. 20 만 개 유일 int64 는 131,264 개(1,050,112 바이트) 에서 멈추고, 20,000 행 페이지 11 개 중 7 개가 RLE_DICTIONARY, 4 개가 PLAIN 이다. 한도를 64 KiB 로 줄이면 사전 페이지 1 개 뒤 바로 PLAIN. 읽는 쪽은 페이지마다 인코딩을 보므로 섞여 있어도 된다 (05장).
- **정수**: `DELTA_BINARY_PACKED` 는 (블록 256 값, 미니블록 4) 단위로 min delta 와 비트 폭을 적고 델타만 저장한다. 연속 정수는 델타가 전부 같아 비트 폭 0 → 160 만 바이트가 4.8 KB (300 배 이상). 40 비트 랜덤도 PLAIN(8 바이트) 보다 작다(≈41 비트). INT32/INT64 전용.
  - 페이지 바이트: v2 는 `[def levels RLE: c0 b8 02 01][80 02 = 256][04][a0 9c 01 = 20000][00 첫 값][02 = min delta 1][00 00 00 00 비트 폭]…`.
- **문자열**: PLAIN 은 `u32 길이 + 바이트` 반복. `DELTA_LENGTH_BYTE_ARRAY` 는 길이들을 DELTA_BINARY_PACKED 로 몰아 쓰고(4 바이트 길이가 거의 사라짐), `DELTA_BYTE_ARRAY` 는 거기에 앞 값과의 공통 접두사 길이까지 뺀다. `row-00012345` 같은 열은 PLAIN 의 1/8, 랜덤 16진수는 이득이 거의 없다.
- **실수**: `BYTE_STREAM_SPLIT` 은 8 바이트 double 의 k 번째 바이트들끼리 모아 둔다. 크기는 PLAIN 과 **같고**, 지수/부호 바이트가 모여 zstd 압축이 5~8% 좋아진다. float/double/int32/int64/FLBA 전용.
- **불리언**: PLAIN = 비트 패킹(1 비트/값), 기본 RLE 는 런이 없는 랜덤 값이면 PLAIN 보다 조금 크고, 런이 길면 수십 배 작다.
- **제약**: `column_encoding` 은 `use_dictionary=False` 거나 `use_dictionary=[열 목록]` 으로 그 열을 사전에서 빼야 한다. 타입이 안 맞으면 `OSError`(RLE only supports BOOLEAN, DELTA_BINARY_PACKED encoder only supports INT32 and INT64, DELTA_BYTE_ARRAY only supports BYTE_ARRAY…), `RLE_DICTIONARY` 를 직접 주면 "already used by default".
- `use_byte_stream_split=True` 는 dictionary 가 켜진 열에는 **조용히 무시** 된다 (fallback 도 PLAIN). 효과를 보려면 그 열을 사전에서 빼야 한다.

## 헷갈렸던 점 / 함정
- `total_uncompressed_size` 는 값 바이트 + 페이지 헤더 + 레벨이다. "8 바이트 × n" 과 정확히 같지 않고 페이지 수 × 수십 바이트가 더 붙는다.
- 인코딩 선택은 column chunk 가 아니라 **페이지** 단위다. 같은 열 안에 RLE_DICTIONARY 페이지와 PLAIN 페이지가 섞인다.

## 오해 → 실제
- **오해**: `use_byte_stream_split=True` 를 주면 실수 열이 BYTE_STREAM_SPLIT 으로 써질 것이다.
  **실제**: 기본 dictionary 가 우선이라 인코딩 목록에 BYTE_STREAM_SPLIT 이 없다. `use_dictionary=False` 와 같이 줘야 적용된다. `test_use_byte_stream_split_is_ignored_while_dictionary_is_on`.
- **오해**: 불리언 기본 RLE 가 PLAIN 보다 항상 작을 것이다.
  **실제**: 랜덤 불리언은 RLE(bit-packed 런 + 헤더) 가 PLAIN 비트 패킹보다 약간 크다 (26,210 vs 25,500). 런이 있을 때만 이득. `test_boolean_rle_vs_plain_bitpacked`.

## 대응 테스트
- [tests/test_04_encodings.py](../tests/test_04_encodings.py)

## 참고
- 인코딩 명세: https://parquet.apache.org/docs/file-format/data-pages/encodings/
- pyarrow `column_encoding`/`use_byte_stream_split`/`dictionary_pagesize_limit`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
