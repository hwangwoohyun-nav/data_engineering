# 05. Dictionary 인코딩

**한 줄 요약**: dictionary 인코딩은 column chunk 마다 **dictionary page**(유일값을 PLAIN 으로 나열) 하나를 두고, 데이터 페이지에는 값 대신 **인덱스**를 `ceil(log2(사전 크기))` 비트의 RLE/bit-packed 하이브리드로 쓴다. 카디널리티가 낮을수록 비트가 적고, 값이 정렬돼 있으면 RLE 런이 되어 거의 0 이 된다. `read_dictionary=` 로 읽으면 Arrow `DictionaryArray` 가 되어 메모리도 아낀다.

## 핵심 개념
- **dictionary page** (`DictionaryPageHeader{num_values, encoding=PLAIN, is_sorted}`): 값을 **처음 본 순서**로 PLAIN 인코딩한다 (`b,a,c,…` → `01000000 62 | 01000000 61 | 01000000 63`). `is_sorted` 는 False. null 은 사전에 들어가지 않는다.
- **데이터 페이지 (RLE_DICTIONARY)** 본문 = `[definition levels (RLE)][비트 폭 1 바이트][RLE/bit-packed 하이브리드 인덱스]`.
  - 하이브리드 런 헤더(varint): 홀수 `(n << 1) | 1` 이면 bit-packed n 그룹(8 값씩), 짝수 `n << 1` 이면 RLE 반복 n 회 + 값.
  - 사전 3 개 → 2 비트, 5 개 → 3 비트, 100 개 → 7 비트. 20,000 행 페이지 크기 ≈ 20000 × 비트 폭 / 8.
  - null 자리는 인덱스가 없다 (definition level 이 0 이면 건너뛴다).
- **row group 마다 사전이 따로**: column chunk 단위이므로 같은 5 개 값이라도 row group 수만큼 dictionary page 가 반복된다. 읽으면 청크(row group)마다 `DictionaryArray` 의 사전이 다를 수 있고, `Table.unify_dictionaries()` 또는 `combine_chunks()` 로 합친다.
- **정렬의 효과**: 카디널리티가 같아도 값이 정렬돼 있으면 인덱스가 긴 RLE 런이 되어 페이지가 수십 바이트 (랜덤 대비 50 배 이상 작다). 주기적 반복(cat0,cat1,…,cat4,cat0,…) 은 런이 아니라서 랜덤과 크기가 같다. → 쓰기 전 저카디널리티 열로 정렬하는 것이 파일 크기에 가장 싸게 먹히는 최적화.
- **fallback**: 사전이 1 MiB(`dictionary_pagesize_limit`) 를 넘으면 그 chunk 의 나머지 페이지는 PLAIN (04장). 그래도 `read_dictionary=["col"]` 로 읽으면 PLAIN 페이지 값까지 사전에 넣어 `DictionaryArray` 로 준다 (20 만 개짜리 사전).
- **Arrow `DictionaryArray` 를 쓰면** 사전 순서가 Arrow 사전 그대로이고(처음 본 순서 아님), `ARROW:schema` 덕에 읽을 때 인덱스 타입(int8) 까지 복원된다. 그냥 `string` 을 쓰고 `read_dictionary` 로 읽으면 인덱스는 int32.
- 숫자도 사전 인코딩된다 (double 1.5/2.5 → 사전 16 바이트 + 1 비트 인덱스).
- 메모리: `k100` 20 만 행을 string 으로 읽으면 1.38 MB, dictionary 로 읽으면 0.80 MB (int32 인덱스 + 작은 사전).

## 헷갈렸던 점 / 함정
- 인덱스 비트 폭은 "값 수" 가 아니라 **사전 크기** 로 정해진다. 페이지마다 다시 계산하지 않고 chunk 의 사전 기준이다.
- 데이터 페이지 첫 바이트들은 definition level 이다. 열이 REQUIRED(non-nullable) 가 아니면 (pyarrow 기본 OPTIONAL) 항상 레벨이 앞에 붙는다.

## 오해 → 실제
- **오해**: cat0~cat4 를 **순환**하는 열은 "규칙적" 이니 랜덤보다 작게 인코딩될 것이다.
  **실제**: RLE 는 같은 값의 연속만 런으로 잡으므로 순환은 랜덤과 크기가 정확히 같다(38,009 바이트). 작아지는 건 정렬된 열뿐이다. `test_index_bits_follow_cardinality_and_runs_follow_order`.

## 대응 테스트
- [tests/test_05_dictionary.py](../tests/test_05_dictionary.py)

## 참고
- Dictionary 인코딩/RLE 하이브리드 명세: https://parquet.apache.org/docs/file-format/data-pages/encodings/#dictionary-encoding-plain_dictionary--2-and-rle_dictionary--8
- pyarrow `read_dictionary`: https://arrow.apache.org/docs/python/generated/pyarrow.parquet.read_table.html
