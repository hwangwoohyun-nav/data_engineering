# 01. Arrow 메모리 모델

**한 줄 요약**: Arrow Array 는 **연속된 버퍼 몇 개**(validity bitmap, offsets, data) 와 타입/길이/offset 으로 이뤄진 불변 객체다. `slice`·`concat_tables`·numpy 래핑·pandas Series 변환은 버퍼를 공유(zero-copy) 하고, compute·`combine_chunks`·null 이 있는 numpy 변환·DataFrame 블록 통합은 새 버퍼를 만든다. Parquet 을 읽은 결과가 이 구조로 올라오므로, 어디서 복사가 생기는지가 곧 메모리 비용이다.

## 핵심 개념
- **버퍼 레이아웃** (https://arrow.apache.org/docs/format/Columnar.html). `arr.buffers()` 로 본다:
  - 고정폭(int64 등): `[validity, data]`. null 이 하나도 없으면 validity 는 `None`. null 자리도 data 에 8 바이트를 차지한다 (4 개 중 1 개 null 이면 `nbytes == 33`).
  - validity bitmap 은 LSB 부터 i 번째 원소, 1 = valid. `[1, 2, None, 4]` → `0b1011`.
  - 가변폭 `string`: `[validity, int32 offsets(n+1), data]`. 값 i 는 `data[offsets[i]:offsets[i+1]]`. null 은 offset 이 같을 뿐이다. `large_string` 은 int64 offsets.
  - `string_view`: 값마다 16 바이트 view. 12 바이트 이하는 view 안에 **인라인**(데이터 버퍼 0 바이트), 더 길면 4 바이트 prefix + (버퍼 번호, 오프셋) 으로 데이터 버퍼를 가리킨다.
  - `bool` 은 비트 패킹(1000 개 = 125 바이트).
  - `list<T>`: `[validity, int32 offsets]` + 자식 values 배열(평탄). **빈 리스트와 null 은 둘 다 offset 차이가 0** 이고 validity 비트로만 구분한다.
  - `struct`: 자기 validity + 자식 배열들. 부모가 null 이어도 자식에는 자리가 있고(값 0/"" 같은 임의 값) 부모 비트맵이 결정한다.
  - `dictionary<int32, string>`: 자기 버퍼는 인덱스뿐이고 dictionary 배열을 따로 가진다 (Parquet dictionary 인코딩과 05장에서 대응).
- **불변**: 원소 대입은 `TypeError`. `pc.add`/`pc.filter` 등 compute 는 항상 새 버퍼를 만든다. `arr.view(type)` 은 같은 바이트를 다른 타입으로 해석한다 (int64 1 → double `5e-324`).
- **zero-copy 인 것**: `slice`(offset 만 바뀌고 버퍼 주소 동일, `nbytes` 는 참조하는 바이트만), `Table.slice`, `concat_tables`(청크 목록을 이어 붙임), numpy 배열 래핑(`pa.array(np_arr)` 은 메모리 풀 할당 0, numpy 메모리를 그대로 참조), `Array.to_pandas()`(Series), `Table.from_pandas` 의 숫자 열, `to_numpy(zero_copy_only=True)`(null 없을 때).
- **복사인 것**: `combine_chunks`(새 버퍼 하나), null 이 있는 `to_numpy`(float64 + NaN), **`Table.to_pandas()` 기본**(같은 dtype 열들을 2D 블록 하나로 통합하므로 복사; `split_blocks=True` 를 주면 열마다 블록이라 zero-copy 가능하고 `zero_copy_only=True` 가 통과한다).
- **ChunkedArray / RecordBatch / Table**: RecordBatch 의 열은 `Array`, Table 의 열은 `ChunkedArray`(여러 Array). Parquet row group 마다 배치가 하나씩 나오므로 `read_table` 결과는 보통 청크가 여러 개다.
- **메모리 풀**: `pa.total_allocated_bytes()` 는 Arrow 풀에서 할당한 양이다 (backend `mimalloc`). 파이썬 리스트에서 만든 int64 10 만 개 = 정확히 800,000 바이트, `del` 하면 즉시 0. numpy 를 감싼 배열은 풀에 안 잡힌다 (foreign buffer).
- `to_pandas(self_destruct=True)` 는 변환하면서 Arrow 쪽 참조를 버려 메모리 피크를 줄이는 옵션이고, 그 뒤 테이블을 만지면 **세그폴트**(SIGSEGV, 종료 코드 -11) 다.
- 파이썬 값에서의 타입 추론: int → `int64`, float → `double`, str → `string`, bytes → `binary`, datetime → `timestamp[us]`(tz 있으면 `tz=UTC`), date → `date32`, dict → `struct`, list → `list`.

## 헷갈렸던 점 / 함정
- `buffers()` 에서 크기 0 인 버퍼는 파이썬에서 falsy 라 `b.size if b else None` 같은 코드가 `None` 으로 잘못 보인다. `is not None` 으로 가린다.
- `pa.table({...}).to_pandas()` 의 복사는 null 과 무관하게 "블록 통합" 때문이다. 메모리를 아끼려면 `split_blocks=True`(+ `self_destruct=True`) 또는 `types_mapper=pd.ArrowDtype`(pandas 가 Arrow 배열을 그대로 품는다, dtype `int64[pyarrow]`).

## 오해 → 실제
- **오해**: `Table.to_pandas()` 는 null 이 없는 int64 열이면 zero-copy 일 것이다.
  **실제**: 기본값은 같은 dtype 열들을 하나의 2D 블록으로 합치며 복사한다(`df._mgr.nblocks == 1`, `shares_memory` False). `zero_copy_only=True` 는 "Cannot do zero copy conversion into multi-column DataFrame block" 으로 거부되고, `split_blocks=True` 를 같이 줘야 통과한다. `test_pandas_conversion_copy_semantics`.
- **오해**: `string_view` 도 `string` 처럼 데이터 버퍼에 문자열이 있을 것이다.
  **실제**: 12 바이트 이하 문자열은 16 바이트 view 안에 인라인되고 데이터 버퍼는 0 바이트다. 13 바이트부터 데이터 버퍼에 들어간다. `test_string_view_inlines_short_strings`.
- **오해**: `pa.array(numpy_array)` 도 Arrow 메모리 풀에서 할당될 것이다.
  **실제**: numpy 버퍼를 그대로 참조해 `total_allocated_bytes` 증가가 0 이다. 풀 수치는 Arrow 가 직접 할당한 것만 센다. `test_numpy_wrapping_is_zero_copy_and_not_counted_in_pool`.

## 대응 테스트
- [tests/test_01_arrow_memory.py](../tests/test_01_arrow_memory.py)

## 참고
- Arrow Columnar Format: https://arrow.apache.org/docs/format/Columnar.html
- 메모리와 I/O: https://arrow.apache.org/docs/python/memory.html
- pandas 변환: https://arrow.apache.org/docs/python/pandas.html
