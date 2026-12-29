# 13. Arrow IPC 와 zero-copy 상호운용

**한 줄 요약**: Arrow IPC 는 메모리 레이아웃(01장) 의 버퍼를 **인코딩 없이 그대로** 메시지로 묶은 것이라 크기가 `Table.nbytes` 와 같고, 파일을 mmap 하면 할당 0 으로 바로 테이블이 된다. Parquet 은 인코딩/압축된 저장 포맷이라 항상 디코딩(복사) 이 따른다. polars·numpy·Arrow-backed pandas 는 같은 버퍼를 공유하고, DuckDB 와 기본 pandas 는 복사한다.

## 핵심 개념
- **스트리밍 포맷**: `[0xFFFFFFFF][int32 메타데이터 길이][flatbuffer Message][본문]` 메시지의 나열. 순서는 `schema` → (`dictionary` …) → `record batch` …, 끝은 길이 0 (`ffffffff 00000000`). 메타데이터/본문은 8 바이트 정렬, 본문은 각 열의 버퍼(validity, offsets, data) 를 64 바이트 정렬로 이어 붙인 것: 400 행 `id/v/s` 배치 본문 = 3200 + 3200 + 1664(offsets 1604 올림) + 1160. `RecordBatch.serialize()` 23,208 B vs `nbytes` 22,900 B — 차이는 flatbuffer 와 패딩뿐.
- **파일 포맷** (= Feather v2, `feather.write_feather` 바이트가 동일): `ARROW1\0\0` + 스트림 메시지 + footer(스키마 + 각 배치의 위치/크기) + `int32 footer 길이` + `ARROW1`. 열 때 footer 만 읽고(338 B), `get_batch(3)` 은 그 배치 바이트만 읽는다. 스트림엔 footer 가 없어 `open_file` 하면 `Not an Arrow file`.
- **IPC vs Parquet 크기** (2M 행, `id/v/s`): IPC 45.8 MB = `nbytes`; Parquet 기본 25 MB; Parquet 인코딩·압축 끄면 45.8 MB(거의 같다). IPC 도 `IpcWriteOptions(compression="zstd")` 로 버퍼 단위 압축은 가능(22.6 MB) 하지만 dictionary/RLE/delta 같은 인코딩과 통계·page index 는 없다. IPC 는 "전송/캐시", Parquet 은 "저장/스캔" 용.
- **mmap zero-copy**: `ipc.open_file(pa.memory_map(path)).read_all()` 은 `total_allocated_bytes` 변화 0, 버퍼는 `is_mutable=False`. `pc.sum` 등 계산을 하면 그때 OS 가 page-in. `pa.OSFile` 로 읽으면 nbytes 만큼 할당, Parquet 은 mmap 해도 디코딩 결과를 새로 만든다. 시간: mmap 0.2 ms < read 5 ms < parquet 15 ms.
- **엔진 간 경계** (Arrow C Data Interface: `__arrow_c_array__`/`__arrow_c_stream__`):
  | 변환 | 복사? |
  |---|---|
  | numpy → `pa.array` (숫자, null 없음) | 없음 (01장) |
  | `pl.from_arrow` / `pa.table(polars_df)` | 없음 — 버퍼 주소 동일 |
  | DuckDB `select … from arrow_table` | 스캔은 그 자리에서, **결과**는 DuckDB 벡터를 새로 만들어 복사. `to_arrow_reader(n)` 배치는 2048 의 배수 |
  | `Table.to_pandas()` | 복사 (`zero_copy_only=True` 는 1 열이라도 "multi-column DataFrame block" 오류). pandas 3 문자열은 `str` dtype |
  | `to_pandas(types_mapper=pd.ArrowDtype)` ↔ `from_pandas` | 없음 — `int64[pyarrow]`, `string[pyarrow]` 로 왕복해도 같은 버퍼 |
- DuckDB `con.execute(...).fetchone()` 뒤 같은 연결로 다른 작업을 하면 `ResourceInUseException`; `con.sql(...)` 관계형 API 를 쓰거나 결과를 끝까지 소비한다. `execute().to_arrow_table()` 은 "extra copy" 경고 → `con.sql().to_arrow_table()`.

## 헷갈렸던 점 / 함정
- IPC 본문 버퍼는 8 이 아니라 64 바이트 경계로 패딩된다 (SIMD 정렬). 바이트 수를 손으로 셀 때 주의.
- "Arrow 파일" (`.arrow`/`.feather`) 과 "Parquet 파일" 은 둘 다 pyarrow 로 읽지만 성격이 반대다: Arrow 파일은 압축률을 포기하고 읽기 비용 0 을, Parquet 은 그 반대를 택한다.

## 오해 → 실제
- **오해**: DuckDB 는 Arrow 를 네이티브로 다루니 결과 테이블도 입력 버퍼를 공유할 것이다.
  **실제**: 입력 스캔만 zero-copy 이고 결과는 새 벡터(주소 다름). `test_zero_copy_boundaries_with_other_engines`.

## 대응 테스트
- [tests/test_13_ipc_interop.py](../tests/test_13_ipc_interop.py)

## 참고
- IPC 포맷 명세: https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc
- Arrow C Data Interface / PyCapsule: https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html
- pandas Arrow 백엔드: https://pandas.pydata.org/docs/user_guide/pyarrow.html
- DuckDB Arrow 연동: https://duckdb.org/docs/stable/guides/python/sql_on_arrow
