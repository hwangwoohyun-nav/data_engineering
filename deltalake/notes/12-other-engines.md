# 12. 다른 엔진에서 읽기: polars, DuckDB, pandas

**한 줄 요약**: Delta 는 라이브러리가 아니라 **디렉터리 규약** 이다. 같은 폴더를 delta-rs(`DeltaTable`), polars(`scan_delta`/`read_delta`), DuckDB(`delta_scan`), pandas(`to_pandas`) 가 각자 읽고, 파티션 pruning·타임 트래블·Deletion Vector 까지 모두 같은 로그를 해석해 같은 답을 낸다. polars 의 `write_delta` 는 안에서 delta-rs 를 쓴다.

## 핵심 개념
- **polars**: `pl.scan_delta(path)` 는 LazyFrame → 필터를 밀어 내려 파티션/통계 skipping 을 받는다. `pl.read_delta(path, version=0)` 타임 트래블. `df.write_delta(path, mode="append")` 쓰기(history 의 `clientVersion` 이 `delta-rs.py-1.7.0`).
- **DuckDB**: `INSTALL delta; LOAD delta;` 뒤 `delta_scan('path')`. delta-kernel-rs 기반의 별도 구현이라 delta-rs 가 아니다. 그런데도 DV 테이블을 8행으로 읽는다 = 프로토콜을 따로 구현해도 같은 답.
- **pandas**: delta-rs 의 `DeltaTable.to_pandas()`. pandas 3 에서 문자열은 `StringDtype`, timestamp 는 `datetime64[us]`.
- **타입 매핑**: 같은 `string` 열이 datafusion 은 `string_view`, polars 는 `String`, DuckDB 는 `VARCHAR`. 값은 같고 타입 이름만 다르다. 엔진 간 결과를 비교할 때는 값으로 비교.
- **엔진 선택**: 탐색/SQL 은 DuckDB, 변환 파이프라인은 polars, 쓰기·DML·OPTIMIZE·VACUUM 은 delta-rs(polars write 는 append/overwrite 만).
- **버전**: polars 2.2.0, duckdb 2.0.1, pandas 3.1.2 (uv.lock 고정). DuckDB delta 확장은 첫 `INSTALL` 때 내려받는다(네트워크 필요, `~/.duckdb/extensions` 캐시).

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_12_other_engines.py -v
uv run python -c "
import polars as pl, duckdb
print(pl.read_delta('tests/fixtures/table-with-dv-small').height)
con = duckdb.connect(); con.execute('INSTALL delta; LOAD delta;'); print(con.execute(\"select count(*) from delta_scan('tests/fixtures/table-with-dv-small')\").fetchall())"
```

## 헷갈렸던 점 / 함정
- polars 의 `write_delta` 는 pyarrow 없이 polars → arrow 로 넘기므로 **열 타입을 맞춰야** 한다(05장 SchemaMismatchError). timestamp 열을 null 로 채울 때 `pl.lit(None).cast(pl.Datetime("us"))` 처럼 단위까지 맞춘다.
- DuckDB 는 `delta_scan` 에 **디렉터리 경로** 를 준다. `*.parquet` glob 으로 읽으면 Delta 가 아니라 parquet 직접 읽기라 01장의 "overwrite 된 옛 파일" 과 07장의 "DV 로 지운 행" 이 그대로 보인다. 가장 흔한 사고.
- polars `scan_delta` 는 `collect_schema()` 가 파티션 열도 보통 열로 보여 준다. 파티션 여부는 폴더 구조나 delta-rs `metadata().partition_columns` 로 본다.
- DuckDB `explain` 에는 Delta 파일 수가 안 나와서 pruning 을 DuckDB 쪽에서 직접 증명하기 어렵다. 테스트는 결과 값만 확인한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: DuckDB 는 자체 구현이라 Deletion Vector 테이블은 못 읽거나 10행을 돌려준다.
  **실제**: 8행. polars, delta-rs 와 같다. (`test_every_engine_honours_deletion_vectors`)
- **오해**: polars 로 쓴 테이블은 polars 전용이다.
  **실제**: delta-rs 가 그대로 읽고 history 에 delta-rs 클라이언트로 남는다. (`test_polars_writes_a_table_that_delta_rs_reads`)
- **오해**: 엔진마다 문자열 타입 이름이 다르면 호환 문제다.
  **실제**: 표현(string_view / String / VARCHAR)만 다르고 값은 같다. (`test_string_types_differ_per_engine_but_values_agree`)

## 스스로 답해볼 질문
1. DuckDB 가 Delta 테이블에 `INSERT` 할 수 있나? 못 한다면 어떤 조합으로 "DuckDB 로 변환 → Delta 에 쓰기" 를 하나?
2. polars 의 `scan_delta` 에 `pl.col("ts") > ...` 필터를 주면 04장의 min/max 통계가 쓰이나? 확인하려면 무엇을 보나?
3. Spark 가 쓴 테이블(DV, column mapping 등 feature)을 polars/DuckDB 가 못 읽는 경우는 어떤 feature 일 때인가?

## 대응 테스트
- [tests/test_12_other_engines.py](../tests/test_12_other_engines.py)

## 참고
- polars `scan_delta` / `read_delta` / `write_delta`: https://docs.pola.rs/api/python/stable/reference/api/polars.scan_delta.html , https://docs.pola.rs/api/python/stable/reference/api/polars.DataFrame.write_delta.html
- DuckDB Delta extension: https://duckdb.org/docs/stable/core_extensions/delta
- delta-rs 와 다른 라이브러리 통합: https://delta-io.github.io/delta-rs/integrations/delta-lake-polars/ , https://delta-io.github.io/delta-rs/integrations/delta-lake-pandas/
