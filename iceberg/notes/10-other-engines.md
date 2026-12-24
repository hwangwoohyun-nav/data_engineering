# 10. 다른 엔진에서 읽기

한 줄 요약: Iceberg 테이블은 **metadata.json 경로 하나**만 알면 어느 엔진이든 읽는다. pyiceberg 의 `StaticTable`, polars 의 `scan_iceberg`, DuckDB 의 `iceberg_scan` 모두 카탈로그 없이 그 파일에서 출발하고, 스냅샷·통계·삭제(재작성) 를 똑같이 해석한다.

## 핵심 개념

- **StaticTable.from_metadata(metadata.json)**: 카탈로그 없이 읽기 전용. 스냅샷 목록, 타임 트래블 전부 된다. 쓰기는 커밋할 곳이 없어 실패.
- **pyiceberg 변환**: `scan().to_pandas() / to_polars() / to_duckdb("뷰이름") / to_arrow_batch_reader()`. 전부 pyiceberg 가 arrow 로 읽은 뒤 넘기는 것이라 필터/프로젝션은 `scan(row_filter, selected_fields)` 에서 한다.
- **polars `pl.scan_iceberg(Table 또는 metadata.json 경로, snapshot_id=)`**: LazyFrame. 필터·프로젝션을 pyiceberg 스캔으로 내려보낸다(`use_pyiceberg_filter=True`). `from_snapshot_id_exclusive` 로 증분도 된다.
- **DuckDB `iceberg_scan('<metadata.json>')`, `iceberg_snapshots(...)`**: `INSTALL iceberg; LOAD iceberg;` 가 필요하다 (인터넷). `snapshot_from_id=` 로 타임 트래블. 테이블 **디렉터리**만 주면 어느 metadata.json 이 현재인지 알 수 없어 실패한다 — DuckDB 는 `metadata/version-hint.text` 를 찾는데 pyiceberg 는 그 파일을 쓰지 않는다 (Hadoop 카탈로그 관례). 디렉터리로 열고 싶으면 `version-hint.text` 에 현재 버전 번호를 써 두거나 REST 카탈로그에 붙인다 (11장).
- **incremental_append_scan(from_snapshot_id_exclusive=, to_snapshot_id_inclusive=)**: 그 구간의 **append 스냅샷이 추가한 파일**만 읽는다. overwrite/delete 스냅샷은 조용히 건너뛴다 — 재작성된 파일을 "새 행" 으로 세지 않고, 나중에 지워진 행도 append 됐던 것이면 포함된다. CDC 가 아니라 "append-only 테이블의 증분 읽기" 용.

## 실습 순서

1. delete 가 섞인 테이블을 `StaticTable` 로 열어 스냅샷·타임 트래블·쓰기 실패 확인.
2. pandas/polars/duckdb/batch reader 변환.
3. `pl.scan_iceberg` 필터·len·snapshot_id·경로.
4. DuckDB 로 metadata.json 읽기, 스냅샷 목록, 디렉터리 실패, 옛 스냅샷.
5. `incremental_append_scan` 구간별 결과와 overwrite 가 낀 경우.

## 헷갈렸던 점 / 함정

- DuckDB 가 재작성(copy-on-write) 결과를 제대로 보는지 — 본다. 현재 스냅샷의 manifest 를 그대로 따르므로 지운 행은 안 나온다 (merge-on-read delete 파일도 DuckDB 는 지원하지만 여기선 안 만들었다).
- `scan().to_duckdb()` 는 DuckDB 확장이 필요 없다 (arrow 등록). `iceberg_scan` 은 확장이 읽는다. 전자는 "pyiceberg 가 읽고 DuckDB 가 질의", 후자는 "DuckDB 가 직접 읽기".
- DuckDB 확장 설치가 오프라인이면 실패하므로 그 테스트들은 skip 되게 했다.

## 오해 → 실제

- 오해: `incremental_append_scan` 구간에 overwrite/delete 스냅샷이 있으면 "append 가 아니다" 라고 거부한다. → 실제: 무시하고 append 스냅샷만 모은다. 결과가 0행이어도 예외는 없다.
- (맞은 예측) DuckDB 는 metadata.json 경로로 읽고 디렉터리로는 못 연다. polars 는 pyiceberg Table 을 그대로 받는다.

## 스스로 답해볼 질문

- 카탈로그 없이 metadata.json 만으로 읽을 수 있나? → 읽기는 된다 (셋 다). "현재" 가 어느 파일인지만 밖에서 알아야 한다. 그 "현재" 를 알려 주는 게 카탈로그.
- 엔진마다 결과가 같은가? → 같은 metadata.json 을 가리키면 같다. 스냅샷 포인터가 다르면 당연히 다르다.
- 증분 처리를 하려면? → append-only 면 `incremental_append_scan`. delete/update 가 섞이면 Iceberg 에는 Delta 의 CDF 같은 변경 피드가 없고(엔진이 스냅샷 차이를 계산), Spark 의 `create_changelog_view` 프로시저를 쓴다.

## 대응 테스트

- [tests/test_10_other_engines.py](../tests/test_10_other_engines.py)

## 참고

- pyiceberg StaticTable / 변환: https://py.iceberg.apache.org/api/#static-tables
- polars scan_iceberg: https://docs.pola.rs/api/python/stable/reference/api/polars.scan_iceberg.html
- DuckDB iceberg 확장: https://duckdb.org/docs/stable/core_extensions/iceberg/overview
- pyiceberg incremental append scan: https://py.iceberg.apache.org/api/#incremental-append-scan
