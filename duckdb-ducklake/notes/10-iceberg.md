# 10. iceberg 확장

**한 줄 요약**: `iceberg` 확장은 Iceberg 테이블을 **metadata.json → manifest list → manifest → parquet** 순서로 읽고, manifest 의 열 통계(lower/upper bound) 로 parquet 을 열기 전에 파일을 거른다(`Total Files Read`). 읽기만이 아니라 2.0 에선 **REST 카탈로그를 ATTACH 하면 CREATE/INSERT/UPDATE/DELETE/MERGE** 가 되고(UPDATE/DELETE 는 positional delete 파일, merge-on-read), 카탈로그 없이도 `COPY ... TO dir (FORMAT iceberg)` 로 새 테이블을 만들 수 있다. 읽기 쪽은 pyiceberg(SqlCatalog) 가 만든 테이블로, 쓰기 쪽은 Apache 의 REST 카탈로그 픽스처(`scripts/up.sh`) 로 확인했고 양쪽 모두 pyiceberg 와 서로 읽힌다.

## 핵심 개념

### 읽기 진입점 (`test_scan_needs_metadata_json_or_version_hint`)
- `iceberg_scan('<table dir>')` 은 `metadata/version-hint.text` 가 있어야 한다. pyiceberg/REST 카탈로그가 만든 테이블엔 힌트 파일이 없으므로 **최신 `metadata.json` 경로** 를 직접 주거나(카탈로그에서 `metadata_location` 을 받아 쓰는 것이 정석), `SET unsafe_enable_version_guessing = true` 로 사전순 마지막 파일을 고르게 한다(커밋 안 된 metadata 를 읽을 수 있어 기본 꺼짐).
- 삭제된 행은 안 보이고(`id=2`), 뒤에 추가한 열 `w` 는 옛 파일에서 NULL. `describe` 에 `id BIGINT, v VARCHAR, w INTEGER`.

### 메타데이터 함수와 시간 여행 (`test_metadata_functions_and_time_travel`)
- `iceberg_snapshots(path)`: sequence_number/snapshot_id/timestamp_ms/manifest_list. `iceberg_metadata(path)`: 최신 스냅샷의 manifest 항목(status ADDED/DELETED, content DATA/DELETE, record_count). pyiceberg 의 `delete` 는 copy-on-write 라 3 행 파일을 DELETED 하고 2 행 파일을 ADDED 했다.
- `iceberg_files(path)`(parquet-arrow 14장의 manifest 열 그대로: `lower_bounds`, `split_offsets`, `readable_metrics`…), `iceberg_column_stats(path)`(파일×열 통계, DELETED 파일도 포함), `iceberg_schemas`, `iceberg_manifests`, `iceberg_history`, `iceberg_refs`, `iceberg_partitions`…
- 시간 여행: `iceberg_scan(path, snapshot_from_id => …)` / `snapshot_from_timestamp => …`(3 → 5 → 4 행). ATTACH 한 테이블은 `FROM t AT (VERSION => id)` / `AT (TIMESTAMP => …)`.

### 파일 프루닝과 메타데이터 전용 count (`test_filter_pushdown_prunes_files_from_manifest_bounds`)
| 쿼리 | 결과 |
|---|---|
| `where id > 3` | `Total Files Read 1`(통계 1..3 파일 skip), 필터가 `ICEBERG_SCAN` 노드에 |
| `where v = 'a'` | 문자열 bound 로도 1 파일 |
| 필터 없는 `count(*)` | **스캔 연산자가 없다** — manifest 의 `record_count` 합으로 답한다 |
| `sum(id)` | 2 파일 다 읽음 |

### 스키마 진화 = field id (`test_schema_evolution_is_by_field_id`)
- pyiceberg 로 `v → name` rename 뒤 DuckDB 는 옛 파일을 새 이름으로 읽는다. `w` 를 지우고 같은 이름으로 다시 추가하면 **새 field id(4)** 라 옛 파일의 `w=7` 이 NULL 로 보인다. `iceberg_schemas()` 에 schema_id 별 (name, field_id, is_current) 가 남는다.

### 카탈로그 없이 테이블 만들기 (`test_copy_to_format_iceberg_creates_table_without_catalog`)
- `COPY (…) TO '<dir>' (FORMAT iceberg)` → `data/*.parquet` + `metadata/<uuid>.metadata.json` + manifest/manifest list avro + **`version-hint.text`**(format-version 2). 그래서 디렉터리만으로 다시 읽힌다. 같은 위치에 두 번 하면 `only creates new tables`(append 불가). pyiceberg 는 `catalog.register_table(name, metadata.json)` 으로 받는다.

### REST 카탈로그 쓰기 (`test_rest_catalog_writes_merge_on_read_and_pyiceberg_reads`)
- `ATTACH 'warehouse' AS ice (TYPE iceberg, URI 'http://127.0.0.1:18189', AUTHORIZATION_TYPE 'none')`. 2.0 은 `URI` 가 정식 이름(`ENDPOINT` 는 deprecated 별칭), 기본 인증은 OAuth2 라 인증 없는 카탈로그엔 `none` 을 꼭 준다.
- 10 행 INSERT → UPDATE 1 → DELETE 2 → MERGE(update 1 + insert 1) 뒤 파일: 데이터 4 개(10, 1, 1, 1 행) + **positional delete 3 개**(1, 2, 1 행). 스냅샷 4 개, `iceberg_refs` 는 `main BRANCH` 하나, 테이블 속성에 `write.parquet.compression-codec=zstd`.
- `AT (VERSION => 첫 스냅샷)` 은 10 행, `CALL iceberg_rollback_to_snapshot('ice.ns.ev', id)` 는 (previous, current) 를 돌려주고 다시 10 행. pyiceberg `RestCatalog` 로 열면 format v2, positional delete 가 적용된 같은 9 행.
- `iceberg_scan()` 으로 연 테이블엔 못 쓴다(커밋할 카탈로그가 없다). 지원 쓰기 목록은 문서대로 CREATE/DROP SCHEMA·TABLE, INSERT, UPDATE, DELETE, MERGE INTO, ALTER TABLE(copy-on-write 모드 테이블은 실패).

## 헷갈렸던 점 / 함정
- REST 픽스처는 웨어하우스가 로컬 `file://` 라 DuckDB(호스트) 와 카탈로그(컨테이너) 가 **같은 절대 경로** 를 봐야 한다. compose 가 `${PWD}/.duckdb-ducklake/iceberg-wh` 를 같은 경로로 마운트하므로 `duckdb-ducklake/` 에서 `scripts/up.sh` 로 띄운다(디렉터리 777, 컨테이너 uid 1000). 메모리 카탈로그라 컨테이너를 내리면 테이블 목록이 사라진다.
- `iceberg_files`/`iceberg_column_stats` 는 경로와 ATTACH 테이블 이름 둘 다 받지만 `file_format` 이 경로 버전은 `PARQUET`, 카탈로그 버전은 `parquet` 로 다르다.
- `iceberg_column_stats` 는 최신 manifest 전부라 DELETED 파일 통계가 섞인다. `status` 로 거른다.

## 오해 → 실제
- **오해**: 테이블 디렉터리만 주면 최신 metadata 를 찾아 읽는다.
  **실제**: version-hint 가 없으면 거부한다. 추측은 `unsafe_enable_version_guessing` (`test_scan_needs_metadata_json_or_version_hint`).
- **오해**: `count(*)` 도 parquet 을 연다.
  **실제**: 필터가 없으면 manifest 의 record_count 로 답하고 스캔 연산자가 없다 (`test_filter_pushdown_prunes_files_from_manifest_bounds`).
- **오해**: MERGE 는 데이터 파일 하나 + delete 파일 하나를 만든다.
  **실제**: matched update 와 not-matched insert 가 각각 데이터 파일을 만들어 데이터 2 + delete 1 이다 (`test_rest_catalog_writes_merge_on_read_and_pyiceberg_reads`).
- **오해**: `COPY TO (FORMAT iceberg)` 는 기존 테이블에 append 한다.
  **실제**: 새 테이블 생성 전용이고 두 번째는 오류 (`test_copy_to_format_iceberg_creates_table_without_catalog`).

## 대응 테스트
- [tests/test_10_iceberg.py](../tests/test_10_iceberg.py) — 마지막 테스트는 `scripts/up.sh` 의 REST 카탈로그(`127.0.0.1:18189`) 가 없으면 skip.

## 참고
- iceberg 확장 개요: https://duckdb.org/docs/stable/core_extensions/iceberg/overview , 옵션: https://duckdb.org/docs/2.0/core_extensions/iceberg/iceberg_options.html , 함수: https://duckdb.org/docs/2.0/core_extensions/iceberg/iceberg_functions.html
- REST 카탈로그 ATTACH: https://duckdb.org/docs/2.0/core_extensions/iceberg/catalogs.html , 쓰기: https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg.html
- 소스: https://github.com/duckdb/duckdb-iceberg , REST 픽스처 이미지: https://hub.docker.com/r/apache/iceberg-rest-fixture
- pyiceberg: https://py.iceberg.apache.org/ (이 레포 `iceberg/` 주제 노트와 비교)
