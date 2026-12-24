# 00. 환경과 카탈로그

한 줄 요약: Iceberg 테이블의 "현재 상태" 는 `metadata.json` 파일 하나가 완전히 기술하고, **카탈로그는 그 파일의 경로(`metadata_location`) 하나만 저장한다.** 커밋이란 새 `metadata.json` 을 쓰고 카탈로그의 포인터를 바꾸는 일이다.

## 환경

- pyiceberg 0.12.0 + pyarrow 27 (`uv sync`). Spark/JVM 없이 Python 만으로 읽고 쓴다.
- 카탈로그는 `SqlCatalog` 로 sqlite 파일 하나 (`sqlite:///.../catalog.db`), warehouse 는 로컬 디렉터리 (`file://.../warehouse`). 테스트마다 `tmp_path` 에 새로 만든다 (`tests/conftest.py` 의 `catalog` 픽스처).
- 새 주제 시작은 `cp -r _template iceberg && rm -rf .venv && uv sync`. 템플릿 venv 가 남아 있으면 pytest 가 그쪽을 가리킨다.

## 핵심 개념

- **카탈로그 (catalog)**: 테이블 이름 → 현재 `metadata.json` 경로 매핑. sqlite 카탈로그의 `iceberg_tables` 테이블 열은 `catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type` 뿐이다. 스키마·파티션·스냅샷은 카탈로그에 없고 전부 `metadata.json` 안에 있다.
- **create_table** 은 `metadata/00000-<uuid>.metadata.json` 하나만 쓴다. 데이터 파일(parquet)도 스냅샷 파일(avro)도 없고 `current-snapshot-id` 는 null 이다.
- **append** 는 새 parquet 을 쓰고 새 `metadata.json`(`00001-...`) 을 쓴 뒤 카탈로그 행의 `metadata_location` 을 바꾼다. 옛 `metadata.json` 은 지우지 않고 `previous_metadata_location` 에 남는다.
- **StaticTable.from_metadata(경로)**: 카탈로그 없이 `metadata.json` 경로만으로 읽기 전용 테이블을 연다. 그 파일에 고정되므로 이후 커밋은 보이지 않고, 커밋할 카탈로그가 없어 쓰기는 실패한다.
- **테이블 디렉터리**: `<warehouse>/<namespace>/<table>/{metadata,data}`.

## 실습 순서

1. `SqlCatalog("learn", uri="sqlite:///...", warehouse="file://...")`, `create_namespace("db")`, `create_table("db.users", schema=Schema(...))`.
2. 디스크에 생긴 파일을 보고(metadata.json 하나) sqlite 를 직접 열어 어떤 열이 있는지 본다.
3. `append(pa.Table)` 뒤 `metadata_location` 과 sqlite 행이 어떻게 바뀌는지 본다.
4. 새 `SqlCatalog` 인스턴스로 `load_table`, `StaticTable.from_metadata` 로 카탈로그 없이 읽기.

## 헷갈렸던 점 / 함정

- **required 열에는 nullable arrow 열을 넣을 수 없다.** `NestedField(..., required=True)` 인 `id` 에 기본 `pa.array` (nullable) 를 append 하면 `ValueError: Mismatch in fields: 1: id: required long / 1: id: optional long` 으로 거부된다. arrow 스키마를 `pa.field("id", pa.int64(), nullable=False)` 로 만들어야 한다 (`conftest.rows`). 반대로 optional 열에 non-nullable 을 넣는 건 된다.
- 카탈로그 uri 의 sqlite 파일과 warehouse 는 아무 관계가 없다. 카탈로그를 잃으면 디렉터리에 `metadata.json` 이 여러 개 남는데 어느 것이 현재인지는 파일 이름 번호로 짐작할 수밖에 없다 (register_table 로 다시 등록 가능).
- `StaticTable` 은 스냅샷처럼 "읽는 시점에 고정" 된다. 최신을 보려면 다시 열어야 한다.

## 오해 → 실제

- 오해: 테이블 디렉터리는 Spark/Hive 처럼 `<warehouse>/<ns>.db/<table>` 일 것이다. → 실제: pyiceberg 의 SqlCatalog 는 `<warehouse>/<ns>/<table>` 이다. `.db` 접미사는 Hive 메타스토어 관례이지 Iceberg 스펙이 아니다.
- 오해: append 할 때 arrow 테이블의 열 이름/타입만 맞으면 된다. → 실제: nullability 까지 Iceberg 스키마와 호환돼야 한다 (required ← nullable 은 거부).

## 스스로 답해볼 질문

- 카탈로그가 저장하는 것은 정확히 무엇인가? → `metadata_location` (현재 `metadata.json` 경로) 하나. 그래서 "커밋 = 포인터 교체".
- 카탈로그 없이 디렉터리만으로 테이블을 열 수 있나? → 읽기는 `StaticTable.from_metadata` 로 가능. 쓰기는 포인터를 바꿔 줄 카탈로그가 필요해 불가.
- create_table 직후 데이터 파일이 있나? → 없다. 스냅샷도 없다 (`current_snapshot() is None`).

## 대응 테스트

- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고

- pyiceberg 시작: https://py.iceberg.apache.org/
- 카탈로그 설정 (sql/rest/hive/glue): https://py.iceberg.apache.org/configuration/#catalogs
- Iceberg 스펙 — Table Metadata: https://iceberg.apache.org/spec/#table-metadata
- Iceberg 스펙 — Catalog (atomic swap of metadata location): https://iceberg.apache.org/spec/#overview
