# 00. 환경과 첫 쿼리

**한 줄 요약**: DuckDB 는 서버가 아니라 **프로세스 안에 링크되는 라이브러리** 다. "데이터베이스" 는 in-memory(`connect()`, 이름 `memory`) 이거나 **파일 하나**(헤더 3 개 12 KiB 로 시작, 256 KiB 블록 단위로 큼) 이고, 쓰기는 먼저 `.wal` 로 갔다가 CHECKPOINT 때 본체로 들어간다. 확장은 `~/.duckdb/extensions/v2.0.1/linux_amd64/` 에 받아 두고 쓰는 순간 자동 로드된다. 2.0(2026-10, LTS) 은 PEG 파서·새 저장 포맷·Python API 정리로 1.x 와 눈에 띄게 다르다.

## 핵심 개념

### 서버가 없는 DB 는 어디에 있나
- `duckdb.connect()` → in-memory. `duckdb_databases()` 에 `memory`(사용자), `system`, `temp`(내부) 셋이 보인다. 스필 디렉터리(`temp_directory`) 는 cwd 의 `.tmp`.
- `duckdb.connect("a.duckdb")` → 파일 하나. 빈 DB 는 **12,288 바이트 = 4 KiB 헤더 × 3** (main header + database header 2 개, 더블 버퍼링). `temp_directory` 는 `a.duckdb.tmp`.
- `CREATE TABLE ... AS SELECT range(1000)` 직후 본체 파일은 그대로 12 KiB 이고 `a.duckdb.wal` 이 생긴다. `CHECKPOINT` 하면 WAL 이 사라지고 본체가 12 KiB + **256 KiB × 2**(데이터 블록 1 + 메타데이터 블록 1) 가 된다. `pragma_database_size()` 로 `block_size 262144, total_blocks 2, used 2, free 0` 을 본다 (01장에서 자세히).
- 같은 프로세스에서 같은 파일을 두 번 `connect` 해도 된다 (DuckDB 는 프로세스 안에서 경로별 인스턴스를 공유한다). 다른 프로세스는 06장.

### 파일 헤더에 적힌 것
| 위치 | 내용 | 1.5.6 호환 파일 | 2.0 파일 |
|---|---|---|---|
| main header 8..12 | 매직 `DUCK` | | |
| main header 12 (u64) | version_number | 68 | **999** |
| main header 52 | 쓴 라이브러리 버전 문자열 | `v2.0.1` | `v2.0.1` |
| database header(4096) +48 (u64) | block_alloc_size | 262144 | 262144 |
| +56 | vector_size | 2048 | 2048 |
| +64 | serialization_version | 7 | **69** |

- `storage_compatibility_version` 설정(`connect(config=)` 또는 ATTACH 옵션) 이 이 숫자들을 정한다: `v1.0.0`→(64, 1), `v1.2.0`→(65, 4), `v1.3.0`→(66, 5), `v1.4.0`→(67, 6), `v1.5.x`→(68, 7), `v2.0.x`/`latest`→(999, 69). 기본값 `latest` 는 2.0 포맷이라 **1.x 는 못 연다**: DuckDB 1.5.6 으로 열면 `Trying to read a database file with version number 69, but we can only read versions between 64 and 68` 이다. 옛 버전과 파일을 주고받으려면 `v1.5.6` 처럼 명시한다.

### Python API 세 가지
1. `con.execute(sql, params)` + `fetchone/fetchall/df/arrow` — DB-API 식 커서. 파라미터는 `?`.
2. `con.sql(sql)` → `DuckDBPyRelation`. **lazy**: 만들 때가 아니라 fetch 할 때 실행되고, 또 fetch 하면 또 실행된다 (relation 을 만든 뒤 INSERT 하면 다음 fetch 에 반영). `.filter().project().limit()` 로 체이닝.
3. **replacement scan**: `pd.DataFrame`/arrow/polars 를 담은 **지역 변수 이름** 을 FROM 에 그대로 쓴다 (`select sum(a) from df`). 변수는 duckdb 를 호출한 **그 파이썬 프레임** 에서 찾으므로, 헬퍼 함수 안에서 호출하면 `Table with name df does not exist` 다.
- 모듈 함수 `duckdb.sql()` 은 `duckdb.default_connection()`(프로세스 공용 in-memory) 을 쓴다.

### 확장
- Python 휠에는 `parquet`/`json`/`icu`/`core_functions` 가 **정적으로 링크**(`duckdb_extensions().install_mode = STATICALLY_LINKED`) 돼 있다. 2.0 공지의 "ICU 를 core 에서 뺐다" 는 CLI/라이브러리 빌드 얘기고 휠에는 그대로 들어 있다.
- 나머지(`httpfs`/`ducklake`/`iceberg`/`delta`/`postgres`/`sqlite`/`avro`...) 는 `INSTALL x` 로 `~/.duckdb/extensions/v2.0.1/linux_amd64/x.duckdb_extension` 에 받고(`extension_directory` 가 빈 값이면 거기), `LOAD` 한다. `autoinstall_known_extensions`/`autoload_known_extensions` 가 기본 true 라 `ATTACH ... (TYPE sqlite)` 처럼 **쓰는 순간 알아서 설치·로드** 된다 (이 테스트가 증거: ATTACH 전 `loaded=false`, 후 `true`). 확장 이름과 `duckdb_extensions()` 의 이름이 다른 것: `postgres`→`postgres_scanner`, `sqlite`→`sqlite_scanner`.

### 기본 설정
- `threads` = 코어 수(이 머신 48), `memory_limit`(= `max_memory`) = RAM 의 80 %, `default_block_size` 262144, `preserve_identifier_case` 는 2.0 부터 boolean 이 아니라 `'preserve_case'|'lowercase'|'uppercase'`. 전부 `duckdb_settings()` 에서 보이고 `SET` 으로 바꾼다 (`SET memory_limit='1GB'` 는 `953.6 MiB` 로 표시, GiB 환산).

### 2.0 에서 바뀐 의미 (테스트로 확인한 것)
| 항목 | 1.x | 2.0 | 되돌리는 설정 |
|---|---|---|---|
| `'abc' ~ 'b'` | false (전체 매칭) | **true (부분 매칭)** | `regex_match_operator_semantics='full'` |
| 람다 | `x -> x + 1` | **`lambda x: x + 1`**, 화살표는 `Deprecated lambda arrow` 오류 | `lambda_syntax='enable_single_arrow'` (2.1 에서 제거) |
| `1 // 0`, `1 % 0` | NULL | **오류** (`TRY(1 // 0)` 은 NULL). `1 / 0` 은 여전히 `inf` | `error_on_division_by_zero=false`(deprecated) |
| `2 * 3!` | 720 | **12** (`!` 가 먼저) | |
| `X'0A'` | VARCHAR | **BLOB** | |
| `CREATE TABLE n AS SELECT NULL AS x` | INTEGER | 타입 **`"NULL"`** | `legacy_disable_null_type=true` |
| 트랜잭션 안의 오류 | 카탈로그/문법 오류는 무시 | **어떤 오류든 트랜잭션 무효화** → `Current transaction is aborted (please ROLLBACK)` | `default_transaction_invalidation_policy='SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'` |
| Relation `.fetchone()/.fetchmany()/.execute()` | 있음 | **제거** (`rel.limit(1).fetchall()`, `rel.materialize()`) | |
| `execute()` 결과를 덜 읽은 채 `sql()` 실행 | 됨 | **`ResourceInUseException`** (`con.complete()`/`abort()`/`fetchall()` 또는 다음 `execute()` 가 정리) | |

## 헷갈렸던 점 / 함정
- `con.execute(...).fetchone()` 은 결과를 "끝까지" 읽은 게 아니다. 그 다음 `con.sql(...)` 을 실행하면 ResourceInUse 가 난다. 헬퍼는 `fetchall()` 로 소비하거나 `cursor()` 를 쓴다 (`conftest.one` 이 그렇게 돼 있다).
- replacement scan 의 변수 탐색은 호출 프레임 기준이다. 테스트 안에서 `df` 를 만들고 conftest 의 `q(con, ...)` 로 쿼리하면 못 찾는다.
- 문서의 "storage version 69" 는 main header 의 숫자(999) 가 아니라 database header 의 serialization_version 이다. 1.5.6 의 오류 메시지도 69 를 말한다.

## 오해 → 실제
- **오해**: 2.0 파일의 main header `version_number` 가 문서대로 69 일 것이다.
  **실제**: main header 는 999, database header 의 serialization_version 이 69 다 (`test_file_header_magic_and_storage_version`). 1.x 호환 모드에서는 main header 가 64~68 로 내려간다.
- **오해**: 2.0 공지대로 Python 휠에서도 `icu` 는 별도 확장으로 빠졌을 것이다.
  **실제**: 휠에는 `icu` 가 `STATICALLY_LINKED` 로 들어 있어 LOAD 없이 쓴다 (`test_extensions_static_vs_repository`).
- **오해**: relation 에도 `fetchone()` 이 있다.
  **실제**: 2.0 Python API 에서 제거됐다. `AttributeError: Relations no longer have fetchone(): a relation keeps no result between calls` (`test_three_python_apis`).
- **오해**: `execute().fetchone()` 뒤에 바로 `con.sql(...)` 을 써도 된다.
  **실제**: 미완 결과가 남아 `ResourceInUseException`. `complete()` 로 정리한다 (`test_three_python_apis`).
- **오해**: DataFrame 변수는 연결이 살아 있는 동안 어디서든 FROM 에 쓸 수 있다.
  **실제**: duckdb 를 호출한 프레임의 지역/전역 변수만 보인다 (`test_three_python_apis`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 2.0.0 공지: https://duckdb.org/2026/10/21/announcing-duckdb-200.html
- 마이그레이션 가이드(2.0 변경점): https://duckdb.org/docs/stable/operations_manual/migration.html
- Python 클라이언트: https://duckdb.org/docs/stable/clients/python/overview , relational API https://duckdb.org/docs/stable/clients/python/relational_api
- 확장: https://duckdb.org/docs/stable/extensions/overview , 설정: https://duckdb.org/docs/stable/configuration/overview
- 저장 포맷: https://duckdb.org/docs/stable/internals/storage
