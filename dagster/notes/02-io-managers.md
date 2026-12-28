# 02. Asset 간 데이터 전달과 IO manager (파일/메모리/DuckDB)

**한 줄 요약**: asset 함수의 **반환값을 어디에 저장하고 하류 인자로 어떻게 다시 읽을지** 를 IO manager 가 맡는다. 기본은 인스턴스 `storage/<asset key>` 에 pickle, `DuckDBPandasIOManager` 는 DataFrame 을 DuckDB 테이블로, 커스텀은 `handle_output`/`load_input` 두 메서드. 큰 테이블이나 "SQL 로 직접 만드는 테이블" 은 IO manager 대신 리소스로 직접 쓰고 하류를 `deps` 로 잇는다.

## 핵심 개념

### 세 가지 길
| 길 | 코드 | 언제 |
|---|---|---|
| IO manager | 값 반환 + 하류 인자 | 메모리에 올릴 수 있는 DataFrame/객체, 환경마다 저장소를 바꾸고 싶을 때 |
| 외부 저장소 직접 | `MaterializeResult` 반환 + 리소스로 SQL/API, 하류는 `deps` | 테이블이 크거나 DB 안에서 끝나는 변환 (`sales_by_sql`) |
| asset 하나로 합치기 | 다운로드→압축 해제→적재를 함수 하나에 | 중간 산출물이 "데이터 asset" 이 아니라 작업 단계일 때 |

### 기본 `FilesystemIOManager`
- 저장 위치: 인스턴스 `storage/<key 세그먼트...>` (`<home>/storage/ch02_numbers`). op 출력은 `storage/<run_id>/<step>/<output>`. 파티션이 없으면 파일 하나라 **재실행 시 덮어쓴다**.
- ephemeral 인스턴스(`materialize` 에 instance 없음) 는 임시 디렉터리를 쓰고 run 이 끝나면 지운다 → `path` 메타데이터의 파일이 이미 없다. 값이 필요하면 `result.asset_value()` 로 run 안에서 꺼내거나 `instance=` 를 준다.
- run 밖에서 읽기: `Definitions(assets, resources).load_asset_value(key, instance=)` — 같은 IO manager 로 로드하므로 커스텀/DuckDB 도 된다.

### 커스텀 IO manager (`ConfigurableIOManager`)
- 필드가 곧 config (`base_dir: str`). `handle_output(context: OutputContext, obj)` / `load_input(context: InputContext)`.
- context 에서 보이는 것:
  - 출력: `context.asset_key`, `context.definition_metadata`(asset 정의의 `metadata=`), `context.output_metadata`(asset 이 `add_output_metadata` 로 남긴 **런타임 메타데이터**, `MetadataValue` 객체), `context.add_output_metadata()` 로 더 붙이기.
  - 입력: `context.definition_metadata` 는 **하류의 `AssetIn(metadata=)`** 이고 상류 정의 메타데이터는 `context.upstream_output.definition_metadata`. 상류의 런타임 메타데이터는 `upstream_output.output_metadata` 로 **보이지 않는다**(빈 dict, 이벤트 로그에만 있다). `add_input_metadata()` 는 `LOADED_INPUT` 이벤트에 붙는다.
- `handle_output` 호출 규칙: 주석 없는 `return None` 은 Any 타입이라 **None 으로 호출된다**; `-> None`(Nothing) 과 `MaterializeResult` 반환은 호출되지 않는다.
- asset 별 지정 `io_manager_key="json_io"` (없는 키면 로드 시 `DagsterInvalidDefinitionError`), 입력만 바꾸기 `AssetIn(input_manager_key=...)`.
- `InMemoryIOManager` 는 **run 하나 안에서만** 유효 (키가 run_id 포함). 다른 run 의 값을 읽으면 `KeyError`, `load_asset_value` 는 `step_key` 오류. 단위 테스트에서 한 `materialize` 호출 안의 전달에만 쓴다.
- `Output(value, metadata=…)` 로 값과 메타데이터를 같이 돌려줄 수도 있다 (`add_output_metadata` 와 같은 효과).

### `DuckDBPandasIOManager` (dagster-duckdb-pandas)
- 테이블 이름 = key 마지막 세그먼트, 스키마 = `key_prefix` 의 **마지막 세그먼트**(`["s1","s2"]` → `s2`), 없으면 `public`. 정의 메타데이터 `{"schema": ...}` 가 최우선.
- 리소스 설정 `DuckDBPandasIOManager(schema="x")` 를 주면 **key_prefix 를 무시하고 x** 를 쓴다 (문서는 "asset 에 지정이 없을 때만" 이라고 하지만 metadata 만 이긴다). 그래서 02장 리소스는 schema 를 주지 않는다.
- `AssetIn(metadata={"columns": [...]})` 로 필요한 열만 `SELECT`. 하류 인자에 타입 주석이 없어도 DataFrame 으로 로드. DataFrame 이 아닌 출력(int) 은 `does not have a handler for type` 오류.
- materialization 메타데이터: `dagster/row_count`, `dagster/storage_kind: duckdb`, `dataframe_columns`(TableSchema), `Query`, `dagster/table_name`. 재실행은 테이블을 **교체** 한다 (append 아님).
- `DuckDBResource(database=...)` 는 연결만 주는 리소스. 같은 DB 파일을 IO manager 와 공유할 수 있다 (`get_connection()` 컨텍스트).

### Airflow 와 비교
| Airflow | Dagster |
|---|---|
| XCom (작은 값, 백엔드 교체 가능) | IO manager (값 크기 제한 없음, asset 별/입력별 교체) |
| Hook 으로 직접 읽고 쓰기 | 리소스로 직접 읽고 쓰기 + `deps` |
| 태스크 재실행 시 XCom 덮어씀 | 파티션 없는 asset 은 파일/테이블 덮어씀 (파티션은 05장) |

## 헷갈렸던 점 / 함정
- `deps` 를 빼먹어 SQL asset 이 상류보다 먼저 돌면, DuckDB 는 없는 테이블 이름을 **같은 이름의 파이썬 변수**(asset 객체!) 로 바꿔치기(replacement scan) 하려다 `Python Object "clean_sales" of type "AssetsDefinition" ... not suitable for replacement scans` 를 낸다. "테이블 없음" 이 아니라 이 메시지가 나오면 순서를 의심한다 (`test_duckdb_replacement_scan_...`).
- `context.output_metadata` 의 값은 `MetadataValue` 라 json 으로 쓰려면 `.value` 를 꺼낸다 (`Iteration is not allowed on @record IntMetadataValue`).
- DuckDB 파일 이름을 `s.duckdb` 처럼 한 글자로 두면 카탈로그 이름과 스키마 이름이 부딪혀 `Ambiguous reference to catalog or schema` 가 났다. 파일 이름을 스키마와 다르게 짓는다.

## 오해 → 실제
- **오해**: `DuckDBPandasIOManager(schema=...)` 는 asset 에 `key_prefix` 가 없을 때만 쓰이는 기본값이다.
  **실제**: `key_prefix` 가 있어도 리소스의 `schema` 가 이긴다. `metadata={"schema"}` 만 그보다 우선 (`test_duckdb_io_manager_resource_schema_overrides_key_prefix_but_not_metadata`).
- **오해**: `InMemoryIOManager` 객체를 여러 `materialize` 호출에 넘기면 값이 이어진다.
  **실제**: 저장 키에 run_id 가 들어가 다른 run 에선 `KeyError` (`test_in_memory_io_manager_is_scoped_to_one_run`).
- **오해**: `handle_output` 은 값이 None 이면 호출되지 않는다.
  **실제**: 반환 주석이 없으면 Any 타입으로 `None` 이 그대로 넘어온다. `-> None` 으로 써야 건너뛴다 (`test_handle_output_is_called_for_untyped_none_...`).

## 대응 테스트
- [tests/test_02_io_managers.py](../tests/test_02_io_managers.py) — 정의: [src/learn_dagster/defs/02_io_managers/](../src/learn_dagster/defs/02_io_managers/)

## 참고
- IO manager 개요: https://docs.dagster.io/guides/build/io-managers
- 커스텀 IO manager / context 메타데이터: https://docs.dagster.io/guides/build/io-managers/defining-a-custom-io-manager
- asset 간 데이터 전달 세 가지 길: https://docs.dagster.io/guides/build/assets/passing-data-between-assets
- DuckDB 통합: https://docs.dagster.io/integrations/libraries/duckdb , API https://docs.dagster.io/api/dagster/io-managers
