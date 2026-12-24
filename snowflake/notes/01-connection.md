# 01. 연결과 세션 컨텍스트

**한 줄 요약**: 연결은 `connect(account, user, 인증, role, warehouse, database, schema)` 이고, 그 값들이 세션의 **컨텍스트**(`CURRENT_*()`) 가 된다. 객체 이름은 `db.schema.object` 3단계이며 따옴표 없는 식별자는 **대문자** 로 저장된다. 연결 정보는 `connections.toml` 에 두고 `connection_name` 으로 고를 수 있다.

## 핵심 개념
- **세션 컨텍스트**: `database`/`schema` 를 connect 에 주면 서버 세션의 현재 DB/스키마가 되고 `conn.database`/`conn.schema` 속성에도 비친다. `USE SCHEMA x` 를 실행하면 서버뿐 아니라 커넥션 속성도 갱신된다 (커넥터가 응답의 session info 를 반영). 소문자로 `database="learn_01"` 을 줘도 식별자 규칙대로 `LEARN_01` 이 된다.
- **식별자 규칙**: 따옴표 없는 이름은 대문자로 저장·비교된다 (`lower_t` == `LOWER_T` == `Lower_T`). `"Mixed"` 처럼 따옴표를 치면 대소문자가 보존되고 **영원히** 따옴표가 필요하다 (`Mixed`, `"mixed"` 로는 못 찾음). 결과 열 이름도 같다: `as a` → `A`, `as "b"` → `b`. pandas/BI 도구에서 열 이름이 전부 대문자로 보이는 이유.
- **3단계 이름**: `db.schema.table` 로 현재 컨텍스트와 무관하게 아무 DB 나 읽는다. `schema.table` 두 부분은 현재 DB 기준. 운영에서는 현재 컨텍스트에 기대지 말고 완전한 이름을 쓰는 편이 안전하다.
- **connections.toml** (`$SNOWFLAKE_HOME/connections.toml`, 기본 `~/.snowflake/`): 섹션 이름이 곧 연결 이름이다 (`[learn]`). `connect(connection_name="learn")` 으로 고르고, 같은 키를 인자로 주면 **인자가 이긴다**. 인자 없이 `connect()` 하면 `default` 섹션을 찾고, `SNOWFLAKE_DEFAULT_CONNECTION_NAME` 환경변수로 다른 섹션을 기본으로 지정한다. `connections_file_path=Path(...)` 로 파일을 직접 지정할 수도 있다. 파일 권한은 0600 이어야 경고가 없다.
- **인증 종류** (이 장에선 password 만 썼다): `password`, `private_key_file`(키 페어), `authenticator="externalbrowser"`(SSO), OAuth. 12장 `.env` 는 password 또는 `SNOWFLAKE_PRIVATE_KEY_FILE`.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_01_connection.py -v
mkdir -p /tmp/sfhome && cat > /tmp/sfhome/connections.toml <<'T'
[learn]
host = "127.0.0.1"
port = 64616
protocol = "http"
account = "fakesnow"
user = "fake"
password = "snow"
database = "LEARN_01_TOML"
schema = "PUBLIC"
T
chmod 600 /tmp/sfhome/connections.toml
uv run fakesnow -s -p 64616 &
SNOWFLAKE_HOME=/tmp/sfhome uv run python -c "
import snowflake.connector
c = snowflake.connector.connect(connection_name='learn')
print(c.cursor().execute('select current_database()').fetchone())"
```

## 헷갈렸던 점 / 함정
- **`SNOWFLAKE_HOME` 은 import 시점에 읽힌다** (`snowflake/connector/constants.py` 의 `CONNECTIONS_FILE`). 이미 import 한 프로세스에서 환경변수를 바꿔도 경로는 그대로다. 테스트는 새 프로세스로 돌렸다.
- `connections_file_path` 는 `pathlib.Path` 여야 한다. `str` 을 주면 `AttributeError: 'str' object has no attribute 'exists'`.
- `connections.toml` 의 섹션은 `[learn]` 이다. Snowflake CLI 의 `config.toml` 은 `[connections.learn]` 이라 섞어 쓰기 쉽다 (10장).
- `connections_file_path` 를 한 번 주면 프로세스 전역 `CONFIG_MANAGER` 의 경로가 바뀐다. 같은 프로세스의 다음 `connect()` 도 그 파일을 본다.
- fakesnow 기준: 없는 DB 에 `USE DATABASE` 를 하면 Snowflake 의 `ProgrammingError` 가 아니라 DuckDB 의 `CatalogException` 이 그대로 올라온다. 에러 타입을 assert 하는 테스트는 실 계정에서 다시 확인해야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `connections.toml` 도 CLI 처럼 `[connections.learn]` 형식이다.
  **실제**: `[learn]`. `[connections.learn]` 으로 쓰면 `known ones are ['connections']` 라며 못 찾는다. (`test_connection_name_loads_connections_toml_and_kwargs_override_it`)
- **오해**: 테스트에서 `monkeypatch.setenv("SNOWFLAKE_HOME", ...)` 하면 그 다음 `connect(connection_name=)` 이 새 파일을 본다.
  **실제**: 경로는 import 때 굳는다. `known ones are []`. (`test_snowflake_home_is_read_at_import_time`)
- 맞은 예측: 따옴표 없는 식별자는 대문자, `"lower_t"` 로는 못 찾음, 소문자 connect 인자도 대문자 컨텍스트, `USE SCHEMA` 뒤 `conn.schema` 갱신, toml 보다 인자가 우선, `SNOWFLAKE_DEFAULT_CONNECTION_NAME` 으로 기본 연결 선택.

## 스스로 답해볼 질문
1. 팀원이 `create table "events"` 로 만든 테이블을 dbt 모델에서 `ref` 없이 직접 쓰려면 어떻게 적어야 하나?
2. CI 와 로컬에서 같은 코드가 다른 계정에 붙게 하려면 `connections.toml` 과 환경변수 중 무엇을 어떻게 쓰나?
3. `connect(database=...)` 없이 연결하고 바로 `select * from t` 를 하면 무슨 일이 생기나?

## 대응 테스트
- [tests/test_01_connection.py](../tests/test_01_connection.py)

## 참고
- 커넥터 연결과 `connections.toml`: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect#connecting-using-the-connections-toml-file
- 식별자 요구사항 (대소문자, 따옴표): https://docs.snowflake.com/en/sql-reference/identifiers-syntax
- 객체 이름 해석 (db.schema.object): https://docs.snowflake.com/en/sql-reference/name-resolution
- 세션 컨텍스트 함수 `CURRENT_DATABASE` 등: https://docs.snowflake.com/en/sql-reference/functions-context
- `USE SCHEMA`: https://docs.snowflake.com/en/sql-reference/sql/use-schema
