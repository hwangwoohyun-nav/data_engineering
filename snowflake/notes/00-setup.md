# 00. 환경: 커넥터, CLI, fakesnow

**한 줄 요약**: Snowflake 는 서버를 로컬에 띄울 수 없는 SaaS 다. 그래서 클라이언트(커넥터·Snowpark·CLI·dbt) 는 진짜를 쓰고, 서버는 fakesnow(DuckDB + sqlglot) 가 **in-process patch** 또는 **HTTP 서버** 로 흉내낸다. `connect()` 는 생성 시점에 HTTP 로그인 요청을 보내므로 서버가 없으면 그 자리에서 실패한다.

## 핵심 개념
- **클라이언트 스택**: `snowflake-connector-python`(DB-API 커넥터, 모든 것의 바닥) → `snowflake-snowpark-python`(DataFrame API, 커넥터 위) / `dbt-snowflake`(커넥터 위) / Snowflake CLI `snow`(자기 venv 안에 커넥터+Snowpark 를 `==` 로 고정해 들고 다님). 커넥터 버전을 4.8.1 로 둔 이유: Snowpark 1.60 이 `<5.0.0` 을 요구한다.
- **연결 = HTTP**: 커넥터는 `https://<account>.snowflakecomputing.com/session/v1/login-request` 로 POST 해 세션 토큰을 받고, 쿼리는 `/queries/v1/query-request` 로 보낸다. `host`/`port`/`protocol` 파라미터로 엔드포인트를 바꿀 수 있어서 fakesnow 서버(`http://127.0.0.1:<port>`) 에 그대로 붙는다. 서버가 없으면 `OperationalError 250001 Could not connect to Snowflake backend after 2 attempt(s)`.
- **fakesnow 두 모드**:
  - `fakesnow.patch()`: 같은 프로세스의 `snowflake.connector.connect` 를 `FakeSnowflakeConnection` 으로 바꾼다. 네트워크 없음, 빠름. patch 하나가 DuckDB in-memory 하나를 가지므로 같은 patch 안의 연결들은 데이터를 공유하고, patch 를 벗어나면 사라진다 (`db_path=` 로 영속 가능). 서브프로세스/다른 언어/Snowpark 에는 안 먹는다.
  - `fakesnow.server()`: Snowflake REST 프로토콜을 흉내내는 HTTP 서버(uvicorn). **진짜** 커넥터가 붙으므로 `snow` CLI, dbt, Snowpark, Java/Go 드라이버, SQL API v2(`/api/v2/statements`) 도 쓸 수 있다. pytest 플러그인 `fakesnow.fixtures` 의 `fakesnow_server` 픽스처가 connection kwargs(`host/port/protocol/user/password/account`) 를 준다.
- **이 주제의 fixture 구조** (`tests/conftest.py`): `fake`(모듈 스코프 patch) → `conn`(모듈 전용 DB `LEARN_NN.PUBLIC`, fakesnow 가 connect 시 DB/스키마를 만들어 준다) → `cur`. patch 를 세션 스코프로 두지 않는 이유: 10~11장은 진짜 커넥터로 HTTP 서버에 붙어야 한다. 12장의 `real_conn` 은 `.env` 가 없으면 skip.
- **fakesnow 의 한계** (README 표 참고): 웨어하우스, Time Travel, `UNDROP`, Stream/Task, RBAC, 프로시저, `qmark` 바인딩, `LAST_QUERY_ID`/`RESULT_SCAN`, `GET_DDL`, `ALTER SESSION`. 그리고 Snowflake 보다 **관대** 하다 — fakesnow 에서 통과한 SQL 이 Snowflake 에서 깨질 수 있으니 노트는 공식 문서와 대조한다.

## 실습 순서
```bash
cd snowflake && uv sync && uv tool install snowflake-cli==3.36.0
uv run pytest tests/test_00_setup.py -v
uv run python -c "
import fakesnow, snowflake.connector
with fakesnow.patch():
    c = snowflake.connector.connect(user='u', password='p', account='a', database='D', schema='S')
    print(c.cursor().execute(\"select current_database(), 'hello'\").fetchone())"
uv run fakesnow -s -p 64616 &   # HTTP 서버. snow CLI 는 config.toml 에 protocol = "http" 로 붙는다 (10장)
```

## 헷갈렸던 점 / 함정
- `connect()` 는 **lazy 가 아니다**. 객체를 만드는 순간 로그인 요청을 보낸다. 테스트에서 `login_timeout`/`network_timeout` 을 작게 주지 않으면 실패까지 오래 기다린다 (기본 login_timeout 60초, 재시도 포함).
- patch 모드에서 `FakeSnowflakeConnection` 은 진짜 연결의 속성을 다 갖고 있지 않다 (`warehouse`, `role`, `_session_parameters` 등 없음). Snowpark `Session.builder.configs({"connection": conn})` 은 그래서 patch 모드에서 실패하고, 서버 모드로 붙여야 한다 (09장).
- Snowflake CLI 는 `requests`, `snowflake-snowpark-python` 등을 정확한 버전으로 고정해 어떤 프로젝트 venv 와도 거의 충돌한다. `uv tool install` 로 격리해 설치한다.
- fakesnow 의 `NUMBER(38,0)` 은 DuckDB `BIGINT` 다. 19자리를 넘는 정수는 Snowflake 에선 되지만 fakesnow 에선 `100035 Conversion Error`.

## 오해 → 실제 (테스트로 확인)
- **오해**: 존재하지 않는 account 로 `connect()` 하면 DNS 가 안 풀려 `OperationalError` 가 난다.
  **실제**: `*.snowflakecomputing.com` 은 와일드카드 DNS 라 풀리고, Snowflake 엣지가 로그인 요청에 **404** 를 돌려줘 `HttpError 290404` 가 난다. DNS 수준이 아니라 HTTP 수준에서 실패한다. (`test_unknown_account_is_answered_by_snowflake_edge_with_404`)
- **오해**: Snowpark 는 커넥터 위에 있으니 `fakesnow.patch()` 로도 돈다.
  **실제**: patch 가 돌려주는 가짜 연결엔 Snowpark 가 읽는 내부 속성(`_session_parameters`, `_telemetry`) 이 없어 `AttributeError`. 서버 모드에서는 진짜 커넥터라 붙지만, `create_dataframe` 이 쓰는 `?` 바인딩을 fakesnow 가 못 받아 그 메서드는 실패한다 (09장에서 다룬다). (00장 탐침, 09장 테스트로 고정)
- 맞은 예측: 서버 없이 `connect()` 는 즉시 `OperationalError 250001`, patch 안의 두 연결은 같은 데이터, patch 를 나가면 데이터가 사라짐, 서버 모드에서는 `type(conn)` 이 진짜 `SnowflakeConnection`.

## 스스로 답해볼 질문
1. CI 에서 Snowflake 계정 없이 SQL 을 검증하려면 patch 와 서버 중 무엇을 쓰나? dbt 모델도 검증하려면?
2. fakesnow 에서 통과한 `QUALIFY` 쿼리가 Snowflake 에서도 통과한다고 믿어도 되나? 반대 방향은?
3. `connect(host=..., port=..., protocol="http")` 가 열어 주는 다른 용도는? (프록시, 프라이빗 링크)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- Python 커넥터 설치/연결: https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-install , https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect
- 커넥터 `connect()` 파라미터 (`host`, `port`, `protocol`, `login_timeout`, `network_timeout`): https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api#connect
- Snowpark 설치 요구사항: https://docs.snowflake.com/en/developer-guide/snowpark/python/setup
- Snowflake CLI 설치: https://docs.snowflake.com/en/developer-guide/snowflake-cli/installation/installation
- fakesnow: https://github.com/tekumara/fakesnow (patch/server/fixtures, 구현 범위)
