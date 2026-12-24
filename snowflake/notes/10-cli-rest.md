# 10. Snowflake CLI 와 REST API

**한 줄 요약**: `snow` CLI 는 Python 커넥터를 감싼 도구라 커넥터와 **같은 REST 프로토콜** (`/session/v1/login-request` → `/queries/v1/query-request`) 로 말한다. 그래서 fakesnow 서버에 `protocol = "http"` 로 붙는다. 별도로 **SQL API v2** (`POST /api/v2/statements`, Bearer 토큰) 는 드라이버 없이 HTTP 만으로 쿼리를 보내는 공식 REST 다.

## 핵심 개념
- **설정**: `$SNOWFLAKE_HOME/config.toml` 의 `[connections.<name>]` 섹션 (01장 커넥터의 `connections.toml` 은 `[<name>]` — 파일도 섹션 형식도 다르다). 권한 0600. `snow connection test -c name` 으로 확인, `snow connection list` 는 비밀번호를 `****` 로 가린다. `-c` 를 생략하면 기본 연결(`snow connection set-default`).
- **snow sql**: `-q "..."` 또는 `-f file.sql`. 출력 `--format table|json|csv|tsv`. JSON 은 열 이름을 키로 한 객체 배열이고, 문장이 여러 개면 **문장마다 배열 하나** (`[[...], [...]]`). 템플릿 `<% var %>` 를 `-D var=value` 로 채운다 (환경별 DB 이름 등). 실패하면 exit code 1 + 에러 박스.
- **snow object**: `list table` = `SHOW TABLES` 결과를 JSON 으로, `describe table o` = `DESCRIBE`. 스크립트에서 메타데이터를 읽기 편하다.
- **snow stage**: `copy <local> @st` 가 PUT. 커넥터 PUT 과 달리 **압축하지 않고** 올린다 (`target_compression: NONE`). `list-files @st` 가 LIST.
- **커넥터/CLI 의 프로토콜** (requests 로 재현): ① `POST /session/v1/login-request?databaseName=&schemaName=` 에 `{"data": {ACCOUNT_NAME, LOGIN_NAME, PASSWORD, CLIENT_APP_ID, SESSION_PARAMETERS}}` → `token`, `masterToken`, `sessionId`, `parameters`. ② `POST /queries/v1/query-request?requestId=<uuid>` 에 헤더 `Authorization: Snowflake Token="<token>"`, 본문 `{"sqlText": ..., "sequenceId": n}` → `rowtype`(열 메타), `queryResultFormat: "arrow"`, `rowsetBase64`(Arrow 스트림), `queryId`. 02장에서 본 `description`/`sfqid`/Arrow 결과가 여기서 온다.
- **SQL API v2**: `POST /api/v2/statements` 본문 `{"statement", "database", "schema", "warehouse", "bindings": {"1": {"type": "FIXED", "value": "7"}}}`, 헤더 `Authorization: Bearer <JWT/OAuth>`. 응답 `statementHandle`, `resultSetMetaData.rowType`, `data` — **값은 전부 문자열** (`"1"`), 타입은 메타로 판단. `GET /api/v2/statements/<handle>` 로 상태/결과 재조회 (비동기 실행·페이지 파티션). Bearer 가 없으면 401, SQL 에러는 422 + `code`/`sqlState`. 드라이버를 못 쓰는 환경(서버리스, 다른 언어, webhook) 용.

## 실습 순서
```bash
cd snowflake && uv run pytest tests/test_10_cli_rest.py -v
uv run fakesnow -s -p 64616 &
mkdir -p /tmp/snowhome && cat > /tmp/snowhome/config.toml <<'T'
[connections.fakesnow]
host = "127.0.0.1"
port = 64616
account = "fakesnow"
user = "fake"
password = "snow"
protocol = "http"
database = "D"
schema = "S"
T
chmod 600 /tmp/snowhome/config.toml
SNOWFLAKE_HOME=/tmp/snowhome snow sql -c fakesnow -q "select 1 as a" --format json
curl -s -X POST http://127.0.0.1:64616/api/v2/statements -H 'Authorization: Bearer x' -H 'Content-Type: application/json' -d '{"statement": "select 1 as a"}'
```

## 헷갈렸던 점 / 함정
- CLI 는 호출마다 로그인부터 하므로 느리다 (여기선 호출당 ~5초). 반복 작업은 `-f` 로 묶거나 커넥터를 쓴다.
- `config.toml` 의 `[connections.x]` 와 커넥터 `connections.toml` 의 `[x]` 를 섞으면 "known ones are ['connections']" (01장).
- SQL API v2 의 숫자는 `"1"` 문자열이다. 클라이언트가 `rowType` 의 `type`/`scale` 로 변환해야 한다.
- CLI 는 자기 venv 에 커넥터·Snowpark 를 정확한 버전으로 고정해 들고 있다 (00장). 프로젝트 의존성과 섞지 말 것.
- fakesnow 기준: 로그인 본문에 `SESSION_PARAMETERS` 키가 없으면 500 (진짜 커넥터는 늘 보낸다). v2 의 Bearer 토큰 값은 검증하지 않는다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `snow stage copy` 도 커넥터 PUT 처럼 gzip 으로 올린다.
  **실제**: `target_compression = NONE`, 파일 이름 그대로. CLI 는 `AUTO_COMPRESS=FALSE` 로 보낸다. (`test_stage_copy_is_put_without_compression`)
- **오해**: SQL API v2 의 `data` 는 타입 그대로의 JSON(숫자는 숫자) 이다.
  **실제**: 전부 문자열. (`test_sql_api_v2_statements`)
- 맞은 예측: `[connections.name]` + `protocol = "http"` 로 붙음, `--format json` 은 열 이름 키, `-D` 템플릿, 커넥터와 같은 login/query-request 프로토콜, v2 는 Bearer 필수.

## 스스로 답해볼 질문
1. CI 파이프라인에서 마이그레이션 SQL 을 환경(dev/prod)별로 돌리려면 `snow sql` 의 어떤 기능을 조합하나?
2. 드라이버를 설치할 수 없는 Lambda 에서 Snowflake 에 쿼리를 보내려면? 인증 토큰은 어떻게 만드나?
3. 커넥터가 결과를 Arrow 로 받는 것이 pandas 변환에 어떤 이득을 주나 (02장)?

## 대응 테스트
- [tests/test_10_cli_rest.py](../tests/test_10_cli_rest.py)

## 참고
- Snowflake CLI 연결 설정 (`config.toml`): https://docs.snowflake.com/en/developer-guide/snowflake-cli/connecting/configure-connections
- `snow sql` (템플릿 변수, 포맷): https://docs.snowflake.com/en/developer-guide/snowflake-cli/command-reference/sql-commands/sql
- `snow object`/`snow stage`: https://docs.snowflake.com/en/developer-guide/snowflake-cli/command-reference/overview
- SQL API v2: https://docs.snowflake.com/en/developer-guide/sql-api/index , 요청/응답 형식: https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests
- fakesnow 서버 모드 (CLI/JDBC/SQL API v2): https://github.com/tekumara/fakesnow#run-fakesnow-as-a-server
