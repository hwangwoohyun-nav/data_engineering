# 00. 환경: 서버, 프로토콜, system 테이블

한 줄 요약: ClickHouse 서버는 **HTTP(8123)** 와 **네이티브 TCP(9000)** 두 문으로 열려 있고, 설정은 `config.xml` + `config.d/*.xml`(서버) / `users.d`(사용자·세션 기본값) 로 겹쳐 읽는다. HTTP 는 요청마다 독립(세션 없음) 이고 결과 모양은 `FORMAT` 으로 고른다. 모든 상태는 `system.*` 테이블로 SQL 로 본다.

## 핵심 개념

### 컨테이너와 설정 파일
- `clickhouse/clickhouse-server:26.12.9.19-ubuntu` 한 컨테이너가 서버 전부다 (FE/BE 같은 분리 없음). 기본 태그 이미지는 셸이 없는 최소 이미지라 `docker exec ls` 로 파트 디렉터리를 보려고 ubuntu 변형을 쓴다.
- 설정은 `/etc/clickhouse-server/config.xml` 에 `config.d/*.xml` 을 **키 단위로 덮어쓰며 병합** 한다 (`Merging configuration file ...` 로그). 하위 디렉터리는 읽지 않는다 → `config.d/learn/learn.xml` 로 마운트하면 무시된다. 이 레포는 `config/main/learn.xml` → `config.d/learn.xml` 로 마운트.
- 서버 레벨 설정은 `system.server_settings` (`changed`, `default` 열로 무엇을 덮었는지 보인다). 사용자/세션 레벨 설정은 `system.settings`.
- docker-init 는 `CLICKHOUSE_PASSWORD` 가 없으면 **서버를 컨테이너 안 localhost 에만 연다** ("user 'default' can connect only from localhost, and the server listens only on localhost"). 그래서 비밀번호를 `.env` 에 두고 compose 가 넘긴다. `default` 사용자는 `users_xml` 저장소(= docker-init 가 쓴 users.d 파일) 에 있고, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` 로 SQL 사용자 관리를 켜 둔다(17장).

### HTTP 인터페이스 (8123)
- `GET /?query=...` 또는 `POST /` 본문에 SQL. **GET 은 readonly** 라 DDL/INSERT 는 `Code: 164 ... method GET implies readonly` 로 거부된다. POST 는 된다.
- 기본 출력 포맷은 `TabSeparated`(헤더 없음). `FORMAT JSON` 은 `meta`(열 이름·타입)·`data`·`rows`·`statistics` 구조. 응답 헤더 `X-ClickHouse-Summary` 에 `read_rows`/`result_rows`/`memory_usage`, `X-ClickHouse-Query-Id` 에 쿼리 id, `X-ClickHouse-Format` 에 포맷이 온다.
- 설정은 URL 파라미터로도 준다 (`?output_format_json_quote_64bit_integers=1`).
- **요청마다 독립이다.** `SET max_threads = 3` 을 보내도 다음 요청엔 남지 않는다. `session_id=...` 파라미터를 같이 주면 서버가 세션을 기억한다. **clickhouse-connect 는 session_id 를 자동 생성** 하므로 클라이언트 하나 안에서는 `SET` 이 유지되고, 다른 클라이언트에는 안 보인다.

### 네이티브 TCP (9000)
- `clickhouse-driver` 가 쓰는 바이너리 프로토콜. 컬럼 블록을 타입과 함께 보내므로 `with_column_types=True` 로 `[('a','UInt8'), ...]` 를 받는다. TCP 연결 자체가 세션이라 `SET` 이 유지된다.
- 어느 문으로 들어왔는지는 `system.query_log.interface` (`HTTP`/`TCP`) 와 `http_user_agent`/`client_name` 으로 구분된다.
- clickhouse-connect 는 HTTP 위에서 `Native` 포맷으로 결과를 받아 파싱하므로 HTTP 라도 숫자/날짜가 Python 타입으로 온다. `raw_query(fmt=)` 로 `JSONEachRow`/`CSVWithNames`/`ArrowStream` 등 날 바이트를, `query_arrow`/`query_df` 로 Arrow/pandas 를 받는다 (서버가 Arrow 를 직접 내보낸다).

### 쿼리 파라미터
- 서버 측: `SELECT {a:UInt8} + 1, {s:String}` 에 `{"a": 1, "s": "it's"}` → 타입이 선언돼 있어 인젝션 걱정 없이 바인딩된다 (HTTP 에선 `param_a=1`).
- 클라이언트 측: `%(a)s` 는 clickhouse-connect 가 문자열 치환한다.

### 기본 테이블과 system 테이블
- 26.12 에서는 `CREATE TABLE t (id UInt32, name String)` 처럼 **ENGINE 과 ORDER BY 를 모두 생략해도** 만들어진다: `default_table_engine = MergeTree`, 정렬 키는 `ORDER BY tuple()` (= 인덱스 없음) 이 된다. `system.tables.engine_full` 에 `MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192` 로 보인다.
- `system.databases`(`default`/`system` 은 Atomic 엔진, `information_schema` 는 Memory), `system.tables`(`create_table_query`, `total_rows`), `system.columns`(`position`, `type`).
- 리터럴 타입은 가장 작은 것: `1` → `UInt8`, `1.5` → `Float64`. 함수 이름은 대소문자 무관(`COUNT()` = `count()`), 식별자는 구분(`X` ≠ `x`, `Code: 47`). 오류는 `Code: N. DB::Exception: ...` 문자열로 오고 clickhouse-connect 는 `DatabaseError` 로 감싼다.
- `max_threads` 기본값은 코어 수(이 머신 48). flink 처럼 로컬에서 병렬도가 커질 수 있다.

## 헷갈렸던 점 / 함정
- `config.d` 에 디렉터리로 마운트하면 조용히 무시된다. 파일 하나를 `config.d/이름.xml` 로.
- entrypoint 가 `user_files_path` 를 chown 하므로 `./data` 를 `:ro` 로 마운트하면 기동이 실패한다.
- HTTP 로 `SET` 뒤 다음 요청에서 설정이 사라지는 것은 버그가 아니라 세션이 없기 때문. clickhouse-connect 처럼 세션을 자동으로 붙이는 클라이언트와 날 HTTP 호출이 다르게 동작한다.
- GET 은 readonly 모드라서 `INSERT`/`CREATE` 뿐 아니라 `SET` 으로 일부 설정을 바꾸는 것도 제한된다.

## 오해 → 실제
- 오해: `FORMAT JSON` 은 64비트 정수를 JS 정밀도 때문에 문자열(`"0"`) 로 내보낸다. → 실제: 26.12 기본은 `output_format_json_quote_64bit_integers = 0` 이라 숫자 그대로(`0`) 온다. 설정을 1 로 주면 문자열이 된다.
- 오해: MergeTree 는 `ORDER BY` 가 필수라 생략하면 오류가 난다. → 실제: ENGINE 도 ORDER BY 도 생략하면 `MergeTree ORDER BY tuple()` 로 만들어진다. 인덱스가 없는 테이블이 조용히 생기니 주의.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- HTTP 인터페이스: https://clickhouse.com/docs/interfaces/http
- 네이티브 프로토콜: https://clickhouse.com/docs/interfaces/tcp
- 설정 파일: https://clickhouse.com/docs/operations/configuration-files
- 포맷: https://clickhouse.com/docs/interfaces/formats
- 쿼리 파라미터: https://clickhouse.com/docs/sql-reference/syntax#defining-and-using-query-parameters
- clickhouse-connect: https://clickhouse.com/docs/integrations/python
- docker 이미지: https://hub.docker.com/r/clickhouse/clickhouse-server
