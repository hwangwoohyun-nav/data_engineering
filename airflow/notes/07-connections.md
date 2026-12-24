# 07. Connection / Variable / Hook / 템플릿

**한 줄 요약**: 접속 정보는 Connection(`conn_id`), 설정값은 Variable(`key`)로 코드 밖에 두고, 태스크는 이름으로만 참조한다. Hook 이 Connection 을 받아 실제 클라이언트가 되고, Jinja 템플릿은 실행 직전에 `{{ conn.* }}`, `{{ var.* }}` 를 채운다.

## 핵심 개념
- **Connection**: `conn_id`, `conn_type`, `host`, `login`, `password`, `port`, `schema`, `extra`(JSON). `Connection.get("id")`(`airflow.sdk`)로 읽는다. 출처는 3곳이고 **우선순위: Secrets backend → 환경변수 → 메타데이터 DB**.
  - 환경변수: `AIRFLOW_CONN_<CONN_ID 대문자>` 에 JSON(`{"conn_type": "http", "host": ...}`) 또는 URI.
  - DB: `airflow connections add <id> --conn-type ... --conn-host ...` 또는 UI. `dag.test(conn_file_path=...)` 로 테스트용 주입(04장).
- **Variable**: 키-값 설정. `Variable.get(key, default=..., deserialize_json=True)`. 환경변수 `AIRFLOW_VAR_<KEY>` 또는 DB(`airflow variables set`). `default` 없이 없는 키는 예외(`AirflowRuntimeError`).
- **Hook**: provider 가 제공하는 "Connection → 클라이언트" 어댑터. `SqliteHook(sqlite_conn_id="learn_sqlite").get_first(sql)` / `.run(sql, parameters=...)`. DB 종류가 바뀌어도 태스크 코드는 Hook 이름만 바뀐다.
- **Jinja 템플릿**: operator 의 `template_fields`(BashOperator 는 `bash_command` 등)는 실행 직전에 렌더링된다. `{{ conn.learn_api.host }}`, `{{ var.value.key }}`, `{{ var.json.key.field }}`, `{{ ds }}`, `{{ dag_run.conf['x'] }}`. 조회도 그 시점에 일어나므로 값이 없으면 태스크가 렌더링 단계에서 실패한다.
- **민감값**: `password` 와 키 이름에 `secret`/`password` 등이 들어간 Variable 은 로그에서 마스킹된다. 그래도 XCom 으로 돌려주지 말 것.
- **3.x 구조**: 태스크 안의 `Connection.get`/`Variable.get` 은 DB 에 직접 붙지 않고 실행 API(supervisor)를 통해 받는다. 그래서 DAG 파일 최상위(파싱 시점)에서 `Variable.get` 을 부르는 습관은 버린다.

## 실습 순서
```bash
cd airflow
export AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
export AIRFLOW_CONN_LEARN_API='{"conn_type":"http","host":"api.example.com","login":"svc","password":"s3cret","extra":{"token":"abc"}}'
export AIRFLOW_VAR_LEARN_REGION=ap-northeast-2
uv run airflow connections add learn_sqlite --conn-type sqlite --conn-host /tmp/events.db
uv run airflow variables set learn_batch '{"size": 100}'       # -j 를 붙이지 않는다 (아래 함정)
uv run airflow connections list; uv run airflow variables list
uv run pytest tests/test_07_connections.py -v
uv run airflow standalone      # UI: Admin → Connections / Variables. 환경변수 출처는 UI 목록에 안 보인다
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `airflow variables set -j KEY '{"size": 100}'` 은 값을 이중 인코딩한다.** DB 에 `"{\"size\": 100}"`(JSON 문자열의 JSON)이 들어가 `Variable.get(deserialize_json=True)` 가 dict 가 아니라 문자열을 돌려주고 `["size"]` 에서 죽었다. `{{ var.json.learn_batch.size }}` 도 undefined. **`-j` 없이 원문 JSON 을 저장** 하면 둘 다 정상. Python 에서는 `Variable.set(key, dict, serialize_json=True)`.
- 환경변수 Connection/Variable 은 UI 의 Admin 목록에 나오지 않는다. "없는데 동작한다" 면 환경변수나 Secrets backend 를 의심한다.
- 같은 `conn_id` 가 env 와 DB 에 둘 다 있으면 env 가 조용히 이긴다. 운영에서 "DB 에서 바꿨는데 안 바뀐다" 의 흔한 원인.
- BashOperator 의 XCom 은 **마지막 출력 줄** 이다. 여러 줄 출력하면 마지막만 남는다.
- SqliteHook 의 placeholder 는 `?` (DB-API paramstyle 이 DB 마다 다르다: Postgres `%s`).
- `AIRFLOW_CONN_*` 환경변수는 CLI 의 `connections add` 와 달리 검증이 없다. JSON 오타는 태스크 실행 때야 드러난다.

## 오해 → 실제 (테스트로 확인)
- **오해**: Connection 은 UI/DB 에 등록해야만 쓸 수 있다.
  **실제**: `AIRFLOW_CONN_LEARN_API` 환경변수(JSON)만으로 태스크가 host/login/extra 를 읽었다. (`test_task_reads_a_connection_by_id_without_knowing_where_it_lives`)
- **오해**: DB 에 등록한 Connection 이 환경변수보다 우선한다.
  **실제**: 환경변수가 이긴다 (`from-env`). (`test_environment_connection_wins_over_metadata_db`)
- **오해**: 템플릿의 `{{ var.value.x }}` 는 DAG 파싱 때 채워진다.
  **실제**: 실행 직전에 렌더링되고 그때 조회한다. 값이 없으면 렌더링 단계 실패. (`test_jinja_templates_resolve_conn_var_and_context_at_run_time`)
- **오해**: Hook 은 읽기 전용 헬퍼다.
  **실제**: `hook.run()` 으로 쓴 행이 실제 파일 DB 에 남았다. Hook 은 커넥션을 쥔 완전한 클라이언트다. (`test_hook_turns_a_connection_into_a_client`)
- **오해**: `-j` 는 "값이 JSON 이다" 라는 뜻이다.
  **실제**: 이미 JSON 인 문자열을 한 번 더 직렬화한다. (`test_cli_json_flag_double_encodes_the_value`)

## 스스로 답해볼 질문
1. 운영에서 비밀번호를 환경변수/DB 가 아닌 어디에 두는 게 맞고(Secrets backend), 그때 `conn_id` 조회 순서는 어떻게 되나?
2. Variable 하나를 태스크 100개가 매번 `Variable.get` 하면 무슨 일이 생기나? 어디서 한 번만 읽는 게 좋나?
3. `extra` 에 넣은 값과 `host`/`login` 같은 정식 필드의 차이는? Hook 은 `extra` 를 어떻게 쓰나?

## 대응 테스트
- [tests/test_07_connections.py](../tests/test_07_connections.py) · DAG: [dags/07_connections.py](../dags/07_connections.py)

## 참고
- Connections: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/connections.html
- 환경변수로 Connection 정의: https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html#storing-connections-in-environment-variables
- Variables: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/variables.html
- Templates reference (conn, var, ds …): https://airflow.apache.org/docs/apache-airflow/stable/templates-ref.html
- Hooks: https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/connections.html#hooks
- SqliteHook: https://airflow.apache.org/docs/apache-airflow-providers-sqlite/stable/
- Secrets backend: https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html
