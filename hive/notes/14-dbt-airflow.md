# 14. dbt-hive 와 Airflow 연계

**한 줄 요약**: dbt-hive 는 impyla 로 HS2 에 붙어 table 모델을 `__dbt_tmp` 에 CTAS 한 뒤 옛 테이블을 drop 하고 rename 하며(원자적이지 않다), incremental(append) 은 새 행만 임시 테이블에 만들어 `INSERT INTO … SELECT` 한다. Airflow 의 `HiveServer2Hook` 은 PyHive 로 호출마다 새 세션을 열고 `airflow.ctx.*` 를 SET 해 HS2 로그에 DAG/태스크 ID 를 남긴다. `HiveMetastoreHook` 은 옛 Thrift 라 HMS 4 에서 `get_table` 계열이 깨지고 `table_exists` 는 예외를 삼켜 False 를 준다.

## 핵심 개념
### dbt-hive (1.12.0)
- **별도 venv**: dbt-hive 가 `impyla==0.22` 를 고정해 본 프로젝트(0.24) 와 충돌 → `hive/dbt_project/` 가 자기 `pyproject.toml`/`uv.lock` 을 갖고 테스트는 `uv run --project dbt_project dbt …` 로 subprocess 실행 (`VIRTUAL_ENV` 를 빼야 그 venv 를 쓴다). 로그/산출물은 `DBT_LOG_PATH`/`DBT_TARGET_PATH` 로 tmp 에 (`dbt debug` 는 `--target-path` 옵션이 없다).
- **프로파일**: `auth_type` 은 없음(PLAIN, 비밀번호 없음 → 우리 서버는 거부)/`ldap`/`gssapi|kerberos`/`jwt` 뿐이고 `insecure` 는 `Invalid auth_type`. **`use_ssl`/`use_http_transport` 기본이 true**(Cloudera 기준) 라 평문 Thrift HS2 에는 `[SSL: UNEXPECTED_EOF…]` → 둘 다 false 로. `auth_type: ldap` + user/password 가 13장의 PLAIN SASL 이다.
- **dbt 가 보내는 HiveQL** (`logs/dbt.log`): `create schema if not exists`, 메타데이터는 `show databases/tables/views in …`, `describe formatted`, `show grant user … on server`. seed 는 CSV 타입을 추론해 `create table … (id bigint, name string, …)` + `insert into … values`. table 모델은 `create table s.m__dbt_tmp … stored as orc as select …`(`file_format`) → (두 번째부터) `drop view/table/materialized view if exists s.m` → `alter table s.m__dbt_tmp rename to s.m`. view 는 `create or replace view`. incremental(append) 첫 실행은 table 과 같고, 이후는 `where id > (select max(id) from s.m)` 로 걸러 `__dbt_tmp` 를 만들고 `insert into s.m (cols) (select … from s.m__dbt_tmp)`. 커밋은 `NotImplemented: commit`(자동 커밋).
- dbt 가 만든 테이블도 HMS 의 EXTERNAL 번역을 받는다 (`Table Type: EXTERNAL_TABLE`, ORC). 테스트(`unique`/`not_null`) 는 그대로 통과.

### Airflow provider (apache-airflow-providers-apache-hive 10.0.1, Airflow 3.4.1)
- **연결**: `AIRFLOW_CONN_<ID>=hiveserver2://learn@host:10000/default` (extras 없음 = PyHive `auth=NONE`, 비밀번호 'x' 전송). URI 에 비밀번호를 넣으면 PyHive 가 `Password should be set if and only if in LDAP or CUSTOM mode` 로 거부. extra `auth_mechanism=NONE|LDAP|…` 가 PyHive 의 `auth` 로 간다.
- **`HiveServer2Hook`**: `get_records(sql)`, `get_results(sql, schema=, hive_conf={})` → `{"data", "header"}`, `get_df(sql)`(SQLAlchemy `hive://` 경로, 옛 `get_pandas_df` 는 없다), `to_csv(sql, path, schema=)`. **호출마다 새 연결/세션**이라 `SET` 이 다음 호출에 안 남고, 결과 집합이 없는 문장(`SET k=v`) 을 `get_records` 로 돌리면 `StopIteration`; 설정은 `hive_conf=` 로 준다. 여러 문장(`;`) 은 서버 에러. 세션을 열 때 `USE schema` 와 `set airflow.ctx.dag_id/task_id/logical_date/try_number/dag_run_id/dag_owner/dag_email/team_name` 을 보낸다 (`AIRFLOW_CTX_*` 환경변수에서, 태스크 안에서는 자동) → HS2 쿼리 로그에 출처가 남는다. 실행 주체는 `current_user()=hive`(doAs=false).
- **`HiveMetastoreHook`** (hmsclient, Thrift 9083): 연결은 **JSON 형식**(`{"conn_type": "hive_metastore", "host": …, "port": 9083}`) 으로; `hive_metastore://host:9083` URI 는 스킴의 `_` 때문에 host 가 비어 `Failed to locate the valid server`. HMS 4.2 에서 `get_databases`, `check_for_partition`(`get_partitions_by_filter`) 는 되지만 `get_table`/`get_tables`/`get_partitions` 는 `Invalid method name`(10장) 이고 **`table_exists` 는 그 예외를 삼켜 False** 를 돌려준다.

## 헷갈렸던 점 / 함정
- dbt-hive 의 테이블 교체는 drop 과 rename 사이에 테이블이 없는 순간이 있다. 읽는 쪽이 있으면 `Table not found` 를 볼 수 있다.
- `HiveServer2Hook.table_exists` 류를 HMS 4 에 믿지 말 것. 존재 확인은 HS2 로 `SHOW TABLES` 를.
- dbt-hive 기본 프로파일은 Cloudera(HTTPS) 가정이라 로컬 HS2 에선 `use_ssl: false`, `use_http_transport: false` 가 필수.

## 오해 → 실제
- **오해**: dbt-hive 의 `auth_type: insecure` 가 있다 (dbt-spark 식).
  **실제**: `Invalid auth_type`. 없음/ldap/gssapi/jwt. `test_dbt_profile_defaults_assume_ssl_and_insecure_is_not_an_auth_type`.
- **오해**: 기본 설정으로 평문 HS2 에 붙는다.
  **실제**: `use_ssl` 기본 true 라 SSL 에러. 같은 테스트.
- **오해**: `HiveServer2Hook.get_pandas_df` 가 있다.
  **실제**: provider 10 은 `get_df`. `test_hiveserver2_hook_runs_queries_over_pyhive`.
- **오해**: `HiveMetastoreHook.table_exists` 는 HMS 4 에서 예외를 낸다.
  **실제**: 조용히 False. `test_metastore_hook_against_hms4`.
- **오해**: 훅 연결 URI 에 비밀번호를 넣어도 된다.
  **실제**: NONE 인증에선 PyHive 가 거부. `test_hiveserver2_hook_runs_queries_over_pyhive`.
- (맞은 예측) `__dbt_tmp` + rename, incremental 의 `max(id)` 필터와 INSERT INTO SELECT, 호출마다 새 세션, `airflow.ctx.*` SET, `get_table` 계열 Thrift 비호환.

## 대응 테스트
- [tests/test_14_dbt_airflow.py](../tests/test_14_dbt_airflow.py) (`uv sync --group airflow`; dbt 부분은 `uv` 가 `dbt_project/` 를 자동 sync)
- dbt 프로젝트: [dbt_project/](../dbt_project/) (`dbt_project.yml`, `models/learn/`, `seeds/raw_orders.csv`)

## 참고
- dbt-hive 설정: https://docs.getdbt.com/docs/core/connect-data-platform/hive-setup , 소스: https://github.com/cloudera/dbt-hive
- Airflow Hive provider: https://airflow.apache.org/docs/apache-airflow-providers-apache-hive/stable/index.html , HiveServer2 연결: https://airflow.apache.org/docs/apache-airflow-providers-apache-hive/stable/connections/hiveserver2.html , Metastore 연결: https://airflow.apache.org/docs/apache-airflow-providers-apache-hive/stable/connections/hive_metastore.html
- Airflow 연결 URI/JSON 형식: https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html
