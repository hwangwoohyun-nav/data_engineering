"""07. 접속 정보(Connection)와 설정(Variable)은 코드 밖에 둔다. 태스크는 conn_id / key 로만 참조하고,
Hook 이 Connection 을 받아 실제 클라이언트가 된다. Jinja 템플릿에서는 {{ conn.* }}, {{ var.* }} 로 쓴다."""
import pendulum

from airflow.providers.sqlite.hooks.sqlite import SqliteHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Connection, Variable, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])

with DAG(dag_id="read_connections_and_variables", **COMMON):

    @task
    def read_connection() -> dict:
        """conn_id 만 알면 된다. 어디(DB/환경변수/시크릿 백엔드)에 있는지는 태스크가 모른다."""
        c = Connection.get("learn_api")
        return {"conn_type": c.conn_type, "host": c.host, "login": c.login,
                "has_password": bool(c.password), "extra": c.extra_dejson}

    @task
    def read_duplicate() -> str:
        return Connection.get("learn_dup").host           # DB 와 환경변수 양쪽에 있으면 누가 이기나

    @task
    def read_variables() -> dict:
        return {
            "region": Variable.get("learn_region"),                                   # 환경변수 AIRFLOW_VAR_LEARN_REGION
            "batch_size": Variable.get("learn_batch", deserialize_json=True)["size"],  # DB, JSON
            "missing": Variable.get("learn_missing", default="fallback"),              # 없으면 default
        }

    @task
    def missing_variable_raises() -> str:
        try:
            Variable.get("learn_missing")
        except Exception as e:                            # default 없이 없는 키
            return type(e).__name__
        return "no error"

    # Jinja: 실행 직전에 렌더링된다. conn/var 조회도 그때 일어난다.
    templated = BashOperator(
        task_id="templated",
        bash_command='echo "{{ conn.learn_api.host }} {{ var.value.learn_region }} {{ var.json.learn_batch.size }} {{ ds }}"',
    )

    read_connection(); read_duplicate(); read_variables(); missing_variable_raises(); templated


with DAG(dag_id="hook_sql", **COMMON):

    @task
    def count_rows() -> int:
        hook = SqliteHook(sqlite_conn_id="learn_sqlite")  # Connection 의 host 가 DB 파일 경로
        return hook.get_first("select count(*) from events")[0]

    @task
    def insert_row() -> int:
        hook = SqliteHook(sqlite_conn_id="learn_sqlite")
        hook.run("insert into events(name) values (?)", parameters=("from_task",))
        return hook.get_first("select count(*) from events")[0]

    count_rows() >> insert_row()
