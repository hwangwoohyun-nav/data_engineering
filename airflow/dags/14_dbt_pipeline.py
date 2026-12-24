"""14. dbt 와 연결 (dbt/notes/13-airflow.md). 같은 dbt 프로젝트(dbt/project)를 두 방식으로 돌린다.
 - dbt_single_task: 태스크 하나가 dbtRunner 로 `dbt build` 를 돌리고 run_results.json 을 보관한다. 실패 뒤에는 `dbt retry`.
 - dbt_cosmos: astronomer-cosmos 가 dbt 프로젝트를 파싱해 seed/모델/테스트마다 Airflow 태스크를 만든다."""
import json
import os
import shutil
import sys
from pathlib import Path

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import DAG, get_current_context, task
from cosmos import DbtDag, ExecutionConfig, InvocationMode, LoadMode, ProfileConfig, ProjectConfig, RenderConfig

DBT_PROJECT = Path(__file__).resolve().parents[2] / "dbt" / "project"
DBT_BIN = str(Path(sys.executable).parent / "dbt")
if not (DBT_PROJECT / "dbt_packages" / "dbt_utils").exists():
    # dbt_utils 없이는 프로젝트 파싱이 안 된다 (dbt 06장). 배포라면 이미지 빌드 단계에서 할 일을 여기서 1회 대신한다.
    import subprocess
    subprocess.run([DBT_BIN, "deps", "--project-dir", str(DBT_PROJECT), "--profiles-dir", str(DBT_PROJECT)], check=True)

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, catchup=False, tags=["learn", "dbt"])


with DAG(dag_id="dbt_single_task", schedule=None, **COMMON):

    @task
    def build() -> dict:
        """conf: workdir(절대 경로), select, retry(bool). 결과는 XCom 으로, run_results.json 은 run_id 별로 보관."""
        from dbt.cli.main import dbtRunner

        ctx = get_current_context()
        conf = ctx["dag_run"].conf
        work = Path(conf["workdir"])
        os.environ.update({
            "LEARN_DBT_DB": str(work / "learn.duckdb"),
            "DBT_PROJECT_DIR": str(DBT_PROJECT), "DBT_PROFILES_DIR": str(DBT_PROJECT),
            "DBT_TARGET_PATH": str(work / "target"), "DBT_LOG_PATH": str(work / "logs"),
        })
        args = ["retry"] if conf.get("retry") else ["build", "--select", conf["select"]]
        res = dbtRunner().invoke(args)
        if res.exception:
            raise res.exception
        archive = work / "archive" / f"{ctx['run_id']}.json"            # run_results 는 명령마다 덮어쓰므로 보관
        archive.parent.mkdir(exist_ok=True)
        shutil.copy(work / "target" / "run_results.json", archive)
        by_status: dict[str, list[str]] = {}
        for r in json.loads(archive.read_text())["results"]:
            if not r["unique_id"].startswith("operation."):                 # on-run-start/end hook 노드는 제외 (dbt 10장)
                by_status.setdefault(r["status"], []).append(r["unique_id"])
        return {"success": res.success, "args": args, "archive": str(archive), "by_status": by_status}

    @task
    def report(out: dict) -> dict:
        """실패한 노드가 있으면 이름을 들고 실패한다 (알림/티켓은 여기서)."""
        failed = out["by_status"].get("error", []) + out["by_status"].get("fail", [])
        if not out["success"]:
            raise AirflowFailException(f"dbt {' '.join(out['args'])} failed: {failed}")
        return {"counts": {k: len(v) for k, v in out["by_status"].items()}}

    report(build())


# ---- cosmos: dbt 노드 하나 = Airflow 태스크 하나 ----
# DB 경로는 파싱 시점 환경변수로 받는다 (테스트가 임시 파일을 준다). 기본값은 .airflow/cosmos.duckdb.
COSMOS_DB = os.environ.get("LEARN_DBT_DB_COSMOS", str(Path(__file__).resolve().parents[1] / ".airflow" / "cosmos.duckdb"))

dbt_cosmos = DbtDag(
    dag_id="dbt_cosmos",
    project_config=ProjectConfig(DBT_PROJECT, env_vars={"LEARN_DBT_DB": COSMOS_DB}, partial_parse=False),
    profile_config=ProfileConfig(profile_name="learn_dbt", target_name="dev", profiles_yml_filepath=DBT_PROJECT / "profiles.yml"),
    execution_config=ExecutionConfig(
        dbt_executable_path=DBT_BIN,
        invocation_mode=InvocationMode.SUBPROCESS,      # 기본(AUTOMATIC)은 dbt-core 가 import 되면 같은 프로세스의 dbtRunner 를 쓴다
    ),
    render_config=RenderConfig(
        select=["+order_summary"],
        load_method=LoadMode.DBT_LS,
        dbt_deps=False,                                 # operator_args['install_deps'] 와 같아야 한다
        should_detach_multiple_parents_tests=True,      # orders↔customers relationships 테스트를 두 모델 뒤의 별도 태스크로
    ),
    operator_args={"install_deps": False},                                 # env 는 ProjectConfig.env_vars 로만 (둘 다 주면 에러)
    schedule=None,
    **COMMON,
)
