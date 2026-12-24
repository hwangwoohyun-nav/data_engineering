"""공용 헬퍼. project/ 의 dbt 프로젝트를 dbtRunner 로 실행하고, 결과 DuckDB 파일을 직접 열어 assert 한다.
테스트 모듈마다 임시 DuckDB 파일 하나를 쓰고 (한 모듈 안의 테스트는 상태를 공유), target/logs 도 임시 디렉터리에 둔다."""
import os
from pathlib import Path

import duckdb
import pytest
from dbt.cli.main import dbtRunner, dbtRunnerResult

PROJECT = Path(__file__).resolve().parent.parent / "project"


class Dbt:
    def __init__(self, workdir: Path):
        self.workdir = workdir
        self.db = workdir / "learn.duckdb"
        self.target = workdir / "target"
        self._runner = dbtRunner()

    def run(self, *args: str, ok: bool = True) -> dbtRunnerResult:
        """`dbt <args>` 를 project/ 에 대해 실행한다. ok=True 면 성공을 assert 한다."""
        os.environ.update({
            "LEARN_DBT_DB": str(self.db),
            "DBT_PROJECT_DIR": str(PROJECT),
            "DBT_PROFILES_DIR": str(PROJECT),
            "DBT_TARGET_PATH": str(self.target),
            "DBT_LOG_PATH": str(self.workdir / "logs"),
        })
        res = self._runner.invoke(list(args))
        if res.exception:
            raise res.exception
        if getattr(res.result, "results", None) is not None:
            # 1.12: on-run-start/end hook 이 결과에 노드로 같이 온다 (10장). 원본은 all_results 에 두고 results 에서는 뺀다.
            res.all_results = list(res.result.results)
            res.result.results = [r for r in res.result.results
                                  if getattr(getattr(r, "node", None), "resource_type", None) != "operation"]   # run-operation 결과에는 node 가 없다
        if ok:
            assert res.success, f"dbt {' '.join(args)} failed: {res.result}"
        return res

    def exec(self, sql: str) -> None:
        """dbt 바깥에서 DB 를 바꾼다 (EL 도구가 적재한 원본 테이블 흉내)."""
        con = duckdb.connect(str(self.db))
        try:
            con.execute(sql)
        finally:
            con.close()

    def query(self, sql: str) -> list[tuple]:
        """dbt 가 만든 DuckDB 파일을 열어 결과를 돌려준다.
        dbt-duckdb 는 프로세스 안에 연결을 계속 들고 있어서 read_only 같은 다른 설정으로는 못 연다 (01장 함정)."""
        con = duckdb.connect(str(self.db))
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()


@pytest.fixture(scope="session", autouse=True)
def packages(tmp_path_factory):
    """packages.yml 의 패키지가 없으면 한 번 설치한다 (06장). 없으면 dbt_utils 를 쓰는 모델 때문에 파싱부터 실패한다."""
    if not (PROJECT / "dbt_packages" / "dbt_utils").exists():
        Dbt(tmp_path_factory.mktemp("deps")).run("deps")


@pytest.fixture(scope="module")
def dbt(request, tmp_path_factory) -> Dbt:
    return Dbt(tmp_path_factory.mktemp(request.module.__name__))
