"""notes/08-mlflow.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.
Databricks 의 MLflow(실험 추적·모델 레지스트리) 를 로컬 sqlite 백엔드로 재현한다. 워크스페이스 없음."""
import os

import pandas as pd
import pytest

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow                                                   # noqa: E402  MLFLOW_* 환경변수를 import 전에 둔다
import mlflow.pyfunc                                            # noqa: E402
from mlflow import MlflowClient                                 # noqa: E402
from mlflow.exceptions import MlflowException                   # noqa: E402


class Add(mlflow.pyfunc.PythonModel):
    def predict(self, context, model_input, params=None):
        return [x + 1 for x in model_input["x"]]


@pytest.fixture(scope="module")
def tracking(tmp_path_factory):
    root = tmp_path_factory.mktemp("mlflow")
    uri = f"sqlite:///{root}/mlflow.db"
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    exp_id = mlflow.create_experiment("learn", artifact_location=str(root / "artifacts"))    # 안 주면 cwd 의 ./mlruns 에 쌓인다
    mlflow.set_experiment(experiment_id=exp_id)
    yield {"root": root, "uri": uri, "exp_id": exp_id, "client": MlflowClient()}
    mlflow.set_tracking_uri(None)
    mlflow.set_registry_uri(None)


def test_default_tracking_uri_is_a_sqlite_file_in_cwd_and_artifacts_follow_the_experiment(tracking):
    assert mlflow.__version__ == "3.19.0"
    assert mlflow.get_tracking_uri() == tracking["uri"]
    assert mlflow.get_experiment(tracking["exp_id"]).artifact_location == str(tracking["root"] / "artifacts")


def test_run_records_params_metrics_with_steps_tags_artifacts_and_a_logged_model(tracking):
    root, client = tracking["root"], tracking["client"]
    (root / "notes.txt").write_text("hi")
    with mlflow.start_run(run_name="r1") as run:
        mlflow.log_param("lr", 0.1)
        mlflow.log_params({"depth": 3})
        for step in range(3):
            mlflow.log_metric("loss", 1.0 / (step + 1), step=step)
        mlflow.set_tag("stage", "dev")
        mlflow.log_artifact(str(root / "notes.txt"))
        mlflow.log_dict({"a": 1}, "cfg.json")
        info = mlflow.pyfunc.log_model(name="add", python_model=Add(), input_example=pd.DataFrame({"x": [1, 2]}))
        assert mlflow.get_run(run.info.run_id).info.status == "RUNNING"
    r = mlflow.get_run(run.info.run_id)
    assert r.info.status == "FINISHED"
    assert r.data.params == {"lr": "0.1", "depth": "3"}                                          # 파라미터는 문자열
    assert r.data.metrics == {"loss": pytest.approx(1 / 3)}                                      # 마지막 step 값만
    assert [(m.step, m.value) for m in client.get_metric_history(run.info.run_id, "loss")] == [(0, 1.0), (1, 0.5), (2, pytest.approx(1 / 3))]
    assert r.data.tags["stage"] == "dev" and r.data.tags["mlflow.runName"] == "r1"
    assert sorted(a.path for a in client.list_artifacts(run.info.run_id)) == ["cfg.json", "notes.txt"]   # 모델은 run 아티팩트가 아니다
    assert r.info.artifact_uri.startswith(str(root / "artifacts"))

    assert info.model_uri == f"models:/{info.model_id}" and info.model_id.startswith("m-")      # MLflow 3: 모델은 run 과 별개의 엔티티
    logged = mlflow.get_logged_model(info.model_id)
    assert (logged.name, logged.source_run_id, str(logged.status)) == ("add", run.info.run_id, "READY")
    assert "['x': long (required)]" in str(info.signature)                                       # input_example 에서 추론한 서명
    tracking["model"] = info


def test_pyfunc_load_enforces_the_signature(tracking):
    model = mlflow.pyfunc.load_model(tracking["model"].model_uri)
    assert model.predict(pd.DataFrame({"x": [10]})) == [11]
    with pytest.raises(MlflowException, match=r"Model is missing inputs \['x'\]"):
        model.predict(pd.DataFrame({"y": [10]}))


def test_registry_versions_aliases_and_models_uri(tracking):
    client, uri = tracking["client"], tracking["model"].model_uri
    assert (mlflow.register_model(uri, "adder").version, mlflow.register_model(uri, "adder").version) == (1, 2)   # 같은 모델도 새 버전
    client.set_registered_model_alias("adder", "champion", 1)
    assert client.get_model_version_by_alias("adder", "champion").version == 1
    assert mlflow.pyfunc.load_model("models:/adder@champion").predict(pd.DataFrame({"x": [1]})) == [2]
    assert mlflow.pyfunc.load_model("models:/adder/2").predict(pd.DataFrame({"x": [1]})) == [2]
    client.set_registered_model_alias("adder", "champion", 2)                                     # alias 는 한 버전만 가리키고, 옮기면 이전 버전에서 사라진다
    assert client.get_registered_model("adder").aliases == {"champion": 2}
    assert client.get_model_version("adder", "2").aliases == ["champion"] and client.get_model_version("adder", "1").aliases == []
    assert [v.aliases for v in client.search_model_versions("name='adder'")] == [[], []]       # search 결과엔 alias 가 안 실린다
    with pytest.raises(MlflowException, match="alias nope not found"):
        client.get_model_version_by_alias("adder", "nope")
    assert client.transition_model_version_stage("adder", "1", "Production").current_stage == "Production"   # 옛 stage API 는 아직 돌지만 deprecated


def test_search_runs_filters_and_failed_runs_are_marked(tracking):
    exp_id = tracking["exp_id"]
    with mlflow.start_run(run_name="r2"):
        mlflow.log_metric("loss", 0.05)
        mlflow.set_tag("stage", "prod")
    with pytest.raises(RuntimeError):
        with mlflow.start_run(run_name="r3"):
            raise RuntimeError("boom")
    with mlflow.start_run(run_name="parent") as parent:
        with mlflow.start_run(run_name="child", nested=True) as child:
            pass
    hits = mlflow.search_runs(experiment_ids=[exp_id], filter_string="metrics.loss < 0.1 and tags.stage = 'prod'", output_format="list")
    assert [r.info.run_name for r in hits] == ["r2"]
    df = mlflow.search_runs(experiment_ids=[exp_id], order_by=["metrics.loss ASC"])
    assert list(df["tags.mlflow.runName"][:2]) == ["r2", "r1"] and "params.lr" in df.columns
    status = {r.info.run_name: r.info.status for r in mlflow.search_runs(experiment_ids=[exp_id], output_format="list")}
    assert status["r3"] == "FAILED" and status["parent"] == "FINISHED"
    assert mlflow.get_run(child.info.run_id).data.tags["mlflow.parentRunId"] == parent.info.run_id


def test_databricks_registry_uri_needs_workspace_credentials(tracking, clean_env):
    client = MlflowClient(tracking_uri=tracking["uri"], registry_uri="databricks-uc")
    with pytest.raises(MlflowException, match="Reading Databricks credential configuration failed with MLflow registry URI 'databricks-uc'"):
        client.get_registered_model("main.ml.adder")                                             # UC 레지스트리는 catalog.schema.model 세 단계 이름
