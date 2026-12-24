# 08. MLflow: 실험 추적, 로그된 모델(MLflow 3), 레지스트리 alias — 로컬 sqlite 로 재현

**한 줄 요약**: Databricks 의 ML 기능은 오픈소스 MLflow 위에 있다. run 은 params(문자열)/metrics(step 이력)/tags/artifacts 를 담고, MLflow 3 부터 **모델은 run 의 아티팩트가 아니라 별도 엔티티(`models:/m-…`)** 다. 레지스트리는 "이름 → 버전" 이고 배포 포인터는 stage 가 아니라 **alias**(`models:/adder@champion`) 로 가리킨다. Databricks 에선 추적 URI `databricks`, 레지스트리 `databricks-uc`(이름이 `catalog.schema.model`) 로 바뀔 뿐 API 는 같다.

## 핵심 개념
- **백엔드**: `MLFLOW_TRACKING_URI`/`mlflow.set_tracking_uri()`. 3.19 의 기본은 **cwd 의 `sqlite:///mlflow.db`**(옛 `./mlruns` 파일 저장소가 아님) 이고 아티팩트 루트는 experiment 의 `artifact_location`(기본 `./mlruns/<exp_id>`). 테스트는 `create_experiment(artifact_location=…)` 으로 tmp 에 둔다.
- **run**: `with mlflow.start_run(run_name=…)` 안에서 `log_param(s)`(값은 문자열로 저장), `log_metric(key, value, step=)`(마지막 값은 `run.data.metrics`, 이력은 `client.get_metric_history`), `set_tag`, `log_artifact`/`log_dict`. with 블록을 예외로 나가면 상태 `FAILED`, 정상이면 `FINISHED`. `nested=True` 면 `mlflow.parentRunId` 태그.
- **모델 로깅**: `mlflow.<flavor>.log_model(name=…, python_model=…, input_example=…)` → `ModelInfo(model_uri="models:/m-<id>", model_id, signature)`. `input_example` 로 서명(입력/출력 스키마) 을 추론하고, `pyfunc.load_model().predict()` 는 서명을 **강제**한다(열 빠지면 `MlflowException`). `mlflow.get_logged_model(id)` 가 `source_run_id`, `status=READY` 를 준다. run 의 `list_artifacts` 에 모델은 없다.
- **레지스트리**: `mlflow.register_model(model_uri, name)` 은 호출마다 새 버전(같은 모델이어도). `client.set_registered_model_alias(name, alias, version)` — alias 는 한 번에 한 버전만, 옮기면 이전 버전에서 빠진다. 로딩은 `models:/name@alias` 또는 `models:/name/2`. `transition_model_version_stage` 는 아직 동작하지만 deprecated(UC 레지스트리엔 stage 가 없다).
- **검색**: `mlflow.search_runs(experiment_ids, filter_string="metrics.loss < 0.1 and tags.stage = 'prod'", order_by=[…], output_format="list"|"pandas")`. DataFrame 열은 `metrics.*`, `params.*`, `tags.*`.
- **Databricks 연결**: `mlflow.set_tracking_uri("databricks")`, `set_registry_uri("databricks-uc")`. 자격 증명은 SDK 의 통합 인증(01장) 을 쓰며 없으면 `MlflowException: Reading Databricks credential configuration failed`. UC 모델 이름은 세 단계(`main.ml.adder`) 고 alias 만 있다.

## 헷갈렸던 점 / 함정
- 기본 설정으로 import 만 해도 cwd 에 `mlflow.db`/`mlruns/` 가 생긴다. 프로젝트 디렉터리에서 실험하면 바로 레포가 더러워지므로 URI 와 artifact_location 을 먼저 정한다.
- `search_model_versions()` 결과의 `aliases` 는 항상 `[]` 다. alias 는 `get_model_version`/`get_registered_model` 에서만 보인다.
- `search_runs` 의 인자는 `output_format` 이다(`output_type` 아님).
- `MLFLOW_DISABLE_AGENT_HINT=1` 을 두면 stderr 의 에이전트 안내가 사라진다.

## 오해 → 실제
- **오해**: 로그된 모델은 run 의 아티팩트 폴더(`artifacts/model`) 에 있고 `runs:/<run>/model` 로 연다.
  **실제**: MLflow 3 에선 `models:/m-<id>` 가 정식 URI 이고 run 의 `list_artifacts` 에 모델이 없다. (`test_run_records_params_metrics_with_steps_tags_artifacts_and_a_logged_model`)
- **오해**: 기본 tracking 백엔드는 `./mlruns` 파일 저장소다.
  **실제**: 3.19 는 `sqlite:///mlflow.db`(cwd). 아티팩트만 `./mlruns` 아래. (`test_default_tracking_uri_is_a_sqlite_file_in_cwd_and_artifacts_follow_the_experiment`)
- **오해**: 같은 `model_uri` 를 두 번 `register_model` 하면 같은 버전을 돌려준다.
  **실제**: 버전 1, 2 로 둘 다 만든다. (`test_registry_versions_aliases_and_models_uri`)

## 스스로 답해볼 질문
1. alias 를 `champion` 에서 새 버전으로 옮기는 순간 서빙이 바뀐다. 롤백은 어떻게 하고, 검증 전 버전은 어느 alias(`challenger`) 로 두나?
2. 서명 강제가 예측 시점에 걸린다면, 학습 피처 파이프라인이 바뀌었을 때 어디서 먼저 깨지길 바라나?
3. Databricks 의 모델 서빙 엔드포인트는 UC 모델의 어떤 식별자(버전? alias?) 를 가리키나?

## 대응 테스트
- [tests/test_08_mlflow.py](../tests/test_08_mlflow.py)

## 참고
- MLflow 3 Tracking: https://mlflow.org/docs/latest/ml/tracking/
- 로그된 모델(LoggedModel) 과 `models:/m-…`: https://mlflow.org/docs/latest/ml/model/
- 모델 레지스트리 alias/tag: https://mlflow.org/docs/latest/ml/model-registry/
- Databricks 의 MLflow 와 Unity Catalog 모델: https://docs.databricks.com/aws/en/mlflow/ , https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/
- 모델 서명: https://mlflow.org/docs/latest/ml/model/signatures/
