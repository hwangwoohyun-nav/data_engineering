# 이 레포의 목적
새 라이브러리/플랫폼을 배우며 남기는 학습 기록.
"설명은 마크다운(notes), 검증은 테스트 코드(tests)"로 짝지어 남긴다.

# 구조
```
<주제>/
├── README.md          # 주제 요약, 설치/버전, 실행 방법, 노트 목록
├── notes/NN-제목.md    # 왜 그런지 (설명)
├── tests/test_NN_제목.py  # 실제로 그렇다는 증거 (assert)
├── pyproject.toml     # 의존성 버전 고정 (uv.lock 포함, 커밋한다)
└── manifests/NN-제목/  # (k8s처럼 코드가 아닌 플랫폼) 실습용 파일
```
- 노트와 테스트는 번호(NN)로 1:1 대응한다. 노트 하나에 테스트 파일 하나.
- 새 주제는 `_template/`을 복사해서 시작한다: `cp -r _template <주제> && cd <주제> && uv sync`.

# 규칙
- 내가 개념을 물으면 설명한 뒤 `<주제>/notes/NN-제목.md`에 정리한다.
- 설명한 동작은 반드시 `<주제>/tests/test_NN_제목.py`로 검증하고, 실제로 실행해 통과를 확인한 뒤에만 노트에 적는다. 통과하지 못한 설명은 노트에 넣지 않는다.
- 실험 코드는 `print`가 아니라 `assert`가 있는 테스트로 남긴다.
- 노트에는 다음을 포함한다: 한 줄 요약, 핵심 개념, 헷갈렸던 점/함정, 대응 테스트 파일 링크, 참고한 공식 문서 URL.
- 내가 틀리게 이해했던 부분은 "오해 → 실제" 형식으로 남긴다. 실행 전에 결과를 먼저 예측하게 하고, 예측이 틀린 것만 이 섹션에 적는다.
- 노트는 한국어, 코드 주석은 최소한으로.
- 최신 라이브러리는 내가 옛 API를 말할 수 있다. 공식 문서 URL을 반드시 함께 남기고, 테스트로 확인된 것만 쓴다.
- API 키/계정 정보는 `.env`에 두고 커밋하지 않는다 (`.gitignore` 참고). 노트와 테스트에 실제 키를 적지 않는다.
- 세션이 끝나면 루트 `README.md` 인덱스와 `<주제>/README.md` 노트 목록을 갱신하고 `learn(<주제>): <내용>` 형식으로 커밋한다.

# 테스트 실행
```bash
cd <주제> && uv run pytest            # 한 주제
cd <주제> && uv run pytest tests/test_01_*.py -v
```

# 주제별 메모
## k8s
- 로컬 kind 클러스터(컨텍스트 `kind-learn`)에서 실행한다. 테스트는 이 컨텍스트가 없으면 skip 된다.
  다른 컨텍스트에서 돌리려면 `LEARN_KUBE_CONTEXT`로 지정한다 (실제 클러스터에 절대 돌리지 않는다).
- 테스트 모듈마다 전용 네임스페이스 `learn-test-NN`을 만들고 끝나면 삭제한다. `default` 네임스페이스는 사용자의 실습 공간이므로 손대지 않는다.
- 한 모듈 안의 테스트는 파일 순서대로 실행되며 네임스페이스 상태를 공유한다 (앞 테스트가 만든 리소스를 뒤 테스트가 쓴다).
- 실습용 YAML은 `manifests/NN-제목/`에 두고, 테스트는 그 YAML을 `kubectl apply`해서 검증한다.

## argocd
- 로컬 kind 클러스터(컨텍스트 `kind-learn`, k8s 주제의 클러스터) 에 `manifests/00-setup/install.sh` 로 Argo CD v3.6.7(server-side apply) 과 학습용 Gitea(네임스페이스 `gitea`, 관리자 `learn`/`LEARN_GITEA_PASSWORD` 기본 `learn-gitea-pw0`) 를 설치한다. CLI 도 v3.6.7(`~/.local/bin/argocd`). 클러스터/Argo CD/CLI 가 없으면 전체 skip. 다른 컨텍스트는 `LEARN_KUBE_CONTEXT` (실제 클러스터에 절대 돌리지 않는다).
- CLI 는 `--port-forward --port-forward-namespace argocd` + `--insecure` 로그인(`--plaintext` 는 멈춘다) 이고 설정은 `argocd/.argocd/config`(gitignore). 오류는 stderr 의 JSON 한 줄이라 `conftest.argocd()` 가 port-forward 잡음만 걸러 메시지를 남긴다. `argocd admin …` 은 kube API 로 동작하므로 `--context`/`-n argocd` 를 준다.
- Gitea 는 Argo CD 가 `http://gitea.gitea.svc.cluster.local:3000/learn/<repo>.git` 로 읽고 호스트는 `kubectl port-forward` 로 push 한다 (`gitea` 세션 픽스처, `repo` 모듈 픽스처 `learn-NN-<uuid>`, 끝나면 삭제). 모듈마다 네임스페이스 `learn-argocd-NN` 과 `apps` 픽스처(끝나면 `delete_app` cascade) 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다.
- Git 을 바꾼 뒤엔 `refresh(name)`(= `app get --refresh`) 로, 자격 증명/설정을 바꾼 뒤엔 hard refresh 로 비교를 강제한다 (폴링 3분). `argocd-cm`/`argocd-rbac-cm`/`argocd-notifications-cm` 은 핫리로드지만 `timeout.reconciliation` 과 `argocd-cmd-params-cm` 은 컨트롤러 재시작이 필요하다. 설정을 바꾼 테스트는 원래 키만 남기고 되돌린다.
- `BeforeHookCreation` 으로 다시 만든 훅 Job 엔 `argocd.argoproj.io/hook-finalizer` 가 남아 앱/네임스페이스 삭제가 멈춘다 → `strip_hook_finalizers(ns)`. PostSync 훅은 앱이 Synced/Healthy 가 된 뒤 돌므로 완료 판단은 `operationState.phase == Succeeded` 로 한다. 자동 sync 는 기본 `retry.limit 5` 라 실패 뒤 다음 커밋이 5분 넘게 막힌다 (`app terminate-op`).
- Git webhook: Gitea 는 Gitea/Gogs/GitHub 헤더를 다 보내므로 argocd-server 엔 `webhook.gogs.secret` + `https://argocd-server.argocd.svc/api/webhook`(Gitea 에 `GITEA__webhook__SKIP_TLS_VERIFY=true`). Gitea hook PATCH 는 secret 을 못 바꾼다(새로 만든다). ApplicationSet 컨트롤러(:7000) 는 Gitea payload 를 못 읽으므로 `argocd.argoproj.io/application-set-refresh=true` 애노테이션으로 재조정한다. 설치 직후 appset 컨트롤러는 `server.secretkey` 경쟁으로 webhook 서버 없이 뜨므로 install.sh 가 한 번 재시작한다.
- kind 노드에 미리 있는 이미지: nginx 1.27/1.28-alpine, busybox 1.36, hashicorp/http-echo 1.0, python 3.12-alpine (12장 sink). 다른 이미지를 쓰면 pull 시간이 든다.

## dbt
- 실습용 dbt 프로젝트는 `dbt/project/` 하나다 (어댑터 DuckDB). 장마다 `models/NN_제목/` 폴더를 추가하고 seeds/macros/snapshots 도 같은 프로젝트에 둔다.
- 테스트는 `tests/conftest.py` 의 `dbt` 픽스처(`dbtRunner`)로 그 프로젝트를 실행한다. 모듈마다 임시 DuckDB 파일을 쓰고 한 모듈 안의 테스트는 상태를 공유한다. target/logs 도 임시 디렉터리로 보낸다.
- 수동 실습은 `cd dbt/project && uv run dbt deps && uv run dbt run` (DB 는 `project/learn.duckdb`, gitignore).
- dbt_project.yml 의 on-run-start/end hook 이 dbtRunner 결과에 노드로 섞여 들어오므로 `conftest.py` 가 `results` 에서 빼고 원본을 `all_results` 에 둔다. 전역 hook/매크로는 `target.type` 으로 어댑터를 가드한다 (14장 Spark).
- 13장(Airflow 연계)은 airflow 주제에 있다: `airflow/dags/14_dbt_pipeline.py`, `airflow/tests/test_14_dbt_pipeline.py` (airflow venv 로 실행). 14장(dbt-spark)은 Java 17 이 없으면 skip.
- 뒤 장에서 모델이 늘면 앞 장의 "하류 목록" 단정이 깨진다. 정확한 목록 대신 부분집합이나 `--exclude path:` 로 쓴다.

## flink
- PyFlink(apache-flink) 로 배운다. 클러스터 없이 로컬 MiniCluster 로 실행하며, 공용 fixture 는 `flink/tests/conftest.py` (`env`/`batch_env`/`tenv_batch`/`tenv_stream`, 병렬도 2).
- Python 함수(map/udf)는 별도 Python worker 프로세스에서 돌므로 테스트에서 전역 카운터로 호출 횟수를 셀 수 없다. 결과를 `execute_and_collect()` 로 모아 assert 한다.
- 체크포인트/임시 파일은 `flink/.flink/`(gitignore) 또는 pytest `tmp_path` 에 둔다.
- Kafka 가 필요한 장(09)은 testcontainers(docker) 와 커넥터 jar(`flink/jars/`, gitignore, 없으면 테스트가 받는다) 를 쓰고 docker 가 없으면 skip. 단일 브로커는 트랜잭션 로그 복제 계수를 1 로 줘야 exactly-once 가 된다.
- 12장은 kind `kind-learn` + Flink Kubernetes Operator(네임스페이스 `flink-operator`, webhook 없이 helm 설치) + `apache/flink:2.4.0-java17` 이미지가 없으면 skip. 네임스페이스 `learn-flink-12` 를 만들고 지운다.
- 로컬 기본 병렬도는 코어 수(48)라 셔플 잡이 멈추거나 네트워크 버퍼 부족으로 죽는다. 환경을 직접 만들 때도 병렬도를 작게 고정한다. 로컬 `process` 모드는 loopback(드라이버 스레드) 이라 전역 상태가 보이지만 클러스터에선 아니다.
- PyFlink 를 subprocess 로 띄우는 테스트는 같은 JVM 을 쓰지 않도록 새 프로세스에서 돌리고, `rest.port` 를 고정하지 않는다(좀비 JVM 이 포트를 쥔다).

## kafka
- 브로커는 `kafka/docker-compose.yml`(단일 노드 `127.0.0.1:19092` + Schema Registry `:18081`) 과 `docker-compose.cluster.yml`(3 브로커 `:29092~29094`, 05~06장) 로 띄운다. 둘은 동시에 띄운다. 테스트는 해당 서비스가 없으면 그 장만 skip 된다.
  다른 브로커로 돌리려면 `LEARN_KAFKA_BOOTSTRAP` 으로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 토픽은 `tests/conftest.py` 의 `topic` 픽스처로 만든다 (`learn-<prefix>-<uuid>`, 테스트 끝나면 삭제). consumer group id 도 uuid 를 붙여 실행 간 상태가 섞이지 않게 한다.
- `auto.create.topics.enable=false` 다. 토픽은 항상 명시적으로 만든다.
- 05~06장은 `docker kill` 로 브로커를 죽였다 살린다. 관찰은 세션 공용 `cluster_admin` 하나로 하고(새 AdminClient 를 반복 생성하면 멈춘다) 모든 future 에 `result(timeout=)` 을 건다. 조건 대기는 `wait_for`/`wait_value` 를 쓴다 (조건식 안의 `:=` 금지).
- 13장은 pyspark 로 Kafka 를 읽는다 (Java 17, 첫 실행 때 Maven 에서 커넥터 jar 다운로드). `.spark/` 는 gitignore.

## iceberg
- pyiceberg 로 배운다 (Spark/JVM 없음). 테스트는 `tests/conftest.py` 의 `catalog` 픽스처로 `tmp_path` 에 sqlite `SqlCatalog` + `file://` warehouse 를 만든다. 테이블 디렉터리는 `<warehouse>/<ns>/<table>` (`.db` 접미사 없음).
- required 열에는 `nullable=False` arrow 열을 넣어야 append 된다 (`conftest.rows` 가 만들어 준다).
- 11장(REST 카탈로그 + RustFS) 은 `iceberg/docker-compose.yml` 로 띄우고 `.env`(`.env.example` 참고) 가 필요하다. 없으면 skip. 12장(Spark) 은 `uv sync --group spark` + Java 17, 없으면 skip. `.spark/` 는 gitignore.

## spark
- `tests/conftest.py` 의 session 스코프 `spark` 픽스처(`local[2]`, `shuffle.partitions=4`, UI off)를 모든 테스트가 공유한다. warehouse/tmp 는 `spark/.spark/`(gitignore). 설정을 바꾸는 테스트는 function 스코프 픽스처나 try/finally 로 반드시 되돌린다 (다음 테스트로 샌다).
- 계획 검사는 `df._jdf.queryExecution().executedPlan().toString()` 로 한다 (`explain()` 은 None 반환). Spark Connect 세션에서는 불가.
- 테스트 대상 예제 잡은 `jobs/`, k8s 매니페스트는 `manifests/NN-제목/`. 12장 k8s 테스트는 kind `kind-learn` + `apache/spark:4.3.0` 이미지가 없으면 skip 하고, 네임스페이스 `learn-spark-12` 를 만들고 지운다.
- Spark Connect 세션은 classic 세션이 있는 프로세스에서 못 만든다(`SESSION_ALREADY_EXIST`). 검증은 subprocess 로.

## databricks
- 실제 워크스페이스 없이 진행한다. SDK/CLI 는 진짜, 서버는 로컬 대체물(Unity Catalog OSS docker, mock REST 서버, Spark Declarative Pipelines, 로컬 MLflow). `.env` 에 `DATABRICKS_HOST`/토큰이 있어야 09장이 돌고 없으면 skip (운영 워크스페이스에 절대 돌리지 않는다).
- Databricks CLI 는 `databricks/.cli/databricks`(gitignore) 또는 `DATABRICKS_CLI`, PATH 순으로 찾는다 (`tests/conftest.py`의 `cli_path`). 없으면 CLI 장은 skip.
- 인증 테스트는 `clean_env` fixture(DATABRICKS_* 제거, `DATABRICKS_CONFIG_FILE` 을 없는 파일로, HOME 임시) 위에서 한다. `Config()`는 생성 시점에 인증 체인을 돌리므로 자격 증명 없이 만들 수 없고, host 가 있으면 `/.well-known/databricks-config` 를 조회하므로 가짜 host 에는 `retry_timeout_seconds=1, http_timeout_seconds=2` 를 준다 (안 주면 최대 300초 멈춘다).
- 로컬 산출물은 `databricks/.databricks/`, `mlruns/`(gitignore) 에 둔다. MLflow 3 는 import 만 해도 cwd 에 `mlflow.db`/`mlruns/` 를 만들므로 테스트는 tracking URI 와 `create_experiment(artifact_location=)` 을 tmp 로 준다.
- 07장 `spark-pipelines`(pyspark[connect], Java 17) 는 실행마다 새 Spark Connect 서버를 띄운다. 두 번째 run 이 이어지려면 Hive metastore 가 필요하고 static conf 는 spec 의 `configuration` 으로 못 주므로 fixture 가 `SPARK_CONF_DIR/spark-defaults.conf` 로 준다.

## terraform
- terraform 1.17.3 바이너리(`~/.local/bin/terraform`, README 설치 방법) 를 subprocess 로 돌린다. 없으면 전체 skip. 실습 HCL 은 `configs/NN-제목/`, 테스트는 그 폴더를 `tmp_path` 로 복사해(`workdir` 픽스처, 모듈 스코프) init/plan/apply 하고 결과는 `show -json`/`output -json` 으로 assert 한다. state/`.terraform/` 은 레포에 남기지 않는다.
- 프로바이더 플러그인은 `terraform/.terraform.d/plugin-cache`(gitignore, `TF_PLUGIN_CACHE_DIR`) 에 캐시한다. 캐시가 먹으려면 `configs/*/.terraform.lock.hcl` 이 있어야 하므로 새 config 를 만들면 그 폴더에서 `terraform init -backend=false` 로 lock 파일을 만들어 커밋한다.
- 08장 Docker 프로바이더는 로컬 docker, 09장은 kind `kind-learn`(네임스페이스 `learn-tf-09`) 이 없으면 skip. 07/11/13장의 AWS 는 `moto[server]`(pyproject 의존성) 를 `moto` 세션 픽스처가 빈 포트에 띄워 쓴다 (LocalStack `latest` 는 2026.12 부터 라이선스 필요). 프로바이더/백엔드/boto3 모두 `aws_env(moto)` 의 `AWS_ENDPOINT_URL` + 더미 키로 moto 를 본다. 실제 클라우드 자격 증명은 절대 쓰지 않는다.
- AWS 엔드포인트는 `127.0.0.1` 로 둔다(Go 리졸버는 `<계정ID>.localhost` 를 못 푼다). 11장은 aws 프로바이더를 `~> 6.22.0` 으로 고정한다 — 6.23+ 는 S3 버킷 태그를 S3 Control(`<계정ID>.<호스트>`) 로 읽어 mock 에서 DNS 오류가 난다. 13장(S3 없음)은 최신 6.75. moto 는 세션 공용이라 07장의 `tfstate` 버킷이 남아 있으니 "비어 있음" 대신 자기 리소스만 확인한다. SQS 생성/삭제는 프로바이더 전파 대기로 각 25초쯤 걸린다 (11장 1분 40초, 13장 2분 30초).
- lock 파일 없이 `init` 하면 캐시의 프로바이더 바이너리를 덮어쓰므로 실행 중인 프로바이더가 있으면 `text file busy` 가 난다. 그런 테스트는 캐시 복사본(`TF_PLUGIN_CACHE_DIR` 을 tmp 로) 에서 돌린다.

## snowflake
- 실 계정 없이 진행한다. 클라이언트(커넥터 4.8.1/Snowpark/CLI/dbt-snowflake)는 진짜, 서버는 fakesnow(DuckDB). `tests/conftest.py` 의 `fake`(모듈 스코프 `fakesnow.patch()`) → `conn`/`cur`(모듈 전용 DB `LEARN_NN.PUBLIC`, 모듈 안 테스트는 상태 공유). patch 는 모듈 스코프다: 커넥터 자체 동작(02장 커서/바인딩/pandas)과 09~11장(Snowpark/CLI/dbt)은 진짜 커넥터로 `fakesnow_server` 픽스처(HTTP 서버)에 붙는 `server_conn`/`server_cur` 를 쓰므로 세션 스코프로 올리지 않는다. 서버는 세션 동안 DuckDB 하나를 공유하니 DB 이름 `LEARN_NN` 으로 나눈다.
- 12장(실 계정)은 `.env`(`.env.example` 참고) 의 `SNOWFLAKE_ACCOUNT/USER/PASSWORD` 가 없으면 skip (운영 계정에 절대 돌리지 않는다). Snowflake CLI 는 `uv tool install snowflake-cli==3.36.0` 으로 따로 설치한다 (`snow` 가 PATH 에 없으면 CLI 장 skip).
- fakesnow 는 Snowflake 보다 관대하고 일부가 빠져 있다(웨어하우스, Time Travel, Stream/Task, RBAC, qmark 바인딩, `NUMBER(38,0)` 은 BIGINT). 노트에는 공식 문서와 대조한 것만 쓰고, fakesnow 고유 동작은 "fakesnow 기준" 이라고 표시한다.
- 11장 dbt 프로젝트는 `snowflake/dbt_project/` (profiles.yml 은 테스트가 tmp 에 생성, target/logs 도 tmp). 로컬 산출물은 `snowflake/.snowflake/`(gitignore) 에 둔다.

## elasticsearch
- 서버는 `elasticsearch/docker-compose.yml`(단일 노드 `127.0.0.1:19200`, nori 포함 이미지를 `Dockerfile` 로 빌드) 또는 docker 를 못 쓰면 `scripts/es-local.sh up`(공식 tar.gz 를 `.es/`(gitignore) 에 풀어 로컬 프로세스, 같은 포트) 로 띄운다. 08장 3 노드는 `docker-compose.cluster.yml` 또는 `scripts/es-local.sh cluster-up`(`:19201~19203`). 테스트는 서버가 없으면 skip. 다른 서버는 `LEARN_ES_URL` 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다).
- 인덱스는 `tests/conftest.py` 의 `index` 픽스처로 만든다 (`learn-<prefix>-<uuid>`, 테스트 끝나면 삭제). 단일 노드라 replica 가 있으면 yellow 이므로 테스트 인덱스는 보통 `number_of_replicas: 0` 으로 만든다.
- 검색 가시성은 refresh 에 달려 있다. 색인 뒤 검색하는 테스트는 `refresh="wait_for"` 또는 `indices.refresh()` 를 명시한다.
- 15장은 kafka 주제의 브로커(`127.0.0.1:19092`) 가 필요하고 없으면 skip.

## opensearch
- 서버는 `opensearch/docker-compose.yml`(`learn-opensearch:3.10.1` = 공식 3.10.1 + analysis-nori 를 `Dockerfile` 로 빌드, 단일 노드 `https://127.0.0.1:19250`, 보안 플러그인 on: 데모 인증서 + `admin`/`LEARN_OPENSEARCH_PASSWORD`(`.env`, 2.12+ 는 강한 비밀번호 필수), `--profile dashboards` 로 Dashboards `:15601`) 와 `docker-compose.cluster.yml`(3 노드 `learn-os1~3` `:19251~19253`, `node.store.allow_mmap=false`: 호스트 `vm.max_map_count` 65530, 08장) 로 띄운다. 서버가 없으면 전체 skip, 클러스터가 없으면 08장 skip. 다른 서버는 `LEARN_OPENSEARCH_URL` (실제 운영 클러스터에 절대 돌리지 않는다). 데모 설정은 인증 실패를 `security-auditlog-*` 에 쌓는다.
- 테스트는 `tests/conftest.py` 의 `osc`/`cluster_osc`(세션) 와 `index(prefix, **body)`(`learn-<prefix>-<uuid8>`, 끝나면 삭제), `wait_for`, `docker`/`node(name, stop|start)` 를 쓴다. 단일 노드라 테스트 인덱스는 `number_of_replicas: 0`. 검색 전 `refresh=True|"wait_for"`.
- opensearch-py 3.2 함정: 응답은 dict, `timeout=`/`params={"timeout"}` 은 HTTP 타임아웃으로 가로채므로 API 의 timeout 은 `osc.http.get("/path?timeout=10s")` 처럼 URL 에 쓴다. 플러그인 REST 는 `osc.http.get/post/put/delete(path, body=)`(PATCH 는 `transport.perform_request`, `ignore=` 없음). body 의 `from` 은 `"from"`, PIT 는 `create_pit/get_all_pits/delete_pit`, stats metric 은 `merge`(응답 키 `merges`), `cluster.state(metric="cluster_manager_node")`. SQL 플러그인 오류 본문은 `e.info` 가 아니라 `e.error` 문자열, `format=csv` 는 Content-Type `plain/text` 라 역직렬화 실패(requests 로).
- 비동기 동작은 `wait_for`: ISM 의 `ism_template` 연결/`remove` 반영(수백 ms), ISM 잡 단계(`job_interval` 최소 1분 → 11장 6분), ML 모델 등록/배포 태스크, Data Prepper 기동/적재. ISM 은 `plugins.index_state_management.job_interval: 1`/`jitter: 0` 을 persistent 로 넣었다 되돌린다.
- 12장 보안: 역할 `write` 만으로는 `index()` 가 `indices:data/write/bulk` 403 → `cluster_composite_ops`, `info()` 는 `cluster:monitor/main` 필요. backend_role/사용자 이름에도 uuid 를 붙인다(이전 실행의 매핑이 겹친다). 14장: 단일 노드는 `plugins.ml_commons.only_run_on_ml_node=false` + `jvm_heap_memory_threshold=100`(1GB 힙은 85% 에 걸려 `Memory Circuit Breaker is open`), 모델(all-MiniLM-L6-v2) 은 등록을 남겨 재사용하고 undeploy 만 한다. lucene cosinesimil 점수는 `(1+cos)/2`, `hybrid` 는 파이프라인 없이 돌리면 오류 없이 깨진 결과.
- 15장: 스냅샷 volume 은 root 소유면 `cannot create blob store`(Dockerfile 이 디렉터리를 미리 만든다, 옛 volume 은 `docker exec -u root ... chown`). 명시한 설정 키는 `defaults` 에서 빠진다. alerting webhook 수신기는 docker 네트워크 게이트웨이(`docker network inspect opensearch_default`) `:19350` 에 바인딩. 16장: kafka 주제 브로커(`kafka_default` 네트워크, 컨테이너 안 `kafka:9092`) + Data Prepper(`--profile prepper`, 테스트가 `--no-deps` 로 띄우고 지운다; `depends_on` 때문에 compose 파일을 고친 뒤 `--no-deps` 없이 올리면 opensearch 컨테이너가 재생성된다). kafka source 는 `encryption.type: none` 필수(기본 ssl). 호환 설정 `compatibility.override_main_response_version` 은 3.x 에서 제거.

## presto
- PrestoDB 다 (Trino 아님). 서버는 `presto/docker-compose.yml`(Java coordinator `127.0.0.1:18090` + Java worker, HMS, PostgreSQL `:15434`, RustFS `:19002`) 로 띄우고 `.env`(`.env.example` 참고) 가 필요하다. 없으면 전체 skip. 다른 클러스터는 `LEARN_PRESTO_HOST/PORT` 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다). trino 주제와 포트가 겹치지 않게 했으므로 둘을 동시에 띄울 수 있다.
- 클라이언트는 `presto-python-client`(모듈 `prestodb`, 2023 년 0.8.4 가 마지막) 다. `execute()` 가 결과를 끝까지 폴링해 버퍼링하므로 큰 결과는 `LIMIT` 을 건다. 파라미터는 서버 `PREPARE/EXECUTE` 로 바뀌어 3 왕복한다.
- 설정 파일은 `etc/`(coordinator/worker 의 config.properties, 공용 jvm.config/node.properties, catalog/). Hive 커넥터 이름은 `hive-hadoop2`, S3 설정은 `hive.s3.*`, coordinator 엔 `discovery-server.enabled=true` 가 필요하다 (Trino 와 다른 점). 카탈로그를 바꾸면 `docker compose restart presto presto-worker`.
- HMS(`apache/hive:standalone-metastore-4.2.1`) 가 S3 location 을 만들려면 AWS SDK v2 번들 jar 가 필요하다. `scripts/fetch-hms-jars.sh` 로 `.presto/jars/` 에 받아 compose 가 마운트한다 (없으면 `CREATE SCHEMA` 가 `Socket is closed by peer`). HMS 는 내장 Derby 라 메타데이터는 `"t$properties"` 로 본다.
- 11장(Presto C++ 워커)은 `--profile native`, 12장(비밀번호 인증)은 `--profile secure`, 14장(Trino 비교)은 `--profile compare` 로 추가 컨테이너를 띄운다. 해당 서비스가 없으면 그 장만 skip.
- native 프로필은 별도 coordinator(`127.0.0.1:18091`, `etc/native-coordinator/`) + C++ 워커(`etc/native-worker/`, 커넥터 이름 `hive`, S3 키는 `${AWS_S3_ACCESS_KEY}` 환경 변수) 다. 워커의 `presto.version` 은 coordinator 버전 문자열과 같아야 하고, coordinator 의 tpch 카탈로그는 `tpch.column-naming=STANDARD`(열 이름 `l_extendedprice`) 다. Hive 쓰기는 Parquet 만 된다.
- secure 프로필(`etc/secure-coordinator/`, HTTPS `127.0.0.1:18092`) 은 `scripts/make-secure-files.sh` 가 `.presto/secure/` 에 만든 keystore·PBKDF2 `password.db`·`rules.json` 복사본을 마운트한다. 테스트는 `conftest.secure_connect()` 로 붙고 rules.json/password.db 를 고쳤다가 되돌린다 (refresh 1초).
- 10장 리소스 그룹(`etc/resource-groups.json`, source `learn-queue` → `global.queue` 1 실행/2 큐) 과 spill 설정(`experimental.spiller-spill-path`, 풀 임계 0.3) 이 기본 클러스터에 들어 있다. 큐 상태는 `/v1/queryState` 로 본다.
- 13장은 워커를 우아하게 내리고(`shutdown.grace-period=10s`) `docker kill` 한다(coordinator `query.remote-task.max-error-duration=30s`). 끝나면 `docker compose up -d presto-worker` 로 되살리고 `system.runtime.nodes` 가 2 active 가 될 때까지 기다린다. 테스트 도중 compose 파일을 고치면 `up -d` 가 의존 컨테이너까지 재생성한다.
- compare 프로필(`etc/trino/`, Trino 484 `127.0.0.1:18093`) 은 같은 HMS/S3/PostgreSQL 을 본다. Hive 와 Iceberg 카탈로그가 스키마 이름 공간을 공유하므로 비교용 스키마 이름은 카탈로그마다 다르게 만든다. Trino 이미지엔 grep 이 없어 healthcheck 는 `/usr/lib/trino/bin/health-check`.
- 스키마/테이블은 `tests/conftest.py` 의 `unique()` 로 `learn_<prefix>_<uuid>` 이름을 만들고 테스트가 끝나면 지운다. 로컬 산출물은 `presto/.presto/`(gitignore) 에 둔다.

## trino
- 서버는 `trino/docker-compose.yml`(coordinator `127.0.0.1:18180` + worker, HMS `:19083`, PostgreSQL `:15432`, RustFS `:19010`) 로 띄우고 `.env`(`.env.example` 참고) 와 `jars/download.sh`(HMS 용 AWS SDK v2 번들) 가 필요하다. 없으면 전체 skip. 다른 클러스터는 `LEARN_TRINO_HOST/PORT` 로 지정한다 (실제 운영 클러스터에 절대 돌리지 않는다). presto 주제와 포트가 겹치지 않는다.
- 11장 보안 노드(`learn-trino-secure`, HTTPS `:18444`) 는 `etc/secure/setup.sh` 로 `.trino/secure/`(gitignore) 에 자체 서명 인증서와 bcrypt 비밀번호 파일을 만들어야 뜬다 (비밀번호 인증은 HTTPS 전용). 12장 FTE 클러스터는 `--profile fte`(`:18183`) 로 따로 띄우고 event listener 가 호스트 `18555` 로 이벤트를 보낸다. 해당 노드가 없으면 그 장만 skip.
- 설정은 `etc/`(coordinator/worker/secure/fte 별 config.properties, 공용 catalog/, exchange-manager, resource-groups). `catalog.management=dynamic` 이라 02장 `CREATE CATALOG` 가 `etc/catalog/` 에 파일을 쓴다. 카탈로그 파일을 바꾸면 `docker compose restart trino trino-worker`. HMS 4 는 pyiceberg 와 thrift 가 안 맞아 pyiceberg 공유는 `iceberg_jdbc`(PostgreSQL JDBC 카탈로그) 로 한다.
- 스키마/테이블은 `tests/conftest.py` 의 `unique()` 로 `learn_<prefix>_<uuid>` 를 만들고 끝나면 지운다. 10/12장은 워커를 `docker kill` 하므로 복귀는 `active_nodes()` 로 기다린다(재시작 중엔 쿼리가 503 으로 실패). 로컬 산출물은 `trino/.trino/`(gitignore).
- 13장 dbt-trino 는 `uv sync --group dbt` + `trino/dbt_project/`(profiles.yml 은 테스트가 tmp 에 생성). 14장(Airflow) 은 airflow 주제의 `dags/15_trino_pipeline.py`/`tests/test_15_trino_pipeline.py` 로 airflow venv 에서 돌린다.

## hadoop
- 서버는 `hadoop/docker-compose.yml` 의 `apache/hadoop:3.5.0` (NN + DN×3 + RM + NM×2 + JobHistory), `scripts/up.sh` 로 띄운다 (바인드 마운트 `.hadoop/<서비스>/` 를 777 로 만든 뒤 `compose up --wait`; 데몬이 `/data` 아래에 자기 디렉터리를 직접 만들어야 700 chmod 가 된다). 클러스터가 없으면 전체 skip.
- 컨테이너는 고정 IP(10.77.0.x) 를 갖고 `dfs.datanode.hostname=<IP>` 로 등록된다. 호스트 테스트는 WebHDFS(`127.0.0.1:19870`)/RM REST(`:18088`)/JobHistory(`:19888`) 로 붙고, WebHDFS 리다이렉트와 블록 읽기는 데이터노드 IP 로 직접 간다 (리눅스 전용). CLI 는 `conftest.hadoop()` 이 namenode 컨테이너에서 `docker exec` 로 돌린다.
- HDFS 작업 디렉터리는 `workdir` 픽스처(`/learn/<모듈>-<uuid>`, 모듈 스코프) 아래에서만 만들고 끝나면 지운다. 한 모듈 안의 테스트는 상태를 공유한다. 데몬을 죽이는 장(04/13)은 끝나면 반드시 되살리고 재복제/재등록을 `wait_for` 로 기다린다.
- 데이터노드 사망 판정은 20 초로 줄여 두었다 (`dfs.heartbeat.interval=1`, recheck 5000ms). `.hadoop/` 은 uid 1001 소유라 호스트에서 못 지운다 (README 의 docker 명령으로 지운다).
- `hadoop.env` 의 값은 `starter.sh` 가 `$VAR` 를 빈 값으로 펼치므로 경로는 절대 경로로 적는다 (`yarn.application.classpath`). 학습용으로 바꾼 기본값: NM 16 vcores, `yarn.nodemanager.resource.memory.enforced=false`(cgroups 없이 pmem 초과 kill), 재복제 `replication.work.multiplier=10`/`decommission.interval=5s`, `dfs.hosts.exclude=/data/dfs.exclude`(호스트 `.hadoop/namenode/dfs.exclude`, up.sh 가 touch).
- 12장(pyspark) 은 `uv sync --group spark` + Java 17, 없으면 skip. Spark 는 `HADOOP_USER_NAME=hadoop` 으로 NN RPC `127.0.0.1:18020` 에 붙는다. DataNode JMX 는 10 초 캐시.
- 14장 S3A 는 `scripts/fetch-aws-bundle.sh`(AWS SDK v2 번들 2.35.4 → `jars/`, gitignore, 컨테이너 `/opt/hadoop/jars` 로 마운트·`HADOOP_CLASSPATH`) 와 compose 의 RustFS(`127.0.0.1:19004`) 가 필요하고 없으면 S3 테스트만 skip. 자격 증명은 `.env`(`.env.example`) 또는 compose 기본값을 테스트가 `-D fs.s3a.*` 로 준다. 스트리밍/distcp 의 `-D` 는 다른 옵션보다 앞에.

## hive
- 서버는 `hive/docker-compose.yml`(HiveServer2 `127.0.0.1:10000`/Web UI `:10002`, HMS `:9083`, PostgreSQL `:15434`, `.env` 필요) 로 띄운다. docker 이미지(1.6GB)를 못 받으면 `scripts/hive-local.sh fetch && scripts/hive-local.sh up` 이 같은 구성을 `.hive/`(gitignore) 에서 로컬 프로세스로 띄운다 (Temurin 21 JRE 포함, Hive 4.2.1 은 Java 21 필요; PostgreSQL 만 compose). 테스트는 HS2 가 없으면 skip. 다른 서버는 `LEARN_HIVE_HOST/PORT` (실제 운영 클러스터에 절대 돌리지 않는다).
- ACID 는 공식 이미지 기본이 꺼져 있어 compose `SERVICE_OPTS` 와 `etc/hive-site.local.xml` 에서 `DbTxnManager`/`hive.support.concurrency=true`/compactor 를 켜 두었다. 설정을 바꾸면 `docker compose up -d` 또는 `scripts/hive-local.sh down && up`.
- impyla 는 `cursor()` 마다 새 HS2 세션을 연다. `SET`/`USE` 가 다른 cursor 에 안 보이므로 `conftest.run()`/`cur` 는 연결당 cursor 하나(`session_cursor`)를 재사용한다. 테스트 안에서 `conn.cursor()` 를 직접 만들지 않는다.
- 클라이언트는 impyla(`auth_mechanism="PLAIN"`, 비밀번호는 빈 문자열이면 거부되므로 아무 문자열). 모듈마다 `learn_NN_<uuid>` DB 를 만들고 CASCADE 로 지운다 (`db` 픽스처). `conn` 은 테스트마다 새 HS2 세션(SET 이 새지 않게).
- compose 는 `.hive/data` 를 `/opt/hive/data` 와 호스트 절대 경로(`${PWD}/data`) 두 곳에 마운트한다 (11~12장 pyiceberg/Spark 가 같은 `file:` 경로를 읽도록). 그래서 `docker compose` 는 반드시 `hive/` 에서 실행한다. 호스트의 `hive/data` 는 `.hive/data` 로 가는 심링크(gitignore, conftest/스크립트가 만든다): 경로에 `.`/`_` 로 시작하는 디렉터리가 끼면 ACID 테이블이 0행으로 읽히므로 `.hive/...` 를 LOCATION 으로 쓰지 않는다.
- 12장(Spark)은 `uv sync --group spark` 와 `scripts/hive-local.sh fetch` 가 받은 Hive 4.2.1 jar + Java 21(`.hive/jre`) 이 없으면 skip. Spark 4 내장 Hive 클라이언트는 HMS 4.2 와 비호환이라 그 jar 를 `spark.sql.hive.metastore.jars=path` 로 준다.
- 14장은 `uv sync --group airflow` 가 없으면 Airflow 부분 skip. dbt-hive 는 impyla 0.22 를 고정해 `hive/dbt_project/`(별도 pyproject/uv.lock) 에서 `uv run --project dbt_project dbt …` 로 subprocess 실행한다. HMS 4.2 는 옛 Thrift `get_table` 을 없애서 pymetastore/pyiceberg/hmsclient(Airflow)/Spark 내장 클라이언트가 테이블 조회에 실패한다 (`get_table_req` 를 쓰거나 Hive 4 jar).
- 웨어하우스는 로컬 파일시스템 `.hive/data/warehouse`. Location 문자열은 `conftest.host_path()` 로 호스트 경로로 바꿔 파일을 본다. `LOAD DATA LOCAL` 용 파일은 `.hive/data/staging` 에 두고 HS2 가 보는 경로는 `hs2_path()` (docker 모드 `/opt/hive/data/staging`).

## starrocks
- 서버는 `starrocks/docker-compose.yml` 의 `starrocks/allin1-ubuntu:4.1.9`(FE+BE+feproxy 한 컨테이너, MySQL `127.0.0.1:19030` root/비밀번호 없음, HTTP(feproxy) `:18030`) + RustFS(`:19000`) + Iceberg REST(`:18182`). `.env`(`.env.example` 참고) 가 필요하다. FE/BE 설정은 `conf/fe.conf`/`conf/be.conf` 를 바인드 마운트한다(Arrow Flight SQL 포트 `19408`/`19419`, entrypoint 가 `priority_networks` 를 덧붙이므로 읽기 전용 마운트 금지). FE meta/BE storage 는 `.starrocks/`(gitignore) 바인드 마운트다 (FE 는 meta 디렉터리 여유가 5GB 미만이면 기동 거부). 서버가 없으면 전체 skip.
- 테스트는 `tests/conftest.py` 의 `conn`(세션) 과 `db`(모듈마다 `learn_NN_<uuid>` DB, 끝나면 `DROP ... FORCE`) 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. Stream Load 는 `stream_load()` 헬퍼(feproxy 경유), S3 는 `s3_client()`/`s3_props()`. 적재 label 과 Routine Load 토픽은 uuid 를 붙인다 (label 은 DB 를 지워도 FE 가 기억한다).
- 11장은 kafka 주제의 브로커(컨테이너 안 주소 `kafka:9092`, 네트워크 `kafka_default`) 가 없으면 skip. 14장(shared-data)은 `scripts/shared-data-up.sh` 로 띄운 두 번째 컨테이너(`127.0.0.1:19031`) 가 없으면 skip. 이 스크립트는 호스트 inotify 한도 때문에 FE 가 죽지 않도록 `bdb/je.properties` 를 미리 넣는다. 기동이 실패한 meta 는 컨테이너 안에서 `.starrocks/sd-*` 내용을 지우고(root 소유) 다시 띄운다.
- 비동기 동작(MV 리프레시, 동적 파티션, Routine Load, 쿼리 프로필, 외부 카탈로그 백그라운드 갱신)은 `wait_for` 로 기다린다. `last_query_id()` 는 직전 문장(SET 포함) 의 id 다. `count(*)` 만 있는 쿼리는 `MetaScan` 이라 프루닝 검사에는 `sum(v)` 을 쓴다. BE 가 끊은 오류(메모리/big query 한도) 는 pymysql 1064 `ProgrammingError`, 권한 거부는 5203 `OperationalError` 다.

## hudi
- Hudi 1.2.0 을 pyspark 4.1.1 + `hudi-spark4.1-bundle_2.13`(`spark.jars.packages`, `~/.ivy2.5.2` 캐시) 로 배운다. pyspark 4.1.2+ 는 Jackson 2.21 이라 CDC/스트리밍이 깨지므로 올리지 않는다. Spark 4.1 배포본에 없는 `parquet-variant` 를 `conftest.py` 가 같이 받는다 (없으면 upsert 가 `NoClassDefFoundError`). Java 17.
- 세션 `spark` 픽스처(`local[2]`, Kryo, HoodieSparkSessionExtension + HoodieCatalog, warehouse `.spark/`(gitignore)) 를 공유하고 테이블은 `tmp_dir` 에 만든다. 공용 헬퍼는 `test_01`(`write`/`timeline`/`props`), `test_03`(`MOR`/`data_files`), `test_10`(`actions`/`commits`/`pending`) 에서 import 한다. SQL 테이블/프로시저는 카탈로그 등록이 필요하므로 `CREATE TABLE ... LOCATION` 뒤 반드시 DROP.
- 타임라인은 v2(`.hoodie/timeline/`, 완료 파일 `<instant>_<완료시각>.commit`, Avro). 완료된 커밋의 requested/inflight 파일도 남으므로 pending 을 셀 때는 완료 파일이 없는 instant 만 고른다. bulk_insert 는 입력 파티션(2)마다 파일을 만든다.
- 동시 writer 실험은 같은 세션의 파이썬 스레드 2개 + 1만 행 배치로 한다. Spark 4 는 datasource 쓰기 예외를 `DATA_SOURCE_EXTERNAL_ERROR` 로 감싸 원인 문장이 안 오므로 메시지로 assert 하지 말고 결과(타임라인/행) 로 본다. 프로시저의 버전 이름은 enum 그대로(`'SIX'`, `'NINE'`), 틀리면 조용히 실패한다.
- hudi-rs 는 Python `hudi==0.7.0`. 쿼리 타입은 `HudiQueryType` enum 만 받고 증분 범위 의미는 docstring 과 달리 Spark 와 같다(begin 포함, end 제외).


## clickhouse
- 서버는 `clickhouse/docker-compose.yml`(`clickhouse-server:26.12.9.19-ubuntu` 단일 노드 HTTP `127.0.0.1:18123`/네이티브 `:19009`/Prometheus `:19363`, RustFS `:19020`, Iceberg REST `:18184`; `--profile cluster` 로 Keeper + `ch1` `:18124`/`ch2` `:18125`) 로 띄우고 `.env`(`.env.example` 참고, `LEARN_CH_PASSWORD` 필수: 비밀번호가 없으면 26.x 이미지가 localhost 에만 연다) 가 필요하다. 없으면 전체 skip. 다른 서버는 `LEARN_CH_HOST/LEARN_CH_HTTP_PORT` (실제 운영 클러스터에 절대 돌리지 않는다). 서버 설정은 `config/main/learn.xml`(로그 flush 1초, `user_files_path=/learn-data`, backups 디스크 `/backups`, prometheus, remote_servers), 클러스터는 `config/cluster/`(cluster secret 은 `.env` 비밀번호를 `from_env` 로).
- 테스트는 `tests/conftest.py` 의 `ch`(모듈마다 `learn_NN_<uuid>` DB, 끝나면 DROP SYNC) 와 `q/q1/cmd/run/flush_logs/parts/wait_for/docker_exec` 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 결정적 결과가 필요한 INSERT 는 `async_insert=0`, 파트 수를 세는 테스트는 `SYSTEM STOP MERGES` 로 머지를 막는다. 스킵 인덱스/read_rows 측정은 `use_query_condition_cache=0`, 쿼리 캐시 테스트는 먼저 `SYSTEM DROP QUERY CACHE`.
- clickhouse-connect 함정: `EXPLAIN AST` 는 `raw_query(fmt="TSVRaw")`, `FORMAT Null`/`SET`/BACKUP 은 `command()`, `query_id` 를 주면 `system.query_log` 와 짝 짓는다(`query_log` 헬퍼). 프로필 `readonly=1` 사용자는 클라이언트가 설정을 보내기 전에 거부한다("Setting … is readonly"). GRANT 한 역할은 새 세션부터 켜진다.
- 15장은 kafka 주제의 브로커(`127.0.0.1:19092`, 컨테이너를 `kafka_default` 네트워크에 붙인다) 가 없으면 skip. 16장은 cluster 프로필이 없으면 skip 하고 `ch2` 를 `docker kill`/`start` 한다(Keeper 세션 30초 뒤 `active_replicas` 감소). 17장 StarRocks 비교는 `127.0.0.1:19030` 이 없으면 그 테스트만 skip (StarRocks FE 는 호스트 inotify 한도로 못 뜨면 `fe/meta/bdb/je.properties` 에 `je.log.detectFileDelete=false`).
- 14장은 RustFS 의 `learn`/`warehouse` 버킷을 테스트가 만들고 `allow_insert_into_iceberg=1` 로 REST 카탈로그에 쓴다. 복제 테이블의 중복 제거는 `INSERT VALUES` 블록만 되고 `INSERT SELECT` 는 안 된다(`insert_deduplication_token`). 자동 sync 성격의 비동기 동작(머지, TTL, 분산 큐, 복제 따라잡기, Kafka 소비) 은 `wait_for` 로 기다린다.

## postgres
- 서버는 `postgres/docker-compose.yml` 의 `postgres:19.0` 3대: primary `learn-postgres`(`127.0.0.1:15440`), 물리 standby `learn-postgres-standby`(`:15441`, `scripts/standby-entrypoint.sh` 가 첫 기동 때 `pg_basebackup -R -C -S standby1`), 논리 구독자 `learn-postgres-sub`(`:15442`, 컨테이너 안 호스트명 `postgres-sub`). `.env`(`.env.example` 참고, `LEARN_PG_PASSWORD`/`LEARN_PG_REPL_PASSWORD`) 가 필요하고 서버가 없으면 전체 skip, standby/구독자가 없으면 11/12장만 skip. 다른 서버는 `LEARN_PG_HOST/PORT` (실제 운영 서버에 절대 돌리지 않는다).
- 설정은 `config/primary.conf`(`-c config_file=` 로 통째로 대체: wal_level logical, archive_mode on → 데이터 볼륨 안 `/var/lib/postgresql/archive`, summarize_wal, track_commit_timestamp, max_prepared_transactions 10, autovacuum_naptime 5s, deadlock_timeout 1s, pg_stat_statements+auto_explain preload) 와 `config/standby.conf`/`config/subscriber.conf`. 바꾸면 `docker compose restart`. 아카이브는 무한히 자라므로(5GB 까지 간 적 있음) 14장이 `pg_archivecleanup` 으로 지운다.
- 테스트는 `tests/conftest.py` 의 `db`(모듈마다 `learn_NN_<uuid>` DB, 끝나면 `DROP ... WITH (FORCE)`)/`conn`(모듈 autocommit)/`admin`/`tx` 와 `q/q1/rows/run/wait_for/docker_exec/psql/docker_logs/compose/recreate_standby` 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 누적 통계(`pg_stat_user_tables` 등) 는 트랜잭션 끝에 flush 되므로 `pg_stat_force_next_flush()` 뒤 문장 하나를 더 실행하고 본다. 수동 VACUUM/체크포인트를 관찰하는 테이블은 `autovacuum_enabled = false`(naptime 5s 가 먼저 치운다). `count(*)` 는 Index Only Scan 이 되어 힙 I/O 가 안 보이니 `sum(length(col))` 로 스캔한다.
- 04장은 primary 를 `docker kill -s KILL` 뒤 `docker start`, 11장은 standby 를 `compose stop/start` 하고 마지막에 승격시킨 뒤 `recreate_standby()`(컨테이너+볼륨 삭제 후 재생성) 로 되돌린다. standby 재시작은 모듈 연결을 끊으므로 standby 연결은 function 스코프(`sb`) 로 잡는다. standby 설정(hot_standby_feedback 등) 은 컨테이너 안 psql 의 `ALTER SYSTEM` 한 문장씩 + reload 로 바꾸고 되돌린다. 복구 인스턴스(PITR)/standby 는 `max_prepared_transactions` 같은 값이 primary 이상이어야 뜬다.
- 12장 논리 복제: 구독자 쪽에 같은 이름의 DB 를 만들고 끝에 subscription 을 먼저 지운다(안 지우면 primary 슬롯이 남아 WAL 이 쌓인다). row filter/column list 는 replica identity 를 덮어야 한다(42P10). `docker logs --since` 는 `Z` 가 붙은 UTC 로 준다(없으면 로컬 시각으로 해석). `docker exec` 로 띄운 `pg_recvlogical` 은 클라이언트를 죽여도 남으니 컨테이너 안에서 `pkill -INT`. apply worker 는 `session_replication_role = replica` + 빈 search_path 라 트리거 함수는 스키마를 명시한다. `pg_logical_emit_message(false, ...)` 는 `flush = true` 를 줘야 바로 디코딩된다.
- PG19 에서 바뀐 것: pg_lsn 출력이 `0/00000000` 처럼 0 패딩, DETACH CONCURRENTLY 뒤 CHECK 가 안 남는다, NOT NULL 도 `pg_constraint` 에 들어가므로 PK 는 `contype = 'p'` 로 찾는다, `SHOW lc_collate` 없음(`pg_database.datcollate`), `FOR ALL SEQUENCES` publication, `CREATE EXTENSION` 없는 확장은 0A000, 없는 역할 로그인도 `password authentication failed`. 호스트 세션 TZ 가 +09 라 relpartbound 같은 출력은 `SET timezone = 'UTC'` 로 고정한다.

## rabbitmq
- 서버는 `rabbitmq/docker-compose.yml` 의 `rabbitmq:4.4.2-management` 단일 노드(`learn-rabbitmq`, AMQP `127.0.0.1:19672`, 관리 `:19680`, Prometheus `:19692`, stream `:19552`, MQTT `:19883`, 사용자 `learn`/`LEARN_RABBITMQ_PASSWORD` 기본 `learn-rabbit-pw0`) 와 `docker-compose.cluster.yml` 의 3 노드(`learn-rmq1~3`, AMQP `29672~29674`, 관리 `29680~29682`, `net_ticktime = 10`, 11/14장). 둘 다 `rabbitmq_default` 네트워크라 컨테이너끼리 `rmq1:5672` 로 닿는다. 서버가 없으면 전체 skip, 클러스터가 없으면 11/14장 skip. 설정은 `config/single|cluster/rabbitmq.conf`+`enabled_plugins`(management/prometheus/stream/mqtt/shovel/federation). 4.4 는 `transient_nonexcl_queues` 등 deprecated feature 를 막으므로 큐는 durable 로 선언한다(아니면 541 로 연결이 닫힌다).
- 클라이언트는 pika 1.5 의 스레드 안전 `pika.Connection`(`BlockingConnection` 은 deprecated, `tx_*`/Parameters 목록 failover 는 BlockingConnection 만) 이고 consumer 콜백은 다른 스레드에서 온다 → `conftest.consume_n`(Event) 으로 모은다. 큐/익스체인지는 `declare_queue`/`declare_exchange`(`learn-<prefix>-<uuid>`, 모듈 끝에 삭제), 관리 API 는 `Mgmt`, 비동기(통계 5초, Raft, 알람) 는 `wait_for`. 통계(`messages`) 는 늦으므로 즉시 값은 `queue_declare(passive=True)`. 내 연결을 찾을 땐 `client_properties={"connection_name": …}` → `user_provided_name`.
- 03/05/06장은 단일 노드를 `docker restart`/`kill`, 11장은 클러스터 노드를 kill/start 하고 테스트마다 autouse 로 되살린다(classic 큐는 net tick 뒤 `404 due to timeout`). 12장은 메모리/디스크 알람을 켰다 끈다(`set_disk_free_limit` 은 GB 까지). 08장 rstream(키는 bytes, 콜백 async), 13장 `rabbitmq-amqp-python-client`(qpid-proton sdist → `uv tool install cmake swig` 필요; vhost 는 URI 끝 `/`, 애노테이션 키는 `proton.symbol`, consumer 는 handler 예외로 `run()` 을 빠져나온 뒤 close, publisher 를 닫고 큐 삭제) + paho MQTT(구독 큐 `mqtt-subscription-<cid>qos<N>`), 14장 Kafka 비교는 `127.0.0.1:19092` 없으면 skip.
- 4.3+ consumer timeout 은 quorum 전용(`x-consumer-timeout`) 이고 채널을 닫지 않고 cancel+requeue 한다. quorum 의 delivery-count 는 nack(requeue) 로는 안 오르고 reject/채널 종료로 오른다(기본 limit 20). 스트림은 auto_ack/basic_get 이 540 NOT_IMPLEMENTED. 로컬 산출물은 `rabbitmq/.rabbitmq/`(gitignore).

## kafka-connect
- 서버는 `kafka-connect/docker-compose.yml`(Kafka 4.4 KRaft `127.0.0.1:19480`, Connect 워커 `learn-kc-connect` REST `:18083`/Jolokia `:18778`, Apicurio Registry 3.4 `:18085`, 원천 PostgreSQL 19 `:15450`(DB inventory, `wal_level=logical`, 슬롯 상한 10, `max_slot_wal_keep_size=1GB`), MySQL 9.7 `:13306`(ROW/FULL/GTID), 싱크 PG `:15451`(sinkdb)) 로 띄우고 `.env`(`.env.example` 참고) 가 필요하다. 워커 이미지는 `Dockerfile` 로 빌드한다(`quay.io/debezium/connect:3.8.0.Final` + Groovy 4.0.32 → `learn-kc-connect:3.8.0.Final`; Groovy 는 Filter/ContentBasedRouter SMT 용, Confluent Avro 컨버터는 없고 Apicurio 컨버터를 `ENABLE_APICURIO_CONVERTERS=true` 로 켠다). 프로필: `--profile scale`(두 번째 워커 `:18084`/`:18779`, 12장), `--profile eos`(exactly-once 워커 `:18086`, 그룹 `learn-connect-eos`, 10장), `--profile server`(Debezium Server, 14장 테스트가 직접 띄우고 지운다). 워커가 없으면 전체 skip, 프로필 서비스가 없으면 그 장만 skip. 다른 서버는 `LEARN_KC_*` 환경 변수 (실제 운영 클러스터에 절대 돌리지 않는다).
- 테스트는 `tests/conftest.py` 의 `connect`(REST 클라이언트) / `connectors`(모듈 레지스트리, `create(config)` → `learn-NN-<uuid>`, 끝나면 전부 삭제) / `pg`(원천 스키마 `learn_NN_<uuid>`, 끝나면 uuid 가 든 슬롯·publication·토픽·Apicurio 아티팩트 정리) / `mysql` / `sink` 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 커넥터 설정은 `pg_connector`/`mysql_connector`/`jdbc_sink` 헬퍼(`a__b="x"` → `a.b`), 소비는 `consume`/`consume_all`/`events`(read_committed, 1회용 그룹 `learn-reader-*` 는 세션 끝에 삭제). `pg` 는 `connectors` 에 의존해 커넥터 삭제가 슬롯 정리보다 먼저 돈다. 브로커는 `auto.create.topics.enable=false` 라 커넥터 설정에 `topic.creation.default.*` 를 준다.
- 함정: 테스트 정리가 실패해 슬롯이 남으면 `max_replication_slots=10` 을 채워 다음 커넥터가 못 뜬다 → `pg_replication_slots` 를 세어 보고 `pg_drop_replication_slot`. 내부 토픽 `_learn_connect_*` 를 패턴 삭제하면 워커가 500 → `docker compose restart connect`. 연결을 끊은 커넥터는 10초 뒤 재접속하므로 슬롯 drop 은 terminate+drop 을 반복한다(`_drop_slots_and_pubs`). `restart` 는 202 비동기라 새 태스크 인스턴스를 보려면 `stop`→`resume`. Debezium 메트릭은 태스크를 도는 워커의 Jolokia 에만 있다.
- 장별 메모: 04 증분 스냅샷은 시그널 테이블(`signal.data.collection`), 05 오프셋 PATCH 는 STOPPED 전용이고 슬롯 아래로 되감으면 FAILED, 06/09 TOAST placeholder 는 JDBC sink 가 그대로 써 버리므로 `REPLICA IDENTITY FULL`, 07 Filter 는 tombstone 에 `null.handling.mode=drop`, 08 MySQL 은 `database.server.id` 유일 + schema history 토픽 필수(`<prefix>.history`), 09 싱크 그룹 `connect-<이름>` 은 삭제 뒤에도 남는다, 10 EOS 테스트는 `connect-eos` 를 `docker kill` 한다, 11 마지막 테스트가 원천 PG 를 `docker restart` 한다, 12 는 `connect-2` 를 stop/start 한다.

## prometheus-grafana
- 서버는 `prometheus-grafana/docker-compose.yml`(Prometheus 3.17 main `127.0.0.1:19090`(lifecycle/admin API/OTLP/remote-write 수신, retention 2d), remote `:19095`(remote_write 수신 전용), agent `:19096`(`--agent`), Alertmanager `:19093`, Pushgateway `:19091`, node_exporter `:19100`, blackbox `:19115`, Grafana 13.4 `:13000`) 로 띄우고 `.env`(`.env.example`, `LEARN_GRAFANA_PASSWORD`) 가 필요하다. Prometheus 가 없으면 전체 skip, 나머지는 그 장만 skip. 다른 서버는 `LEARN_PROM_URL`/`LEARN_GRAFANA_URL` 등 (실제 운영 서버에 절대 돌리지 않는다). 15장은 kind `kind-learn` + `manifests/15-kubernetes/install.sh`(Prometheus Operator v0.96.0, 네임스페이스 `prometheus-operator`, 이미지는 `kind load`) 가 없으면 skip 하고 네임스페이스 `learn-prom-15` 를 만들고 지운다.
- 컨테이너 → 호스트는 `host.docker.internal`(= docker bridge 게이트웨이 `172.17.0.1`, `HOST_BIND`) 이다. 테스트가 띄우는 `/metrics` 앱(`MetricsApp`, 모듈 픽스처 `metrics_app`) 과 webhook 수신기(`Receiver`, Alertmanager → `:19099`, Grafana → `:19098`) 는 그 IP 에만 바인딩한다. 타깃 등록은 file_sd `config/prometheus/targets/<종류>-<uuid>.json`(`Target`/`register_target`), 규칙은 `rules/learn-*.yml` + `/-/reload`(`install_rules`), 둘 다 gitignore 이고 세션 시작 때 남은 파일을 지운다. `prometheus.yml` 은 테스트가 고치지 않는다. 설정 파일을 `sed -i` 로 고치면 단일 파일 바인드 마운트의 inode 가 바뀌어 컨테이너가 옛 내용을 본다(제자리 쓰기 또는 `docker compose up -d --force-recreate`).
- 결정적 PromQL 검증은 `promtool test rules`(`promql_test`/`expect`, docker 로 실행) 와 08장 백필(`promtool tsdb create-blocks-from openmetrics`, 블록 경계 2h·maxTime 은 마지막 샘플+1ms) 로 한다. 비동기(스크레이프 1s, 규칙 평가 5s, remote_write 배치 5s, Alertmanager group_wait 2s) 는 `wait_for`/`Prom.wait_value` 로 기다린다. Pushgateway 는 `honor_labels` 라 `instance=""` 가 제거된다.
- Grafana 함정: 프로비저닝한 데이터소스/대시보드는 API 로 못 바꾼다(400 `Cannot save provisioned dashboard`). 권한/역할 변경은 RBAC 캐시로 5~35초 뒤 반영되고 legacy `/api/folders` 와 `/apis/folder.grafana.app` 의 캐시가 따로 돈다(둘 다 기다린다). 대시보드 저장은 uid 가 있는데 version 이 없으면 409. `/api/ds/query` 의 step 은 `round_nice(max(intervalMs, range/maxDataPoints, interval))` 이고 timeInterval 은 하한이 아니다. Unified Alerting 은 평가 그룹 간격이 10s 의 배수여야 하고(`GF_UNIFIED_ALERTING_MIN_INTERVAL`), notification policy/contact point 는 내장 Alertmanager 에 **60초 폴링** 으로 적용되므로 `/api/alertmanager/grafana/api/v2/status` 에 보일 때까지 기다린 뒤 규칙을 만든다. NoData/Error 는 `Pending (NoData)` 를 거친다. 13장 setup 이 실패하면 policies/contact point/mute timing/폴더가 남으니 수동 정리(정책은 `{"receiver":"empty"}` 로 리셋).
- 14장: main 은 `learn_.*|up` 만 remote 로 remote_write 하고 agent 는 전부 보낸다(remote 에 `replica="main"`/`"agent"` 두 벌). federate 잡은 `up{job="prometheus", replica=""}` 로 remote 가 직접 긁은 것만 가져온다(되먹임 방지). OTLP 는 `otlp.promote_resource_attributes: [deployment.environment.name]`, delta temporality 는 조용히 버려진다. remote write 수신기 테스트는 protobuf+snappy 를 라이브러리 없이 만든다.

## minio
- MinIO 커뮤니티 에디션은 2025-10 에 아카이브되어 공식 이미지가 없다. `scripts/build-image.sh` 가 소스(RELEASE.2025-10-15T17-29-55Z) 에서 `learn-minio` 이미지(mc, xl-meta 포함) 를 빌드하고 `scripts/up.sh [--profile …]` 가 바인드 마운트(`.minio/`, 호스트 uid) 를 만들어 띄운다. 단일 노드 S3 `127.0.0.1:19600`/콘솔 `:19601`, `.env`(`.env.example`) 가 필요하다. 프로필: `ec`(10장 4 드라이브 `:19605`), `cluster`(11장 4 노드 `:19610~19613`), `site2`(06/12장 티어·복제 대상 `:19620`), `tls`(08장 HTTPS `:19640`, `scripts/make-certs.sh` 자체 서명, `--certs-dir /certs` 플래그 필수·env 는 무시), `rustfs`(15장 RustFS 1.1.0 `:19630`). 서버가 없으면 전체 skip, 프로필 서비스가 없으면 그 장만 skip. 다른 서버는 `LEARN_MINIO_*` 환경 변수 (실제 운영 클러스터에 절대 돌리지 않는다).
- 테스트는 `tests/conftest.py` 의 `boto_client`(path style, SigV4, `read_timeout`/`retries` 인자) / `minio_client`(minio-py) / `make_bucket`(`learn-<prefix>-<uuid>`, 끝나면 `purge_bucket` 으로 버전·마커까지 삭제) / `mc`·`admin`(main 컨테이너의 `mc --json`, 오류는 `McError`) / `config_get` / `xl_meta` / `service_restart` / `wait_for`(예외를 삼키지 않는다) 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 09장 webhook·13장 audit 수신기(`Receiver`) 는 docker bridge 게이트웨이에 바인딩하고 서버는 `host.docker.internal:19698/19697` 로 보낸다. 09장 Kafka 는 kafka 주제 브로커(`kafka_default` 네트워크에 `learn-minio` 를 붙여 `kafka:9092`) 가 없으면 skip.
- 알림/감사 타깃(`notify_webhook:learn`, `notify_kafka:learn`, `audit_webhook:learn`) 은 `ensure_notify_target` 이 설정 + `mc admin service restart` 를 한 번 하고 서버에 남겨 둔다(수신기가 없는 동안은 `queue_dir` 에 쌓였다가 순서대로 재전송되므로 테스트는 백로그를 기다린다). 설정 타깃 등록은 설정 시점에 endpoint 를 dial 하고, 재시작 전엔 ARN 이 없다. 버킷 정책은 익명 요청에만 적용된다(IAM 사용자는 IAM 정책만). SSE-C 는 TLS 노드에서만, SSE-S3/KMS 는 `MINIO_KMS_SECRET_KEY` 정적 키.
- 장애 실험: 10장은 `chmod 000 /dataN` 으로 드라이브, 11장은 `docker kill` 로 노드를 죽이고 autouse 픽스처가 되살린다. 2 노드가 죽은 직후의 쓰기는 죽은 노드 연결 타임아웃을 기다리느라 오래 걸리거나 멈출 수 있다(읽기 전용 판단은 `/minio/health/cluster` 503 으로). 복귀 뒤 자동 heal(MRF) 은 `wait_for` 로 기다린다. 12장 복제는 양쪽 버저닝 필수, 06장 티어는 site2 로. 로컬 산출물은 `minio/.minio/`(gitignore) 에 둔다.

## dagster
- `dagster/` 자체가 `dg` 프로젝트(dagster 1.13.35, Python 3.12, 서버 없음). 진입점 `src/learn_dagster/definitions.py` 가 `load_from_defs_folder` 로 `defs/NN_제목/` 을 전부 읽으므로 asset/job/schedule 이름은 장마다 `chNN_` 접두사로 유일하게 짓는다. `@definitions` 가 든 모듈은 그 반환값만 기여하므로 executor/resource 같은 `Definitions(...)` 는 별도 파일(`executor.py`/`resources.py`) 에 둔다. 장을 추가하면 `uv run dg check defs` 로 전체 로드를 확인한다.
- 테스트는 `tests/conftest.py` 의 `chapter(name)`(importlib) 과 모듈 스코프 `instance`(`DagsterInstance.local_temp(tmp)`, 모듈 안 테스트는 상태 공유) 를 쓴다. 멀티프로세스 executor/큐/재실행은 `ReconstructableRepository.for_module("learn_dagster.definitions","defs")` + `execute_job`(컨텍스트 매니저) 또는 `dagster job launch -m … -a defs` 로, 워크스페이스는 `ModuleTarget(..., location_name=None)` 이어야 CLI 가 만든 run 의 origin 과 맞는다. 실험 스크립트도 stdin 이 아니라 파일로 돌린다(spawn 자식이 죽는다).
- 웹서버/데몬 장(11~12)은 `python -m dagster_webserver -w workspace.yaml -h 127.0.0.1 -p <빈 포트>` 와 `create_test_daemon_workspace_context` 를 subprocess/임시 `DAGSTER_HOME`(`dagster.yaml` 에 run coordinator) 로 띄우고 끝나면 내린다. conftest 가 `DAGSTER_HOME` 을 지우므로 UI 는 `DAGSTER_HOME=$PWD/.dagster uv run dg dev --port 13030`. 로컬 산출물은 `dagster/.dagster/`, `.dg/`(gitignore).
- 13장 Pipes 는 `open_pipes_session` 에 `context_injector`/`message_reader` 와 실제 실행 컨텍스트가 필요하고 `get_results()` 는 한 번만 yield 한다. 실패 원인은 `event_specific_data.error`.
- 14장 dbt 프로젝트는 `dagster/dbt_project/`(DuckDB, 경로는 `LEARN_DAGSTER_DBT_DB` 기본 `../.dagster/dbt.duckdb`, target/logs 는 그 폴더 `.gitignore`). manifest 가 없으면 `dbt_project.preparer.prepare()` 로 만든다(2초). `fetch_row_counts/fetch_column_metadata` 는 어댑터 연결을 프로세스에 남겨 이후 `duckdb.connect` 가 실패하므로 `DbtConfig.fetch_metadata` 로 켜고 그 테스트를 마지막에 둔다.
- 15장 Components: 커스텀 컴포넌트는 `src/learn_dagster/components/`(pyproject `registry_modules`), 인스턴스는 `defs/15_components/*/defs.yaml`. YAML `type` 은 파이썬 식별자 경로여야 하므로 `15_components` 안의 클래스는 `component.py` 의 `@component_instance` 로 만든다. `FunctionComponent` 의 `fn: .x.y` 는 defs 루트 기준, 없는 env 는 None(필수 필드 오류), 없는 템플릿 변수는 빈 문자열. 테스트는 `ComponentTree.for_project(TOPIC)` 과 `create_defs_folder_sandbox()`(그 안에서 `uv run dg check yaml/scaffold defs` 도 돈다).

## prefect
- 서버는 `tests/conftest.py` 의 세션 autouse `server` 픽스처가 `prefect server start --host 127.0.0.1 --port 14200`(SQLite, `PREFECT_HOME=prefect/.prefect`, 서비스 주기는 `prefect.toml`) 로 띄우고 끝나면 내린다 (이미 떠 있으면 재사용, `scripts/server.sh up|down`). 다른 서버는 `LEARN_PREFECT_API_URL` (실제 운영 서버에 절대 돌리지 않는다). SQLite 서버는 가끔 503 을 주므로 `api()` 헬퍼가 재시도한다. 이름은 `unique(prefix)`(`learn-<prefix>-<uuid8>`) 로 만들고 비동기(스케줄러 5초, 이벤트 저장, TaskRunRecorder, 상태 반영) 는 `wait_for` 로 기다린다. 서버 객체(배포/풀/자동화/블록) 를 만든 테스트는 끝나면 지운다.
- 플로우는 `flows/NN_<slug>.py` 에 두고 `load_flows(stem)`(importlib) 로 읽는다. serve/worker/태스크 워커는 subprocess(`start_worker`, `flows/NN_*.py` 의 `__main__`) 로 띄우고 로그는 `.prefect/logs/`. 설정(`PREFECT_*`) 은 프로세스 시작 때 읽히므로 로깅 같은 설정 실험은 subprocess + 환경 변수로 한다. `flow.deploy()` 는 image 나 `from_source` 가 있어야 하고 플로우 모듈이 `sys.modules` 에 있어야 한다.
- 캐시는 INPUTS/TASK_SOURCE 가 세션 간에 공유되므로 캐시 실험은 시간 기반 입력을 준다. `FileSystemLockManager` 는 스레드 사이에서 깨지므로 트랜잭션 경쟁 실험은 `MemoryLockManager`. `runtime.flow_run.job_variables` 는 런 수준 override 만 보인다. 같은 프로세스에서 플로우가 한 번 돌면 런 밖 `emit_event` 에도 그 런이 related 로 붙는다. `/events/filter` 의 limit 최대 50.
- 14장: Docker 컨테이너는 `network_mode: host`(bridge 면 워커가 `127.0.0.1` 을 `host.docker.internal` 로 바꿔 127.0.0.1 바인딩 서버엔 못 붙는다), 파드는 kind `kind-learn` 안의 Prefect 서버(`manifests/14-docker-kubernetes/`, 네임스페이스 `learn-prefect-14`, `kubectl port-forward` 14201 은 끊기므로 테스트가 되살린다) 에 붙는다. 이미지는 `flow.deploy(image=DockerImage(context=ROOT), push=False)` + `.dockerignore`(flows/ 만) + `kind load docker-image`. 컨테이너 안 결과 파일은 호스트에서 못 읽으므로 아티팩트로 돌려받는다. 호스트 서버를 0.0.0.0 에 바인딩하지 않는다.
- 15장: `.delay()` 는 결과 저장을 강제하고 `future.result()` 가 API 상태 반영보다 먼저 온다(`wait_for`). `serve(status_server_port=)` 는 3.9.9 에서 uvicorn 로깅 충돌로 죽는다. `prefect_test_harness` 는 임의 포트의 서브프로세스 서버라 subprocess 에서 검증한다. 16장 dbt 프로젝트는 `prefect/dbt_project/`(profiles.yml 포함, DB 경로 `LEARN_DUCKDB_PATH`).

## parquet-arrow
- 서버 없이 pyarrow 27.0.0 만으로 배운다. 테스트는 전부 메모리(`conftest.write(table, **kw) -> bytes`) 나 `tmp_path` 에 파일을 만든다. 메타데이터는 pyarrow 의 `ParquetFile.metadata` 와 `tests/parquet_bytes.py`(Thrift compact 디코더: `footer`/`pages`/`column_index`/`offset_index`/`bloom_filter`) 로 바이트를 직접 디코딩한 결과를 대조한다. 필드 번호는 parquet.thrift 그대로다.
- I/O 측정은 `conftest.tracked(data)`(`pa.PythonFile` 아래 `ReadTracker` 가 read 범위를 기록) 로 한다. pyarrow 는 footer 를 읽을 때 파일 끝 64 KiB 를 먼저 읽으므로 작은 파일로는 열/row group 프루닝 차이가 안 보인다. 열 하나가 수백 KB 이상인 파일로 잰다.
- 14장 Spark 비교는 `uv sync --group spark` + Java 17 이 없으면 그 테스트만 skip. 로컬 산출물은 `parquet-arrow/.spark/`(gitignore).

## datahub
- 서버는 `datahub/docker-compose.yml`(`acryldata/datahub-*:v1.9.1`: GMS `127.0.0.1:17080`(REST `/openapi`, GraphQL `/api/graphql`, 내장 schema registry `/schema-registry/api/`, Prometheus `:17318`), frontend `:17002`(`datahub`/`datahub`), MySQL `:17306`, Kafka `:17092`, OpenSearch `:17200`, system-update 는 기동 때 한 번, actions 는 시스템 액션만) 로 띄우고 `.env`(`.env.example` 참고) 가 필요하다. GMS 가 없으면 전체 skip. 다른 서버는 `DATAHUB_GMS_URL` 등 `LEARN_DATAHUB_*` (실제 운영 서버에 절대 돌리지 않는다). `DATAHUB_PRECREATE_TOPICS`/`DATAHUB_SQL_SETUP_ENABLED` 는 system-update 전용이다(GMS 에 넣으면 MCL 역직렬화가 깨져 인덱스가 안 갱신된다).
- 클라이언트는 `acryl-datahub==1.9.0.8`(+`acryl-datahub-actions`, extras `datahub-rest/kafka/postgres/mysql/dbt/sql-parser/duckdb`), 선택 그룹 `spark`(pyspark 4.1.1, 14장 `uv run --group spark pytest`). 테스트는 `tests/conftest.py` 의 `graph`/`client`/`emitter`/`ui`(frontend 로그인 세션) 와 모듈 `urns`(끝나면 hard delete), `unique(prefix)`, `gql(graph, q, v)`(data dict 직접 반환), `cli(*args, env=)`(`python -m datahub`), `wait_for`/`wait_indexed` 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 검색/계보/timeseries/실행 이벤트 조회는 인덱스가 비동기라 `wait_for` 로 기다리고, 계보 조회는 `searchFlags:{skipCache:true}`.
- 함정: SDK/REST 의 urn 인자는 str 이어야 한다. `write_semantics: PATCH` 트랜스포머/dbt 소스는 file 싱크여도 `datahub_api` 가 필요하다. 커스텀 소스/트랜스포머/액션은 `plugins/learn_plugins`(`PYTHONPATH=plugins`, `type: module.Class`), 1.9 base Source 가 state_provider 가 있으면 stale-entity 제거를 자동 추가한다. GMS 인증 토글은 `LEARN_DATAHUB_GMS_AUTH=true docker compose up -d --no-deps --wait datahub-gms`(12장이 돌리고 되돌린다; 재시작 직후 정책 캐시가 비어 잠깐 403). CLI 토큰은 `--token` 없이 `DATAHUB_GMS_TOKEN`. dbt 의 siblings 는 소스가 아니라 GMS `SiblingAssociationHook` 이 만들며 같은 target 에 dbt upstream 이 둘이면 포기하므로 platform_instance 를 uuid 로 준다. 보존 정책은 aspect 버전을 최신+20 으로 자른다. `ingest list-runs` 는 행 수 상위 10개 run 만 보여준다(작은 run 은 `ingest show --run-id`). 다른 모듈이 남긴 엔터티가 검색 total 을 바꾸므로 검색 단정은 id 필터로 자기 것만 센다.
- 13장은 postgres 주제 primary(`127.0.0.1:15440`, `../postgres/.env`)·kafka 주제 브로커(`:19092`)+Schema Registry(`:18081`)·dbt 주제 프로젝트(임시 DuckDB 로 `uv run dbt build`) 가 없으면 그 테스트만 skip. 14장 Spark 는 `acryl-spark-lineage_2.13:1.9.0.8`(`~/.ivy2.5.2`) + Java 17 `--add-opens=java.base/java.security=ALL-UNNAMED`, OpenLineage 이벤트는 `run.facets.processing_engine` 이 없으면 500. Airflow 플러그인은 airflow 주제(`acryl-datahub-airflow-plugin` 1.9.0.8, `dags/16_datahub_lineage.py`, `tests/test_16_datahub_lineage.py`, airflow venv 로 실행, `[datahub] cluster` 는 Asset 의 env 로도 쓰이므로 fabric 값). 15장은 `docker compose run --rm system-update`(~20초) 와 DataHub Lite(`~/.datahubenv` 의 `lite:` 를 tmp HOME 에 만든다) 를 쓴다.

## duckdb-ducklake
- 서버 없이 duckdb 2.0.1 (LTS; PEG 파서, 저장 포맷 main header 999 / serialization 69 라 1.x 는 못 연다) 로 배운다. 테스트는 장마다 새 in-memory 연결(`conftest.con`) 과 `tmp_path` 를 쓴다. 서버는 `duckdb-ducklake/docker-compose.yml` 의 PostgreSQL(`learn-ducklake-pg`, `127.0.0.1:15470`, `.env` 의 `LEARN_DUCKLAKE_PG_PASSWORD`, 09/14장) 과 Apache Iceberg REST 픽스처(`learn-ducklake-icerest`, `127.0.0.1:18189`, 인증 없음·메모리 카탈로그, 10/15장) 뿐이고 `scripts/up.sh` 로 `duckdb-ducklake/` 에서 띄운다(REST 웨어하우스 `.duckdb-ducklake/iceberg-wh` 를 호스트와 같은 절대 경로로 마운트해 DuckDB 와 카탈로그가 같은 `file://` 경로를 본다, uid 1000 이라 777). 없으면 그 장만 skip. 확장은 `~/.duckdb/extensions/v2.0.1/linux_amd64/` 에 자동 설치된다 (첫 실행 때 인터넷).
- 2.0 Python API: `execute().fetchone()` 으로 덜 읽은 결과가 남아 있으면 다음 relation 실행이 `ResourceInUseException` → 헬퍼는 `fetchall()` 로 소비한다(`conftest.one`). relation 에는 `fetchone/fetchmany/execute` 가 없다. replacement scan(DataFrame 변수를 FROM 에) 은 duckdb 를 호출한 파이썬 프레임의 변수만 보므로 conftest 헬퍼를 거치면 못 찾는다.
- 2.0 SQL: 람다는 `lambda x: ...`(화살표는 오류), `~` 는 부분 매칭, 트랜잭션 안의 어떤 오류든 트랜잭션을 무효화(ROLLBACK 필요), 정수 `// 0`/`% 0` 은 오류.
- iceberg 확장: `ATTACH ... (TYPE iceberg, URI, AUTHORIZATION_TYPE 'none')`(기본 OAuth2), 디렉터리 스캔은 version-hint 가 없으면 거부(`unsafe_enable_version_guessing`), 필터 없는 `count(*)` 는 스캔 연산자 없이 manifest 로 답한다. postgres 확장은 2.0 원격 pushdown 기본이고 pg 스캔은 추정 0 행이라 로컬 조인 순서를 믿지 않는다.
- DuckLake: 메타데이터 DB 는 같은 연결의 숨은 `__ducklake_metadata_<name>` 으로 직접 조회한다(`information_schema` 엔 없음, 다른 연결로 파일을 열면 잠금 충돌). 10행 이하 INSERT/소량 DELETE 는 인라인이라 파일을 보려면 `CALL lake.set_option('data_inlining_row_limit', 0)`. `data_file_id`/`partition_id` 는 0 부터의 전역 카운터. 동시성 테스트는 subprocess worker 로 하고 SQLite 카탈로그는 `META_JOURNAL_MODE 'WAL'` 이 아니면 열린 읽기 트랜잭션이 남의 커밋을 `database is locked` 로 막는다. `iceberg_to_ducklake` 는 0.4 전용(1.1 거부).
## redis
- 서버는 `redis/docker-compose.yml`(단일 노드 `127.0.0.1:16379`, 컨테이너 `learn-redis`, 비밀번호 없음, `enable-debug-command yes`), `docker-compose.ha.yml`(host 네트워크: 마스터 16390, 복제본 16391/16392, Sentinel 26390~26392, 10~11장), `docker-compose.cluster.yml`(host 네트워크 17100~17105, `cluster-init` 가 `--cluster create`, 12장) 로 띄운다. 셋 다 동시에 띄우고, 없는 스택의 장만 skip. 다른 서버는 `LEARN_REDIS_HOST/PORT` (실제 운영 서버에 절대 돌리지 않는다: CONFIG SET/FLUSH/DEBUG 를 쓴다).
- host 네트워크를 쓰는 이유: 브리지에서는 Sentinel/클러스터가 알려주는 주소(컨테이너 IP) 에 호스트 클라이언트가 못 붙는다. 모두 `bind 127.0.0.1`. 8.x 는 TLS 없는 클러스터 버스를 기본 거부하므로 `cluster-bus-port-protected-mode no`. Sentinel 은 설정 파일을 되쓰므로 `/data` 에 복사해 쓴다.
- 키는 `conftest.key(prefix)`(`learn:<prefix>:<uuid>`, 모듈 끝에 삭제) 로 만들고, 설정을 바꾸면 `restore_config` 로 되돌린다. `r` 은 decode_responses=True, `rb` 는 bytes, 전용 연결은 `fresh()`. redis-py 8 은 RESP3 을 쓰지만 응답 형태는 레거시(RESP2) 다 (`protocol=3` 을 줘야 RESP3 형태). 복제/Sentinel 장은 failover 뒤에도 돌도록 `current_master_port()` 로 마스터를 찾는다.
## openmetadata
- 서버는 `openmetadata/docker-compose.yml`(`openmetadata/server:2.1.2` UI/API `127.0.0.1:18585`·admin `:18586`, `openmetadata/postgresql:2.1.2` 메타 DB `:15460`(`openmetadata_db`, `openmetadata_user`), Elasticsearch 9.3 `:19210`, 원천 PostgreSQL 19 `:15461`(DB `shop`, `init/source/01-shop.sql`), `--profile airflow` 로 ingestion(Airflow 3.4) `:18587` admin/admin) 로 띄우고 `.env`(`.env.example`) 가 필요하다. 서버가 없으면 전체 skip, Airflow 가 없으면 14장 skip. 다른 서버는 `LEARN_OM_URL` (실제 운영 서버에 절대 돌리지 않는다). compose 네트워크는 `198.51.100.0/24`: 서버의 SSRF 보호가 사설망 webhook 을 거부하므로 11장 수신기(`conftest.Receiver`) 는 게이트웨이 `198.51.100.1`(`LEARN_HOST_BIND`) 에 바인딩한다.
- 클라이언트는 `openmetadata-ingestion[postgres]==2.1.2.0`(서버와 같은 버전). 그룹 `pii`(08~09장 자동 분류)/`kafka`(12장, kafka 주제 브로커 `:19092`/SR `:18081` 없으면 skip)/`dbt`(13장, dbt 주제 프로젝트를 `uv run --project ../dbt dbt build` → `docs generate` 순서로 임시 target 에 만든다; `docs generate` 는 run_results 를 덮어쓴다) 는 `uv sync --all-groups` 로 한꺼번에 설치한다(그룹 하나만 sync 하면 나머지가 지워진다). 테스트는 `tests/conftest.py` 의 `api`(admin REST, `OMError.status/.message`)/`om`·`bot_om`(SDK)/`ingestion_token`/`registry`(모듈, 역순 hard delete)/`shop_service`(모듈, shop 적재)/`run_workflow`/`ingest_shop`/`wait_for`/`unique` 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 이름은 `learn_<prefix>_<uuid8>`.
- 함정: admin 의 서비스 조회는 `MASK_PASSWORDS_API=false` 여도 비밀번호가 마스킹된다(봇 토큰은 원문). `DELETE /metadata/types/{id}` 는 커스텀 속성이 아니라 **타입 자체**를 지운다(서버 재시작 재시드로만 복구; 정리는 PATCH remove). `PUT /system/settings` 는 검증이 없어 잘못된 값이 저장되고 로그인이 깨진다(`openmetadata_settings` 테이블에서 고친다). 검색 색인은 비동기(`wait_for`), ES 는 DB 의 파생물이라 지우면 `SearchIndexingApplication`(`recreateIndex` 는 `_rebuild_<ts>` 인덱스 + alias 이동) 으로 복구한다. 자동 분류 점수는 샘플 의존이라 country/날짜는 confidence 70 으로 확인하고 `tableProfilerConfig` 가 분류 샘플에도 적용된다. Kafka 토픽 샘플은 2번째 실행부터 채워진다. 파이프라인 status 는 `startTime` 이 시계열 키다. IngestionPipeline 의 DAG id = `name`(서비스 무관 유일), `startDate` 는 date-time, PATCH 는 즉시 재배포, `sourceConfig` 검증은 deploy 때 Airflow 쪽에서 나고, Airflow 가 돌리는 워크플로(데이터 계약 품질 검증 포함) 는 서비스에 저장된 접속 정보로 붙으므로 `source:5432` 여야 한다. dbt 는 테이블을 만들지 않고 `<service>.<db>.<schema>.<name>` 으로 찾기만 하며 run_results 의 warn 은 Failed+인시던트다.

## vault
- 서버는 `vault/docker-compose.yml` 의 `hashicorp/vault:2.2.3`(server 모드 + raft 단일 노드 `127.0.0.1:18200`, 컨테이너 `learn-vault`) + PostgreSQL 19(`:15481`, 05장) 를 `scripts/up.sh` 로 띄운다(최초 `operator init` 3/2 + unseal, 키/루트 토큰은 `.vault/init.json`, gitignore). 프로필: `cluster`(10장 3 노드 `18201~18203`, `.vault/cluster-init.json`), `autounseal`(11장 `18204`, transit seal, 테스트가 띄우고 지운다), `openbao`(15장 OpenBao 2.7.4 dev `18210`, 루트 `learn-openbao-root`). 13장은 kind `kind-learn` 에 `manifests/13-kubernetes/install.sh`(Helm 차트 0.35.0 dev 모드 루트 `learn-k8s-root`, Injector 1.8.0, VSO 2.0.0). 14장 Terraform 은 `~/.local/bin/terraform` + terraform 주제의 플러그인 캐시, Airflow 부분은 airflow 주제 `dags/17_vault_secrets.py`/`tests/test_17_vault_secrets.py`. 없는 것은 그 장만 skip. CLI 는 `~/.local/bin/vault` 2.2.3, 클라이언트 hvac 2.4.0. `.env`(`.env.example`) 필요.
- 테스트는 `tests/conftest.py` 의 `vault`(루트 hvac), `raw(method, path)`(requests, 상태 코드/헤더 확인), `client(token)`, `cli()`(check=False 면 CompletedProcess), `docker()`(CompletedProcess)/`docker_exec`/`compose`, `reg`(모듈 Registry: `mount/auth/policy(hcl, prefix=)/token/add`, 끝나면 역순 정리) 와 `wait_for`(falsy 면 대기, 예외는 전파) 를 쓰고 한 모듈 안의 테스트는 상태를 공유한다. 이름은 `learn-<prefix>-<uuid8>`. 봉인/rekey/쿼터/감사 장치/quotas config 를 바꾼 테스트는 반드시 되돌린다(`sys/quotas/config` POST 는 통째 교체). 내리기는 `docker compose --profile '*' down`(볼륨을 지우면 `.vault/*.json` 도 지워야 다음 up.sh 가 다시 init 한다).
- 2.x 함정: `sys/rekey`/`generate-root` 는 토큰이 필요하다(CVE-2026-5807; 옛 동작은 HCL `enable_unauthenticated_access = ["rekey","generate-root"]`, autounseal 노드 설정에 넣어 둠), rekey cancel 은 nonce 필수, transit seal 토큰 env 는 `VAULT_TOKEN`, auto-unseal 노드는 상위가 봉인/403 이면 기동 자체가 실패한다(Exited). Enterprise 전용 경로는 404 `enterprise-only feature`, `X-Vault-Namespace` 는 CE 에서 무시. CLI 는 `~/.vault-token` 을 읽으므로 토큰 실험은 빈 HOME 으로. 배치 결과(transit batch) 의 부분 실패는 400 이라 raw 로 본다. hvac: `sys.read_health_status` 는 예외를 안 던지고, `sys.revoke_prefix`, `read_policy()["data"]["rules"]`.
- 13장: 파드 기본 SA 토큰의 aud 는 API 서버라 role 에 `audience` 를 걸면 Injector/VSO 로그인이 `invalid audience (aud) claim` → audience 없는 role 또는 projected 토큰. 사이드카 로그엔 인증 경로가 안 나오므로 토큰을 꺼내 lookup-self. dev StatefulSet 은 OnDelete 라 `kubectl wait pod/vault-0`. 14장: Terraform vault 5.14 는 `data_json` 을 state 에 평문으로 남기고 drift 를 감지하지 않는다(write-only `data_json_wo` 는 `_wo_version` 을 올려야 재기록, ephemeral 은 plan 때 열려 같은 config 비밀은 nil·루트 output 금지). Airflow VaultBackend 는 403 이면 로그만 남기고 env/DB 로 넘어간다.
