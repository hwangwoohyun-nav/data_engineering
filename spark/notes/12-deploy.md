# 12. 배포와 운영: spark-submit, 설정 우선순위, 메모리, Spark Connect, Kubernetes

**한 줄 요약**: 운영에서는 `spark-submit` 이 driver JVM 을 띄우고 설정을 주입한다. 설정은 **코드(builder.config) > `--conf` > `spark-defaults.conf`** 순이고, JVM 크기 같은 것은 기동 전에만 먹는다. Kubernetes cluster mode 에서는 driver 와 executor 가 모두 파드가 되고, Spark Connect 는 클라이언트와 driver 를 gRPC 로 분리한다.

## 핵심 개념
- **spark-submit**: `spark-submit --master <url> --deploy-mode client|cluster --conf k=v --name app script.py args`. pip 의 pyspark 에도 `.venv/bin/spark-submit` 이 들어 있다. 스크립트 안에서는 `SparkSession.builder.getOrCreate()` 가 submit 이 넘긴 설정을 이어받는다.
- **설정 우선순위** (테스트로 확인): `SPARK_CONF_DIR/spark-defaults.conf` < `--conf`/`--name` < 코드의 `builder.config()/appName()`. 운영 공통값은 defaults, 잡별 값은 submit 플래그, 코드에는 되도록 넣지 않는다(코드가 이기므로 운영에서 못 바꾼다).
- **JVM 기동 전 설정**: `spark.driver.memory` 는 driver JVM 힙이라 **JVM 이 뜨기 전** 에만 적용된다. `spark-submit --driver-memory 600m` 은 당연히 먹고, Python 에서 직접 띄울 때도 `builder.config("spark.driver.memory", "600m")` 이 먹는다 (PySpark 가 그 설정으로 JVM 을 띄우기 때문). 01장처럼 **이미 뜬 세션** 에 `conf.set` 하면 `CANNOT_MODIFY_CONFIG`.
- **executor 메모리** = `spark.executor.memory` + overhead(`max(384MiB, 10%)`, `spark.kubernetes.memoryOverheadFactor`). k8s 파드의 메모리 limit 은 이 합(512m → `896Mi`)으로 잡힌다. 노드 자원 계산은 overhead 를 포함해서 한다.
- **Spark Connect** (`SparkSession.builder.remote("sc://host:15002")`): 클라이언트는 gRPC 로 **논리 계획** 만 보내고 driver 가 실행한다. 클라이언트에 JVM 이 없으므로 `rdd`(`PySparkNotImplementedError`), `sparkContext`, `_jdf` 가 **없다**. `remote("local[2]")` 는 로컬에 Connect 서버를 띄워 준다 (`pyspark[connect]` 의존성: grpcio 등). 세션 클래스는 `pyspark.sql.connect.session.SparkSession`. 같은 프로세스에 classic 세션이 이미 있으면 `SESSION_ALREADY_EXIST` 로 거부된다 (한 프로세스는 한 종류만). 노트북·앱 서버처럼 "driver 와 다른 프로세스/버전에서 Spark 를 쓰는" 용도. 이 노트의 `_jdf.queryExecution()` 류 검사는 Connect 에서는 못 쓴다 (`_explain_string()` 정도).
- **Kubernetes cluster mode**: `--master k8s://https://<api-server> --deploy-mode cluster` 에 `spark.kubernetes.namespace`, `spark.kubernetes.container.image`, `spark.kubernetes.authenticate.driver.serviceAccountName`. submit 이 driver 파드를 만들고, driver 가 자기 ServiceAccount 로 executor 파드를 만든다 → **driver SA 에 pods create/delete 권한** 이 필요하다 (`manifests/12-deploy/rbac.yaml`). 파드 라벨 `spark-role=driver|executor`. submit 은 기본으로 driver 종료까지 기다리며(`waitAppCompletion`) 상태를 stderr 에 찍는다(`phase: Succeeded`). executor 파드는 기본 삭제되므로 보려면 `spark.kubernetes.executor.deleteOnTermination=false`. 스크립트는 `local://` 로 **이미지 안 경로** 를 가리킨다.
- **kubeconfig**: spark-submit 에는 `--context` 가 없다. fabric8 클라이언트가 `KUBECONFIG` 의 현재 컨텍스트를 쓰므로, 테스트는 `kubectl config view --minify --flatten --raw` 로 **해당 컨텍스트만 담은 kubeconfig** 를 만들어 환경변수로 넘긴다 (실수로 다른 클러스터에 띄우지 않도록).
- **이미지**: `apache/spark:4.3.0` 에는 Java 21 + python3 + `/opt/spark/examples/src/main/python/pi.py` 가 있다. `python3 -c "import pyspark"` 는 실패한다 (pip 설치가 아니라 `SPARK_HOME/python` 을 PYTHONPATH 로 잡아 쓴다).

## 실습 순서
```bash
cd spark
docker pull apache/spark:4.3.0 && kind load docker-image apache/spark:4.3.0 --name learn
uv run pytest tests/test_12_deploy.py -v            # kind-learn 컨텍스트와 이미지가 없으면 k8s 테스트는 skip
kubectl --context kind-learn get pods -n learn-spark-12 -w   # 테스트 중 driver/executor 파드 관찰
```

## 헷갈렸던 점 / 함정
- "코드에 `appName("x")` 을 넣었는데 `--name` 이 안 먹는다" 는 우선순위 때문이다. 코드가 이긴다.
- `spark.driver.memory` 를 세션 생성 후 바꾸려 하거나, `spark-submit` 없이 Python 에서 `builder.config` 로 준 값이 "안 먹을 것" 이라 짐작하기 쉬운데, JVM 기동 전이면 먹는다. 안 먹는 건 "이미 뜬 뒤" 뿐.
- Connect 세션에서는 이 레포의 많은 테스트 패턴(`_jdf`, `statusTracker`, accumulator)이 불가능하다. 운영 코드가 Connect 로 갈 거면 DataFrame API 와 `explain()` 만으로 검증한다.
- k8s executor 파드는 driver 가 끝나면 지워진다. 로그를 남기려면 `deleteOnTermination=false` 또는 로그 수집기.
- 파드 메모리 limit 은 `executor.memory` 보다 크다 (overhead). "512m 줬는데 왜 896Mi 가 잡히지" 는 정상.

## 오해 → 실제 (테스트로 확인)
- **오해**: classic 세션이 떠 있는 pytest 프로세스 안에서도 `remote("local[2]")` 로 Connect 세션을 하나 더 만들 수 있다.
  **실제**: `PySparkRuntimeError: [SESSION_ALREADY_EXIST]`. 단독으로 돌릴 땐 됐는데 전체 스위트에서 깨졌다. Connect 검증은 subprocess 로 분리했다. (`test_spark_connect_separates_client_from_server`)
- 그 외 예측은 맞았다. 확신이 낮았던 항목 중 테스트로 굳어진 것:
  - 코드의 `builder.config` 가 `--conf` 를 이긴다 (`test_spark_submit_runs_a_script_and_conf_precedence`).
  - Python 에서 직접 띄운 세션도 `builder.config("spark.driver.memory")` 로 JVM 힙이 제한된다 (`test_driver_memory_only_applies_before_the_jvm_starts`).
  - `remote("local[2]")` 가 로컬 Connect 서버를 자동으로 띄우고, `rdd` 접근은 예외 (`test_spark_connect_separates_client_from_server`).
  - driver 파드 limit = 512m + 384m = 896Mi (`test_cluster_mode_on_kubernetes_runs_driver_and_executors_as_pods`).
- (환경) 이미지 안에서 `import pyspark` 가 안 돼 잠시 당황했다. 실행 경로는 spark-submit 이 잡아 준다.

## 스스로 답해볼 질문
1. client mode 와 cluster mode 에서 driver 가 어디서 뜨고, 로그·장애 복구·네트워크 요구가 어떻게 달라지나? Airflow 의 KubernetesPodOperator 로 spark-submit 을 감싸면 어느 모드가 자연스러운가?
2. dynamic allocation(`spark.dynamicAllocation.enabled`)을 k8s 에서 켜려면 무엇이 더 필요한가? (shuffle tracking)
3. Spark Connect 서버 하나를 여러 사용자가 공유하면 세션·자원 격리는 어떻게 되나?

## 대응 테스트
- [tests/test_12_deploy.py](../tests/test_12_deploy.py) · 스크립트: [jobs/submit_demo.py](../jobs/submit_demo.py) · 매니페스트: [manifests/12-deploy/rbac.yaml](../manifests/12-deploy/rbac.yaml)

## 참고
- Submitting Applications: https://spark.apache.org/docs/latest/submitting-applications.html
- Configuration — 우선순위, `spark.driver.memory`, overhead: https://spark.apache.org/docs/latest/configuration.html
- Running on Kubernetes (RBAC, 이미지, 설정): https://spark.apache.org/docs/latest/running-on-kubernetes.html
- Spark Connect 개요: https://spark.apache.org/docs/latest/spark-connect-overview.html
- PySpark Spark Connect 빠른 시작: https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_connect.html
- 공식 Docker 이미지: https://hub.docker.com/r/apache/spark
