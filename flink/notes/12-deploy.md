# 12. 배포와 운영: application/session 모드, 설정 우선순위, Flink Kubernetes Operator 로 kind 에 배포

**한 줄 요약**: 운영 배포는 Flink Kubernetes Operator 의 CR 로 한다 — `FlinkDeployment`(+`job`) 하나가 application 모드(클러스터 = 잡), `job` 없는 `FlinkDeployment` 는 session 클러스터이고 `FlinkSessionJob` 으로 잡을 따로 제출한다. CR 의 `flinkConfiguration` 이 클러스터 `config.yaml` 이 되고 `job.parallelism` 이 `parallelism.default` 가 되며, 코드의 `set_parallelism` 이 그 위를 덮는다.

## 핵심 개념
- **배포 모드**: application(잡마다 전용 JobManager, main 이 JM 안에서 실행 — 격리/권장), session(먼저 띄운 클러스터에 여러 잡 제출 — 빠른 제출, 자원 공유). 2.x 에선 per-job 모드가 없다.
- **Operator 설치**(kind, 이 레포): webhook 없이 한다(cert-manager 불필요).
  ```bash
  helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.16.1/
  helm --kube-context kind-learn install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
    -n flink-operator --create-namespace --set webhook.create=false --set image.repository=apache/flink-kubernetes-operator
  docker pull apache/flink:2.4.0-java17 && kind load docker-image apache/flink:2.4.0-java17 --name learn
  ```
  CRD 4개(`flinkdeployments`, `flinksessionjobs`, `flinkstatesnapshots`, `flinkbluegreendeployments`) 가 생기고 operator 1.16 은 `flinkVersion: v1_13 … v2_4` 를 받는다.
- **네임스페이스 RBAC**: 잡의 JM 파드가 TM 파드/ConfigMap 을 직접 만들므로(native k8s) 네임스페이스마다 `flink` ServiceAccount + Role(pods, configmaps, services, deployments) 이 필요하다(`manifests/12-deploy/rbac.yaml`). operator helm 차트는 자기 네임스페이스에만 만들어 준다.
- **Application 모드 CR** (`application.yaml`): `image`, `flinkVersion: v2_4`, `serviceAccount: flink`, `flinkConfiguration`, `jobManager/taskManager.resource`, `job.jarURI: local:///opt/flink/examples/streaming/StateMachineExample.jar`, `job.parallelism: 2`, `job.upgradeMode: stateless`. `kubectl wait --for=condition=Running flinkdeployment/app-example` 가 kind 에서 약 35초. 상태: `status.lifecycleState=STABLE`, `jobManagerDeploymentStatus=READY`, `jobStatus.state=RUNNING`. 파드는 JM 1 + TM 1(슬롯 2 = 병렬도 2 를 꽉 채움).
- **설정 우선순위**: CR `flinkConfiguration` → 파드의 config.yaml → `/jobmanager/config` 에 그대로 보인다(`learn.source`, `kubernetes.namespace`, `kubernetes.cluster-id`). `job.parallelism` 은 `parallelism.default` 가 된다. 그 위에 코드의 `StreamExecutionEnvironment.get_execution_environment(Configuration)` 이, 그 위에 `env.set_parallelism()` 이 온다(Configuration 5 → set_parallelism 7 이 이김). 로컬 PyFlink 의 `get_execution_environment()` 는 **`FLINK_CONF_DIR/config.yaml` 을 읽지 않는다** — 게이트웨이 JVM 옵션(`env.java.opts`) 에만 쓰인다. 클러스터에선 `flink run -py` 가 클러스터 설정을 합쳐 준다.
- **잡 상태 조작**: `spec.job.state: suspended` 로 멈추면(2초) 파드가 전부 사라지고 `lifecycleState=SUSPENDED`, `jobManagerDeploymentStatus=MISSING`. 다시 `running` 으로 하면 새 jobId 로 뜬다(stateless 라 상태 없이). 운영에선 `upgradeMode: savepoint`(업그레이드 때 세이브포인트) 나 `last-state`(HA 메타데이터의 마지막 체크포인트, 깨진 잡도 가능) 를 쓴다. 영구 종료는 CR 삭제.
- **Session 모드** (`session-cluster.yaml` + `session-job.yaml`): `job` 없는 FlinkDeployment 는 JM 만 뜨고 **TM 파드가 없다**. `FlinkSessionJob`(`deploymentName`, `job.jarURI: https://…TopSpeedWindowing.jar`) 을 내면 그때 TM 이 생기며 잡이 돈다(클러스터 33초 + 잡 14초). 세션 잡의 jar 는 이미지 안(`local://`) 이 아니라 원격(https 등) 에서 가져온다.
- **Web UI**: `svc/<name>-rest:8081` 을 `kubectl port-forward` 해서 11장의 REST 를 그대로 쓴다.

## 헷갈렸던 점 / 함정
- `kubectl port-forward` 로컬 포트가 다른 서비스(여기선 Schema Registry `18081`) 와 겹치면 404 가 조용히 돌아온다. 빈 포트를 골라 쓴다.
- 기본 예제의 `resources.requests` 2048m×2 는 kind 에서도 되지만, 테스트는 `resource.memory: 1024m, cpu: 0.5` 로 줄였다.
- 테스트의 네임스페이스 삭제는 CR finalizer 때문에 operator 가 클러스터를 정리할 때까지 기다린다. `--wait=true` 삭제는 수십 초.
- operator 의 `flinkVersion` 과 이미지 태그를 맞춰야 한다(`v2_4` ↔ `apache/flink:2.4.0-java17`). Docker Hub `library/flink` 에는 2.4 태그가 없고 `apache/flink` 에 있다.

## 오해 → 실제
- **오해**: `FLINK_CONF_DIR` 의 `config.yaml` 은 로컬 PyFlink 환경에도 적용된다.
  **실제**: `parallelism.default: 3` 을 둬도 로컬 env 병렬도는 코어 수, `pipeline.name` 도 안 들어온다. (`test_local_pyflink_does_not_read_flink_conf_dir_but_code_overrides_configuration`)
- **오해**: Session 클러스터는 뜨자마자 TaskManager 파드를 갖는다.
  **실제**: JM 만 뜬다. 잡이 슬롯을 요구할 때 TM 을 만든다. (`test_session_mode_cluster_has_no_taskmanager_until_a_job_is_submitted`)
- **오해**: `job.state: suspended` 는 잡만 멈추고 클러스터 파드는 남긴다.
  **실제**: JM/TM 파드가 전부 사라진다(`jobManagerDeploymentStatus=MISSING`). 재개하면 새 jobId. (`test_suspend_removes_all_pods_and_resume_starts_a_new_job`)
- **오해**: CR 의 `job.parallelism` 은 잡에만 적용되고 클러스터 설정은 아니다.
  **실제**: `/jobmanager/config` 의 `parallelism.default` 가 2 가 된다. (`test_application_mode_one_cr_becomes_cluster_plus_job`)

## 스스로 답해볼 질문
1. PyFlink 잡을 operator 로 올리려면 이미지에 Python + apache-flink 가 있어야 한다(`flink:2.4.0` 공식 이미지엔 없다). `job.jarURI` 는 무엇을 가리키고 `job.entryClass`/`args` 는 어떻게 쓰나? (operator 의 python 예제: `org.apache.flink.client.python.PythonDriver`, `-py /opt/flink/usrlib/job.py`)
2. `upgradeMode: last-state` 가 요구하는 HA 설정은? kind 에서 켜려면 `high-availability.type: kubernetes` 와 어떤 저장소가 더 필요한가?
3. 세션 모드에서 잡 하나가 TM 을 죽이면 같은 TM 의 다른 잡은 어떻게 되나? application 모드가 권장되는 이유와 연결해 보자.

## 대응 테스트
- [tests/test_12_deploy.py](../tests/test_12_deploy.py), 매니페스트 [manifests/12-deploy/](../manifests/12-deploy/)

## 참고
- Operator 빠른 시작: https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/try-flink-kubernetes-operator/quick-start/
- FlinkDeployment / FlinkSessionJob 개요: https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/custom-resource/overview/
- 상태와 라이프사이클: https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/custom-resource/status-and-lifecycle/
- 잡 관리 (state, upgradeMode): https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/managing/job-management/
- 배포 모드 (application/session): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/overview/
- 설정 (config.yaml): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/config/
- Native Kubernetes: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/resource-providers/native_kubernetes/
