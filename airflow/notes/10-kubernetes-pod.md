# 10. KubernetesPodOperator: 태스크를 Pod 로

**한 줄 요약**: `KubernetesPodOperator`(KPO)는 "이 이미지로 이 명령을 이 네임스페이스에서" 를 선언하면 Airflow 가 Pod 를 만들고, 로그를 가져오고, 종료 코드로 성공/실패를 정하고, Pod 를 지운다. 워커에 Python 의존성을 설치할 필요가 없어 팀/언어가 다른 작업을 한 Airflow 에서 돌릴 때 쓴다.

## 핵심 개념
- **접속**: Connection `kubernetes_default`(conn_type `kubernetes`) 의 extra 에 `kube_config_path`, `context`. Airflow 자체가 클러스터 안에 있으면 `in_cluster=True` 로 ServiceAccount 사용. 테스트는 `dag.test(conn_file_path=...)` 로 주입(04장).
- **핵심 인자**: `namespace`, `image`, `cmds`(ENTRYPOINT 대체), `arguments`(CMD 대체), `env_vars`, `labels`, `container_resources`, `name`(+ `random_name_suffix` 기본 True). `namespace`/`image`/`cmds`/`arguments`/`env_vars`/`labels` 는 템플릿 필드라 `{{ dag_run.conf[...] }}` 가 된다.
- **라벨**: Airflow 가 `dag_id`, `task_id`, `run_id`, `try_number`, `kubernetes_pod_operator=True`, `airflow_version` 을 자동으로 붙인다. `kubectl get pods -l dag_id=x` 로 추적하고, 재시작 뒤 같은 Pod 를 다시 찾는 데(`already_checked`)도 쓴다.
- **로그**: `get_logs=True`(기본) 면 컨테이너 stdout 이 태스크 로그에 그대로 들어간다.
- **XCom**: `do_xcom_push=True` 면 sidecar 컨테이너가 붙고, 메인 컨테이너가 `/airflow/xcom/return.json` 에 쓴 JSON 이 XCom 이 된다. 일반 `@task` 가 `op.output` 으로 받는다.
- **on_finish_action**: `delete_pod`(기본, 성공/실패 모두 삭제), `keep_pod`, `delete_succeeded_pod`(실패한 것만 남겨 디버깅).
- **@task.kubernetes**: Python 함수를 Pod 안에서 실행하는 데코레이터 (이미지에 Python 필요). 이 장은 KPO 본체만 다뤘다.
- **KubernetesExecutor 와의 차이**: Executor 는 "모든 태스크를 Pod 에서" (인프라 결정), KPO 는 "이 태스크만 Pod 에서" (DAG 작성자 결정). 둘을 같이 쓰면 Pod 안에서 Pod 를 만든다.

## 실습 순서
```bash
cd airflow
uv run pytest tests/test_10_kubernetes_pod.py -v     # 약 30초. 네임스페이스를 스스로 만들고 지운다. 클러스터가 없으면 skip
# 손으로 보려면:
kubectl --context kind-learn create ns learn-airflow-10
kubectl --context kind-learn get pods -n learn-airflow-10 -l kubernetes_pod_operator=True -w   # 다른 터미널
uv run python -c "
from airflow.models import DagBag; DagBag(dag_folder='dags').get_dag('kpo_inspect').test(run_conf={'namespace': 'learn-airflow-10'}, conn_file_path='/tmp/conns.yaml')"
kubectl --context kind-learn delete ns learn-airflow-10
```

## 헷갈렸던 점 / 함정
- **삭제는 비동기다.** `delete_pod` 로 태스크가 success 가 된 직후 `kubectl get pods` 에는 Pod 가 `Running`/`Terminating` 으로 남아 있을 수 있다. 테스트는 "없어질 때까지" 기다린다.
- 실패하면 예외 메시지에 **Pod 스펙 전체(managed fields 포함)가 덤프** 되어 로그가 수백 줄이 된다. 실제 원인(`exit_code: 1`, `reason: Error`)은 `container_statuses.state.terminated` 에 있다. 로그 끝의 `Pod ... returned a failure` 만 보면 된다.
- `cmds` 는 ENTRYPOINT, `arguments` 는 CMD 다. 셸 문법(`$VAR`, `&&`)을 쓰려면 `cmds=["sh","-c"]`, `arguments=["..."]`.
- XCom 용 sidecar 는 `alpine` 이미지를 쓴다. 폐쇄망이면 `xcom_sidecar_container_image` 를 바꿔야 한다. 메인 컨테이너가 `/airflow/xcom` 디렉터리를 만들어야 한다(busybox 는 `mkdir -p` 필요).
- `namespace` 를 안 주면 Connection 의 namespace, 그것도 없으면 `default`. 실습 네임스페이스를 명시한다 (k8s 메모: default 는 건드리지 않는다).
- CI 의 airflow job 은 kind 클러스터가 없어 이 모듈이 skip 된다. k8s job 과 묶으려면 workflow 를 바꿔야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: KPO 는 Pod 를 만들고 끝이며, 결과를 Airflow 로 가져오려면 외부 저장소가 필요하다.
  **실제**: `do_xcom_push=True` + `/airflow/xcom/return.json` 으로 JSON 이 XCom 이 되고 다음 `@task` 가 dict 로 받았다. (`test_return_json_in_the_pod_becomes_xcom_for_the_next_task`)
- **오해**: 실패한 Pod 는 디버깅을 위해 남는다.
  **실제**: 기본 `delete_pod` 는 실패해도 지운다. 남기려면 `delete_succeeded_pod` 나 `keep_pod`. (`test_nonzero_exit_fails_the_task_and_still_deletes_the_pod`)
- **오해**: Pod 이름은 `name` 그대로다.
  **실제**: `inspect-88v5ycyk` 처럼 랜덤 접미사가 붙고(재실행 충돌 방지), 추적은 자동 라벨로 한다. (`test_kept_pod_shows_airflow_labels_env_and_resources`)
- **오해**: 성공하면 Pod 가 즉시 사라진다.
  **실제**: 삭제 요청만 하고 태스크가 끝난다. 몇 초 뒤에 없어진다. (`test_pod_runs_to_completion_and_is_deleted_afterwards`)

## 스스로 답해볼 질문
1. Airflow 를 k8s 안에 배포했을 때 KPO 가 Pod 를 만들려면 어떤 RBAC(05장)가 필요한가? Role 에 어떤 verbs 가 들어가나?
2. 같은 작업을 `@task` + 워커 패키지 설치 / KPO / KubernetesExecutor 중 무엇으로 할지 고르는 기준은?
3. KPO 태스크에 `retries=2` 를 주면 실패한 Pod 는 몇 개 생기고, 이름/라벨은 어떻게 다른가?

## 대응 테스트
- [tests/test_10_kubernetes_pod.py](../tests/test_10_kubernetes_pod.py) · DAG: [dags/10_kubernetes_pod.py](../dags/10_kubernetes_pod.py)

## 참고
- KubernetesPodOperator 가이드: https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html
- Kubernetes Connection: https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/connections/kubernetes.html
- XCom sidecar / do_xcom_push: https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html#how-does-xcom-work
- @task.kubernetes: https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/decorators/kubernetes.html
- KubernetesExecutor 와 비교: https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/kubernetes_executor.html
