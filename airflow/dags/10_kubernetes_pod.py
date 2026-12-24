"""10. KubernetesPodOperator: 태스크를 k8s Pod 로 실행한다. Airflow 워커에는 Python 패키지가 아니라 이미지 이름만 있으면 된다.
클러스터 접속은 Connection(kubernetes_default) 에 kube_config_path/context 를 두고, 네임스페이스는 conf 로 받는다."""
import pendulum

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, schedule=None, catchup=False, tags=["learn"])
NS = "{{ dag_run.conf['namespace'] }}"                       # 템플릿 필드라 실행 시점에 채워진다

with DAG(dag_id="kpo_basic", **COMMON):
    KubernetesPodOperator(
        task_id="hello", name="hello", namespace=NS,
        image="busybox:1.36", cmds=["sh", "-c"], arguments=["echo hello from $(hostname); sleep 1"],
        get_logs=True,                                        # 컨테이너 stdout 을 태스크 로그로 가져온다
    )                                                         # on_finish_action 기본 delete_pod: 끝나면 Pod 삭제

with DAG(dag_id="kpo_xcom", **COMMON):
    produce = KubernetesPodOperator(
        task_id="produce", name="produce", namespace=NS,
        image="busybox:1.36", cmds=["sh", "-c"],
        arguments=['mkdir -p /airflow/xcom && echo \'{"rows": 42, "source": "pod"}\' > /airflow/xcom/return.json'],
        do_xcom_push=True,                                    # sidecar 가 /airflow/xcom/return.json 을 읽어 XCom 으로
    )

    @task
    def consume(payload: dict) -> int:
        return payload["rows"] * 2

    consume(produce.output)

with DAG(dag_id="kpo_inspect", **COMMON):
    KubernetesPodOperator(
        task_id="inspect", name="inspect", namespace=NS,
        image="busybox:1.36", cmds=["sh", "-c"], arguments=["echo GREETING=$GREETING"],
        env_vars={"GREETING": "annyeong"},
        labels={"learn": "kpo"},
        container_resources={"requests": {"cpu": "50m", "memory": "32Mi"}, "limits": {"memory": "64Mi"}},
        on_finish_action="keep_pod",                          # 끝나도 Pod 를 남겨 spec 을 들여다본다 (테스트가 지운다)
    )

with DAG(dag_id="kpo_fail", **COMMON):
    KubernetesPodOperator(
        task_id="exit1", name="exit1", namespace=NS,
        image="busybox:1.36", cmds=["sh", "-c"], arguments=["echo about to fail; exit 1"],
        on_finish_action="delete_pod",
    )
