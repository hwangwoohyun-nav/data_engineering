"""datahub/notes/14-openlineage-spark-airflow.md: DataHub Airflow 플러그인(리스너) 이 DAG/Task 를 DataFlow/DataJob 으로, inlets/outlets 를 계보로 보낸다.
플러그인은 airflow.cfg [datahub] (또는 AIRFLOW__DATAHUB__*) 와 연결 `datahub_rest_default` 를 읽는다."""
from datetime import datetime

from airflow.sdk import DAG, task
from airflow.sdk.definitions.asset import Asset
from datahub_airflow_plugin.entities import Dataset, Urn

with DAG(dag_id="datahub_lineage", start_date=datetime(2026, 1, 1), schedule="@daily", catchup=False, tags=["learn", "datahub"], doc_md="학습용 DAG") as dag:

    @task(inlets=[Dataset("postgres", "shop.public.orders", env="PROD", platform_instance="learn14")],
          outlets=[Dataset("s3", "learn-bucket/daily/orders.parquet"), Urn("urn:li:dataset:(urn:li:dataPlatform:learn,daily_summary,PROD)")], owner="learn-team")
    def extract(**context):
        return {"rows": 2}

    @task(inlets=[Asset("s3://learn-bucket/daily/orders.parquet")], outlets=[Asset("report_asset")])
    def report(rows):
        assert rows["rows"] == 2
        return "ok"

    report(extract())
