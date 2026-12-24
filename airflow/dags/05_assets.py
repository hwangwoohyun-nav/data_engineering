"""05. Asset: '이 데이터가 갱신되면 실행' 을 선언하는 데이터 기반 스케줄링. Sensor 의 폴링을 이벤트로 바꾼다.
producer 태스크가 outlets 로 Asset 을 갱신하면 AssetEvent 가 생기고, schedule=[asset] 인 DAG 가 트리거된다."""
from pathlib import Path

import pendulum

from airflow.sdk import DAG, Asset, asset, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, catchup=False, tags=["learn"])

raw = Asset(name="raw_orders", uri="file:///tmp/learn/raw_orders.csv")   # name 과 uri 는 각각 유일해야 한다
clean = Asset(name="clean_orders")                                        # name 만 주면 uri 도 name 이 된다


def state_dir() -> Path:
    return Path(get_current_context()["dag_run"].conf["state_dir"])


# 1) 생산자: outlets 에 적힌 Asset 을 "갱신했다" 고 알린다. extra 로 메타데이터를 실어 보낼 수 있다.
with DAG(dag_id="produce_raw", schedule=None, **COMMON):

    @task(outlets=[raw])
    def write_raw() -> int:
        rows = ["a,1", "b,2", "c,3"]
        (state_dir() / "raw_orders.csv").write_text("\n".join(rows))
        get_current_context()["outlet_events"][raw].extra = {"rows": len(rows), "path": str(state_dir())}
        return len(rows)

    write_raw()


# 2) 소비자: raw 가 갱신될 때마다 실행. inlets 로 받은 Asset 의 이벤트(extra)를 읽을 수 있다.
with DAG(dag_id="clean_on_raw", schedule=[raw], **COMMON):

    @task(inlets=[raw], outlets=[clean])
    def clean_rows() -> dict:
        events = get_current_context()["inlet_events"][raw]
        last = events[-1]                                      # 가장 최근 갱신 이벤트
        return {"rows": last.extra.get("rows"), "n_events": len(events)}

    clean_rows()


# 3) 조건 조합: 둘 다 갱신돼야(AND) / 하나라도(OR)
with DAG(dag_id="report_when_both", schedule=(raw & clean), **COMMON):

    @task
    def report_both():
        return "both"

    report_both()


with DAG(dag_id="report_when_any", schedule=(raw | clean), **COMMON):

    @task
    def report_any():
        return "any"

    report_any()


# 4) @asset: "Asset 이 곧 DAG". 함수 이름이 asset 이름이자 dag_id 가 되고, 함수가 그 Asset 을 만드는 태스크가 된다.
@asset(schedule=None, tags=["learn"])          # start_date/catchup 은 받지 않는다
def daily_summary() -> int:
    return 42
