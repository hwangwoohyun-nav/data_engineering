"""13. Delta Lake 와 연결: 생산 DAG 가 Delta 테이블에 멱등하게 쓰고(deltalake 08장) Asset 이벤트에 버전 범위를 싣는다.
소비 DAG 는 그 이벤트(inlet_events)의 범위만큼 Change Data Feed(deltalake 11장)를 읽어 증분 처리한다."""
import pendulum
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

from airflow.sdk import DAG, Asset, get_current_context, task

START = pendulum.datetime(2026, 1, 1, tz="UTC")
COMMON = dict(start_date=START, catchup=False, tags=["learn", "deltalake"])
APP = "orders_loader"

orders = Asset(name="delta_orders")


with DAG(dag_id="delta_producer", schedule=None, **COMMON):

    @task(outlets=[orders])
    def upsert_batch():
        ctx = get_current_context()
        conf = ctx["dag_run"].conf
        path, batch = conf["table"], int(conf["batch"])
        rows = pa.table({"id": [r["id"] for r in conf["rows"]], "amount": [r["amount"] for r in conf["rows"]]})
        props = CommitProperties(app_transactions=[Transaction(app_id=APP, version=batch)])
        try:
            dt = DeltaTable(path)
        except Exception:                                                     # 첫 배치: 테이블 생성 (CDF 켜고)
            dt = None
        before = dt.version() if dt else -1
        if dt and (dt.transaction_version(APP) or 0) >= batch:
            after = before                                                    # 이미 반영된 배치: 쓰지 않는다 (멱등)
        elif dt is None:
            write_deltalake(path, rows, configuration={"delta.enableChangeDataFeed": "true"}, commit_properties=props)
            after = 0
        else:
            (dt.merge(rows, "t.id = s.id", source_alias="s", target_alias="t", commit_properties=props)
               .when_matched_update_all().when_not_matched_insert_all().execute())
            after = DeltaTable(path).version()
        ctx["outlet_events"][orders].extra = {"table": path, "from_version": before + 1, "to_version": after}
        return {"batch": batch, "from_version": before + 1, "to_version": after}

    upsert_batch()


with DAG(dag_id="delta_consumer", schedule=[orders], **COMMON):

    @task(inlets=[orders])
    def apply_changes() -> dict:
        ctx = get_current_context()
        extra = ctx["inlet_events"][orders][-1].extra                           # 가장 최근 이벤트가 알려 준 범위
        if extra["from_version"] > extra["to_version"]:
            return {"changes": 0, "state": {}}                                  # 빈 범위 (생산자가 멱등 재실행된 경우)
        dt = DeltaTable(extra["table"])
        cdf = pa.table(dt.load_cdf(starting_version=extra["from_version"], ending_version=extra["to_version"]).read_all())
        state = {}
        for r in sorted(cdf.to_pylist(), key=lambda r: r["_commit_version"]):
            if r["_change_type"] in ("insert", "update_postimage"):
                state[r["id"]] = r["amount"]
            elif r["_change_type"] == "delete":
                state[r["id"]] = None
        return {"changes": cdf.num_rows, "range": [extra["from_version"], extra["to_version"]], "state": state}

    apply_changes()
