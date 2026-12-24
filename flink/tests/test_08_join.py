"""notes/08-join.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.

SQL 조인 테스트는 orders/clicks 를 **한 소스** 에서 filter 로 갈라 만든다. 두 소스를 따로 두면 도착 순서가 실행마다 달라
left join 의 retract 가 보일 때도 안 보일 때도 있다.
"""
import pytest
from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import KeyedCoProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.state import ListStateDescriptor
from pyflink.table import DataTypes, EnvironmentSettings, Schema, StreamTableEnvironment, TableEnvironment
from pyflink.util.exceptions import TableException

T4 = Types.TUPLE([Types.STRING(), Types.STRING(), Types.LONG(), Types.STRING()])   # (kind, user, ts, payload)
EVENTS = [("order", "u1", 1000, "o1"), ("click", "u1", 1500, "cart"), ("order", "u2", 2000, "o2"),
          ("click", "u2", 2500, "home"), ("click", "u1", 2600, "promo"), ("order", "u3", 3000, "o3"),
          ("click", "u1", 9000, "far")]
TIERS = [("tier", "u1", 0, "bronze"), ("tier", "u1", 2550, "gold"), ("tier", "u2", 0, "silver")]


class ByTs(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[2]


MONOTONOUS = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(ByTs())
SCHEMA = Schema.new_builder().column("f0", DataTypes.STRING()).column("f1", DataTypes.STRING()) \
    .column("f2", DataTypes.BIGINT()).column("f3", DataTypes.STRING()) \
    .column_by_metadata("rowtime", DataTypes.TIMESTAMP_LTZ(3)).watermark("rowtime", "SOURCE_WATERMARK()").build()


@pytest.fixture
def st():
    env = StreamExecutionEnvironment.get_execution_environment(Configuration())
    env.set_parallelism(1)
    st = StreamTableEnvironment.create(env)
    st.get_config().set("table.local-time-zone", "UTC")
    ev = env.from_collection(EVENTS, type_info=T4).assign_timestamps_and_watermarks(MONOTONOUS)
    st.create_temporary_view("ev", st.from_data_stream(ev, SCHEMA))
    st.execute_sql("CREATE TEMPORARY VIEW orders AS SELECT f1 AS user_id, f3 AS order_id, rowtime FROM ev WHERE f0 = 'order'")
    st.execute_sql("CREATE TEMPORARY VIEW clicks AS SELECT f1 AS user_id, f3 AS page, rowtime FROM ev WHERE f0 = 'click'")
    tiers = env.from_collection(TIERS, type_info=T4).assign_timestamps_and_watermarks(MONOTONOUS)
    st.create_temporary_view("tiers_raw", st.from_data_stream(tiers, SCHEMA))
    st.execute_sql("""CREATE TEMPORARY VIEW tiers AS
        SELECT f1 AS user_id, f3 AS tier, rowtime FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY f1 ORDER BY rowtime DESC) AS rn FROM tiers_raw) WHERE rn = 1""")
    return st


def q(st, sql):
    """(RowKind, 컬럼...) 목록. 시간 컬럼은 뺀다."""
    return [(r.get_row_kind().name,) + tuple(x for x in r if not hasattr(x, "isoformat")) for r in st.sql_query(sql).execute().collect()]


def join_nodes(st, sql):
    return [l.strip().split("(")[0].lstrip("+- ") for l in st.sql_query(sql).explain().splitlines() if "Join(" in l][-1]


def test_regular_join_keeps_everything_forever_and_left_join_retracts(st):
    inner = "SELECT o.order_id, c.page FROM orders o JOIN clicks c ON o.user_id = c.user_id"
    assert q(st, inner) == [("INSERT", "o1", "cart"), ("INSERT", "o2", "home"), ("INSERT", "o1", "promo"), ("INSERT", "o1", "far")]   # 9000 의 클릭도 1000 의 주문과 조인
    assert join_nodes(st, inner) == "Join"

    left = "SELECT o.order_id, c.page FROM orders o LEFT JOIN clicks c ON o.user_id = c.user_id"
    assert q(st, left) == [
        ("INSERT", "o1", None), ("DELETE", "o1", None), ("INSERT", "o1", "cart"),    # 짝이 없을 때 null 행을 냈다가, 짝이 오면 지우고 다시 낸다
        ("INSERT", "o2", None), ("DELETE", "o2", None), ("INSERT", "o2", "home"),
        ("INSERT", "o3", None), ("INSERT", "o1", "promo"), ("INSERT", "o1", "far")]
    with pytest.raises(TableException, match="doesn't support consuming update and delete changes"):
        st.to_data_stream(st.sql_query(left))


def test_interval_join_bounds_the_state_by_time(st):
    interval = """SELECT o.order_id, c.page FROM orders o JOIN clicks c ON o.user_id = c.user_id
                  AND c.rowtime BETWEEN o.rowtime AND o.rowtime + INTERVAL '1' SECOND"""
    assert sorted(q(st, interval)) == [("INSERT", "o1", "cart"), ("INSERT", "o2", "home")]     # promo(2600), far(9000) 는 범위 밖
    assert join_nodes(st, interval) == "IntervalJoin"
    left = """SELECT o.order_id, c.page FROM orders o LEFT JOIN clicks c ON o.user_id = c.user_id
              AND c.rowtime BETWEEN o.rowtime AND o.rowtime + INTERVAL '1' SECOND"""
    assert q(st, left) == [("INSERT", "o1", "cart"), ("INSERT", "o2", "home"), ("INSERT", "o3", None)]   # retract 없이 INSERT 만


def test_temporal_join_picks_the_version_valid_at_event_time(st):
    rows = q(st, """SELECT o.order_id, t.tier FROM orders o
                    LEFT JOIN tiers FOR SYSTEM_TIME AS OF o.rowtime AS t ON o.user_id = t.user_id""")
    assert sorted(rows) == [("INSERT", "o1", "bronze"), ("INSERT", "o2", "silver"), ("INSERT", "o3", None)]
    rows = q(st, """SELECT c.page, t.tier FROM clicks c
                    LEFT JOIN tiers FOR SYSTEM_TIME AS OF c.rowtime AS t ON c.user_id = t.user_id""")
    assert sorted(rows) == [("INSERT", "cart", "bronze"), ("INSERT", "far", "gold"), ("INSERT", "home", "silver"), ("INSERT", "promo", "gold")]   # 2550 에 gold 로 바뀜


def test_batch_join_uses_hash_join_and_state_ttl_is_a_config():
    tb = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    tb.create_temporary_view("o", tb.from_elements([(u, p) for k, u, _, p in EVENTS if k == "order"], ["user_id", "order_id"]))
    tb.create_temporary_view("c", tb.from_elements([(u, p) for k, u, _, p in EVENTS if k == "click"], ["user_id", "page"]))
    sql = "SELECT o.order_id, c.page FROM o JOIN c ON o.user_id = c.user_id"
    assert sorted(tuple(r) for r in tb.sql_query(sql).execute().collect()) == [("o1", "cart"), ("o1", "far"), ("o1", "promo"), ("o2", "home")]
    plan = tb.sql_query(sql).explain()
    assert "HashJoin" in plan and join_nodes(tb, sql) == "AdaptiveJoin"   # 물리 계획은 HashJoin, 실행 계획은 런타임에 고르는 AdaptiveJoin

    st = StreamTableEnvironment.create(StreamExecutionEnvironment.get_execution_environment(Configuration()))
    assert st.get_config().get("table.exec.state.ttl", None) is None
    st.get_config().set("table.exec.state.ttl", "1 h")
    assert st.get_config().get("table.exec.state.ttl", None) == "1 h"


class ManualJoin(KeyedCoProcessFunction):
    """DataStream 에는 join 이 없다. connect 한 두 스트림을 키별 상태에 쌓아 두고 서로 맞춰 내보낸다."""

    def open(self, ctx):
        self.orders = ctx.get_list_state(ListStateDescriptor("orders", Types.STRING()))
        self.clicks = ctx.get_list_state(ListStateDescriptor("clicks", Types.STRING()))

    def process_element1(self, v, ctx):
        self.orders.add(v[3])
        for page in self.clicks.get():
            yield (v[3], page)

    def process_element2(self, v, ctx):
        self.clicks.add(v[3])
        for order in self.orders.get():
            yield (order, v[3])


def test_datastream_has_no_join_only_connect():
    from pyflink.datastream import DataStream, KeyedStream
    assert not any(hasattr(cls, m) for cls in (DataStream, KeyedStream) for m in ("join", "interval_join", "co_group"))
    env = StreamExecutionEnvironment.get_execution_environment(Configuration())
    env.set_parallelism(1)
    orders = env.from_collection([e for e in EVENTS if e[0] == "order"], type_info=T4).key_by(lambda t: t[1])
    clicks = env.from_collection([e for e in EVENTS if e[0] == "click"], type_info=T4).key_by(lambda t: t[1])
    out = orders.connect(clicks).process(ManualJoin()).execute_and_collect()
    assert sorted(out) == [("o1", "cart"), ("o1", "far"), ("o1", "promo"), ("o2", "home")]
