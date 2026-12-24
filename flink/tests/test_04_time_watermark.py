"""notes/04-time-watermark.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.

워터마크는 주기(auto-watermark-interval)마다 벽시계 기준으로 생성되므로, 원소 사이에 sleep 을 넣어 진행을 관찰한다.
"""
import time

from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import KeyedProcessFunction, ProcessFunction, StreamExecutionEnvironment
from pyflink.table import DataTypes, Schema, StreamTableEnvironment

LONG_MIN, LONG_MAX = -(2 ** 63), 2 ** 63 - 1
TT = Types.TUPLE([Types.STRING(), Types.LONG()])
EVENTS = [("a", 1000), ("a", 2000), ("a", 1500), ("a", 5000), ("a", 3000)]   # 1500, 3000 은 순서가 뒤바뀐 이벤트


def wm_env() -> StreamExecutionEnvironment:
    conf = Configuration()
    conf.set_string("python.fn-execution.bundle.size", "1")   # 원소마다 Python 번들을 끝내 워터마크가 사이사이 전달되게
    conf.set_string("python.fn-execution.bundle.time", "1")
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(1)
    env.get_config().set_auto_watermark_interval(10)
    return env


class ByField1(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[1]


def slow(sec):
    def f(v):
        time.sleep(sec)
        return v
    return f


class Probe(KeyedProcessFunction):
    """원소마다 (ts, 그때의 워터마크, 지각 여부) 를 내보내고, ts 에 이벤트 시간 타이머를 건다."""

    def process_element(self, v, ctx):
        wm = ctx.timer_service().current_watermark()
        yield ("elem", v[1], wm, v[1] < wm)
        ctx.timer_service().register_event_time_timer(v[1])

    def on_timer(self, ts, ctx):
        yield ("timer", ts, ctx.timer_service().current_watermark(), None)


def run(stream):
    out = list(stream.key_by(lambda t: t[0]).process(Probe()).execute_and_collect())
    elems = {ts: (wm, late) for kind, ts, wm, late in out if kind == "elem"}
    timers = [(ts, wm) for kind, ts, wm, _ in out if kind == "timer"]
    return out, elems, timers


BOUNDED_1S = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_millis(1000)).with_timestamp_assigner(ByField1())
MONOTONOUS = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(ByField1())


class TimestampProbe(ProcessFunction):
    def process_element(self, v, ctx):
        yield (v[1], ctx.timestamp(), ctx.timer_service().current_processing_time() > 1_600_000_000_000)


def test_without_assigner_timestamp_is_long_min_not_none():
    env = wm_env()
    out = list(env.from_collection(EVENTS[:2], type_info=TT).process(TimestampProbe()).execute_and_collect())
    assert out == [(1000, LONG_MIN, True), (2000, LONG_MIN, True)]   # 이벤트 시간은 없음(MIN), 처리 시간은 늘 있음


def test_end_of_input_emits_max_watermark_so_every_timer_fires():
    env = wm_env()
    out, elems, timers = run(env.from_collection(EVENTS, type_info=TT))   # 워터마크 전략 없음
    assert all(wm == LONG_MIN for wm, _ in elems.values())
    assert timers == [(1000, LONG_MAX), (1500, LONG_MAX), (2000, LONG_MAX), (3000, LONG_MAX), (5000, LONG_MAX)]   # ts 순서로


def test_bounded_out_of_orderness_watermark_lags_by_the_bound():
    env = wm_env()
    stream = env.from_collection(EVENTS, type_info=TT).map(slow(0.3), output_type=TT).disable_chaining() \
                .assign_timestamps_and_watermarks(BOUNDED_1S)
    out, elems, timers = run(stream)
    assert elems[1000] == (LONG_MIN, False)        # 첫 원소 전에는 워터마크가 없다
    assert elems[2000] == (-1, False)              # wm = 1000 - 1000 - 1
    assert elems[1500] == (999, False)             # 1s 안의 역전은 지각이 아니다
    assert elems[3000] == (3999, True)             # 5000 뒤에 온 3000 은 wm(3999) 보다 과거 → 지각
    assert (3000, LONG_MAX) in timers              # 지각 원소의 타이머(과거 시각)도 다음 워터마크에 바로 발화
    assert timers.index((1000, 3999)) < out.index(("elem", 3000, 3999, True))   # 5000 이 wm 을 3999 로 올려 1000~2000 타이머가 먼저 발화


def test_monotonous_strategy_makes_any_reordering_late():
    env = wm_env()
    stream = env.from_collection(EVENTS, type_info=TT).map(slow(0.3), output_type=TT).disable_chaining() \
                .assign_timestamps_and_watermarks(MONOTONOUS)
    _, elems, _ = run(stream)
    assert elems[2000] == (999, False)             # wm = 최대 ts - 1
    assert elems[1500] == (1999, True)             # 조금만 뒤바뀌어도 지각
    assert elems[3000] == (4999, True)


def test_watermark_timer_starves_when_chained_to_a_blocking_source():
    env = wm_env()
    stream = env.from_collection(EVENTS, type_info=TT).map(slow(0.3), output_type=TT) \
                .assign_timestamps_and_watermarks(BOUNDED_1S)   # disable_chaining 없음: 소스와 같은 태스크
    _, elems, timers = run(stream)
    assert all(wm == LONG_MIN for wm, _ in elems.values())   # 소스가 끝날 때까지 주기 워터마크가 안 나간다
    assert timers[-1] == (5000, LONG_MAX)


def test_union_takes_the_minimum_watermark_and_idleness_unblocks_it():
    # a: 0.4s 마다 1000, 2000, 1500, 5000, 3000 / b: 1.0s 마다 100, 200
    def fast(env, strategy):
        return env.from_collection(EVENTS, type_info=TT).map(slow(0.4), output_type=TT).disable_chaining() \
                  .assign_timestamps_and_watermarks(strategy)

    def stalled(env, strategy):
        return env.from_collection([("b", 100), ("b", 200)], type_info=TT).map(slow(1.0), output_type=TT).disable_chaining() \
                  .assign_timestamps_and_watermarks(strategy)

    env = wm_env()
    _, elems, _ = run(fast(env, MONOTONOUS).union(stalled(env, MONOTONOUS)))
    assert elems[1000][0] == elems[2000][0] == LONG_MIN      # b 가 아직 wm 을 안 내서 min = MIN
    assert elems[1500] == (99, False)                          # b 의 wm(99) 가 전체 wm. a 혼자면 1999 였을 것
    assert elems[5000] == (99, False)
    assert elems[200][0] in (99, 199)                          # a 가 끝나(MAX) 도 b 의 wm 이 상한

    env = wm_env()
    _, elems, _ = run(fast(env, MONOTONOUS).union(stalled(env, MONOTONOUS.with_idleness(Duration.of_millis(200)))))
    assert elems[2000] == (999, False)                         # b 가 idle 로 빠져 a 의 wm 이 전체 wm
    assert elems[100][1] is True and elems[100][0] >= 999      # 뒤늦게 깨어난 b 의 이벤트는 지각


def test_sql_watermark_ddl_and_rowtime_from_datastream():
    env = wm_env()
    st = StreamTableEnvironment.create(env)
    st.get_config().set("table.local-time-zone", "UTC")
    st.execute_sql("""
        CREATE TEMPORARY TABLE ev (k STRING, ts BIGINT, et AS TO_TIMESTAMP_LTZ(ts, 3),
                                   WATERMARK FOR et AS et - INTERVAL '1' SECOND)
        WITH ('connector' = 'datagen', 'number-of-rows' = '3', 'fields.k.length' = '1',
              'fields.ts.kind' = 'sequence', 'fields.ts.start' = '1000', 'fields.ts.end' = '3000')""")
    schema = str(st.from_path("ev").get_schema())
    assert "et: TIMESTAMP_LTZ(3) *ROWTIME*" in schema and "WATERMARK FOR et" in schema
    rows = [tuple(r) for r in st.sql_query("SELECT ts, CURRENT_WATERMARK(et) FROM ev").execute().collect()]
    assert rows == [(1000, None), (1001, None), (1002, None)]       # 첫 주기 워터마크 전이라 NULL

    ds = env.from_collection(EVENTS, type_info=TT).assign_timestamps_and_watermarks(MONOTONOUS)
    t = st.from_data_stream(ds, Schema.new_builder()
                            .column("f0", DataTypes.STRING()).column("f1", DataTypes.BIGINT())
                            .column_by_metadata("rowtime", DataTypes.TIMESTAMP_LTZ(3))
                            .watermark("rowtime", "SOURCE_WATERMARK()").build())
    assert "rowtime: TIMESTAMP_LTZ(3) *ROWTIME* METADATA" in str(t.get_schema())
    st.create_temporary_view("ev2", t)
    rows = [tuple(r) for r in st.sql_query("SELECT f1, CAST(rowtime AS STRING) FROM ev2").execute().collect()]
    assert rows[:2] == [(1000, "1970-01-01 00:00:01.000"), (2000, "1970-01-01 00:00:02.000")]
