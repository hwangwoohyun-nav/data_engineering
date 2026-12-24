"""notes/05-window.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import time

import pytest
from pyflink.common import Configuration, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import AggregateFunction, OutputTag, ProcessWindowFunction, StreamExecutionEnvironment
from pyflink.datastream.window import (EventTimeSessionWindows, SlidingEventTimeWindows, TumblingEventTimeWindows,
                                       TumblingProcessingTimeWindows)
from pyflink.table import DataTypes, Schema, StreamTableEnvironment
from pyflink.util.exceptions import TableException

LONG_MAX = 2 ** 63 - 1
TT = Types.TUPLE([Types.STRING(), Types.LONG(), Types.INT()])          # (key, ts, value)
EVENTS = [("a", 1000, 1), ("a", 2500, 2), ("b", 3000, 10), ("a", 4000, 3), ("a", 7000, 4), ("b", 12000, 20)]


def wm_env(parallelism=2) -> StreamExecutionEnvironment:
    conf = Configuration()
    conf.set_string("python.fn-execution.bundle.size", "1")
    conf.set_string("python.fn-execution.bundle.time", "1")
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(parallelism)
    env.get_config().set_auto_watermark_interval(10)
    return env


class ByField1(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[1]


MONOTONOUS = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(ByField1())


def keyed(env, data=EVENTS):
    return env.from_collection(data, type_info=TT).assign_timestamps_and_watermarks(MONOTONOUS).key_by(lambda t: t[0])


class WindowInfo(ProcessWindowFunction):
    """(key, window.start, window.end, 윈도우 안 값들) — 윈도우가 닫힐 때 원소 전부를 받는다."""

    def process(self, key, ctx, elements):
        yield (key, ctx.window().start, ctx.window().end, sorted(e[2] for e in elements))


class SumAgg(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, value, acc):
        return acc + value[2]

    def get_result(self, acc):
        return acc

    def merge(self, a, b):
        return a + b


class WithWindow(ProcessWindowFunction):
    def process(self, key, ctx, elements):
        yield (key, ctx.window().start, ctx.window().end, list(elements))


def test_tumbling_window_assignment_and_offset():
    out = keyed(wm_env()).window(TumblingEventTimeWindows.of(Time.seconds(5))).process(WindowInfo()).execute_and_collect()
    assert sorted(out) == [("a", 0, 5000, [1, 2, 3]), ("a", 5000, 10000, [4]), ("b", 0, 5000, [10]), ("b", 10000, 15000, [20])]
    out = keyed(wm_env()).window(TumblingEventTimeWindows.of(Time.seconds(5), Time.seconds(1))).process(WindowInfo()).execute_and_collect()
    assert sorted(out) == [("a", 1000, 6000, [1, 2, 3]), ("a", 6000, 11000, [4]), ("b", 1000, 6000, [10]), ("b", 11000, 16000, [20])]


def test_sliding_and_session_windows():
    out = keyed(wm_env()).window(SlidingEventTimeWindows.of(Time.seconds(5), Time.seconds(2))).process(WindowInfo()).execute_and_collect()
    assert [w for w in sorted(out) if w[0] == "a"] == [
        ("a", -2000, 3000, [1, 2]), ("a", 0, 5000, [1, 2, 3]), ("a", 2000, 7000, [2, 3]), ("a", 4000, 9000, [3, 4]), ("a", 6000, 11000, [4])]
    out = keyed(wm_env()).window(EventTimeSessionWindows.with_gap(Time.seconds(2))).process(WindowInfo()).execute_and_collect()
    assert sorted(out) == [("a", 1000, 6000, [1, 2, 3]), ("a", 7000, 9000, [4]), ("b", 3000, 5000, [10]), ("b", 12000, 14000, [20])]   # end = 마지막 ts + gap


def test_reduce_aggregate_and_process_differ_in_what_they_output():
    w = keyed(wm_env()).window(TumblingEventTimeWindows.of(Time.seconds(5)))
    assert sorted(w.reduce(lambda a, b: (a[0], max(a[1], b[1]), a[2] + b[2])).execute_and_collect()) == [
        ("a", 4000, 6), ("a", 7000, 4), ("b", 3000, 10), ("b", 12000, 20)]          # 입력과 같은 타입, 윈도우 정보 없음
    w = keyed(wm_env()).window(TumblingEventTimeWindows.of(Time.seconds(5)))
    assert sorted(w.aggregate(SumAgg(), accumulator_type=Types.INT(), output_type=Types.INT()).execute_and_collect()) == [4, 6, 10, 20]
    w = keyed(wm_env()).window(TumblingEventTimeWindows.of(Time.seconds(5)))
    out = w.aggregate(SumAgg(), window_function=WithWindow(), accumulator_type=Types.INT(),
                      output_type=Types.PICKLED_BYTE_ARRAY()).execute_and_collect()
    assert sorted(out) == [("a", 0, 5000, [6]), ("a", 5000, 10000, [4]), ("b", 0, 5000, [10]), ("b", 10000, 15000, [20])]   # 증분 집계 + 윈도우 메타
    out = keyed(wm_env(1)).count_window(2).reduce(lambda a, b: (a[0], b[1], a[2] + b[2])).execute_and_collect()
    assert sorted(out) == [("a", 2500, 3), ("a", 7000, 7), ("b", 12000, 30)]       # 키마다 2개씩 (병렬도 1: 아래 함정)


def test_parallel_stage_before_key_by_breaks_per_key_order():
    seen = set()
    for _ in range(5):
        out = keyed(wm_env(2)).count_window(2).reduce(lambda a, b: (a[0], b[1], a[2] + b[2])).execute_and_collect()
        seen.add(tuple(sorted(out)))
    assert len(seen) > 1                                   # 소스(병렬도 1) → 워터마크 연산자(병렬도 2) → key_by 를 지나며 키 안 순서가 섞인다


def test_processing_time_window_never_fires_if_the_job_ends_first():
    out = keyed(wm_env()).window(TumblingProcessingTimeWindows.of(Time.seconds(10))).reduce(lambda a, b: (a[0], b[1], a[2] + b[2])).execute_and_collect()
    assert list(out) == []


def slow(v):
    time.sleep(0.3)
    return v


LATE_EVENTS = [("a", 1000, 1), ("a", 2000, 2), ("a", 6000, 3), ("a", 3000, 4), ("a", 12000, 5), ("a", 1500, 6)]


def slow_keyed(env):
    return env.from_collection(LATE_EVENTS, type_info=TT).map(slow, output_type=TT).disable_chaining() \
              .assign_timestamps_and_watermarks(MONOTONOUS).key_by(lambda t: t[0])


def late_tag():
    return OutputTag("late", Types.TUPLE([Types.STRING(), Types.LONG(), Types.INT()]))   # 파이프라인마다 새로 만든다 (아래 함정)


def test_late_elements_are_dropped_unless_allowed_lateness_or_side_output():
    tag = late_tag()
    main = slow_keyed(wm_env(1)).window(TumblingEventTimeWindows.of(Time.seconds(5))).side_output_late_data(tag).process(WindowInfo())
    late = main.get_side_output(tag)
    assert list(main.execute_and_collect()) == [("a", 0, 5000, [1, 2]), ("a", 5000, 10000, [3]), ("a", 10000, 15000, [5])]
    assert list(late.execute_and_collect()) == [("a", 3000, 4), ("a", 1500, 6)]     # 6000 이 wm 을 5999 로 올린 뒤 온 3000 은 지각

    tag = late_tag()
    main = slow_keyed(wm_env(1)).window(TumblingEventTimeWindows.of(Time.seconds(5))).allowed_lateness(3000) \
        .side_output_late_data(tag).process(WindowInfo())
    late = main.get_side_output(tag)
    assert list(main.execute_and_collect()) == [
        ("a", 0, 5000, [1, 2]), ("a", 0, 5000, [1, 2, 4]),        # 허용 지각(3s) 안의 3000 → 같은 윈도우가 다시 발화
        ("a", 5000, 10000, [3]), ("a", 10000, 15000, [5])]
    assert list(late.execute_and_collect()) == [("a", 1500, 6)]  # wm 11999 > 5000 + 3000 이라 side output


def test_output_tag_cannot_be_reused_after_its_java_object_is_created():
    tag = late_tag()
    first = slow_keyed(wm_env(1)).window(TumblingEventTimeWindows.of(Time.seconds(5))).side_output_late_data(tag).process(WindowInfo())
    first.get_side_output(tag)
    list(first.execute_and_collect())                     # 실행하면서 tag 의 Java 객체(와 중첩 타입의 Java 객체)가 만들어진다
    with pytest.raises(TypeError, match="cannot pickle '_thread.RLock' object"):
        slow_keyed(wm_env(1)).window(TumblingEventTimeWindows.of(Time.seconds(5))).side_output_late_data(tag).process(WindowInfo())


def test_sql_window_tvfs():
    env = wm_env(1)
    st = StreamTableEnvironment.create(env)
    st.get_config().set("table.local-time-zone", "UTC")
    ds = env.from_collection(EVENTS, type_info=TT).assign_timestamps_and_watermarks(MONOTONOUS)
    t = st.from_data_stream(ds, Schema.new_builder()
                            .column("f0", DataTypes.STRING()).column("f1", DataTypes.BIGINT()).column("f2", DataTypes.INT())
                            .column_by_metadata("rowtime", DataTypes.TIMESTAMP_LTZ(3))
                            .watermark("rowtime", "SOURCE_WATERMARK()").build())
    st.create_temporary_view("ev", t)

    def q(sql):
        rows = list(st.sql_query(sql).execute().collect())
        ordered = sorted(rows, key=lambda r: (r[0], r[1]))
        return [(r[0], r[1].strftime("%H:%M:%S"), r[2].strftime("%H:%M:%S"), r[3]) for r in ordered], rows

    tumble, rows = q("SELECT f0, window_start, window_end, SUM(f2) FROM TABLE(TUMBLE(TABLE ev, DESCRIPTOR(rowtime), INTERVAL '5' SECOND)) "
                     "GROUP BY f0, window_start, window_end")
    assert tumble == [("a", "00:00:00", "00:00:05", 6), ("a", "00:00:05", "00:00:10", 4), ("b", "00:00:00", "00:00:05", 10), ("b", "00:00:10", "00:00:15", 20)]
    assert {r.get_row_kind().name for r in rows} == {"INSERT"}                     # 윈도우 집계는 append-only (03장 GROUP BY 와 다르다)

    hop, _ = q("SELECT f0, window_start, window_end, SUM(f2) FROM TABLE(HOP(TABLE ev, DESCRIPTOR(rowtime), INTERVAL '2' SECOND, INTERVAL '6' SECOND)) "
               "GROUP BY f0, window_start, window_end")
    assert [h for h in hop if h[0] == "a"][:3] == [("a", "23:59:56", "00:00:02", 1), ("a", "23:59:58", "00:00:04", 3), ("a", "00:00:00", "00:00:06", 6)]
    with pytest.raises(TableException, match="size must be an integral multiple of slide"):
        q("SELECT f0, window_start, window_end, SUM(f2) FROM TABLE(HOP(TABLE ev, DESCRIPTOR(rowtime), INTERVAL '2' SECOND, INTERVAL '5' SECOND)) "
          "GROUP BY f0, window_start, window_end")

    cumulate, _ = q("SELECT f0, window_start, window_end, SUM(f2) FROM TABLE(CUMULATE(TABLE ev, DESCRIPTOR(rowtime), INTERVAL '5' SECOND, INTERVAL '10' SECOND)) "
                    "GROUP BY f0, window_start, window_end")
    assert [c for c in cumulate if c[0] == "a"] == [("a", "00:00:00", "00:00:05", 6), ("a", "00:00:00", "00:00:10", 10)]   # 같은 start, 커지는 end

    session, _ = q("SELECT f0, window_start, window_end, SUM(f2) FROM TABLE(SESSION(TABLE ev PARTITION BY f0, DESCRIPTOR(rowtime), INTERVAL '2' SECOND)) "
                   "GROUP BY f0, window_start, window_end")
    assert session == [("a", "00:00:01", "00:00:06", 6), ("a", "00:00:07", "00:00:09", 4), ("b", "00:00:03", "00:00:05", 10), ("b", "00:00:12", "00:00:14", 20)]
