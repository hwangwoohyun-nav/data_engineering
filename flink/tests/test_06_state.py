"""notes/06-state.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import time

from pyflink.common import Configuration, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import KeyedBroadcastProcessFunction, KeyedProcessFunction, ProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.state import (ListStateDescriptor, MapStateDescriptor, ReducingStateDescriptor, StateTtlConfig,
                                      ValueStateDescriptor)

TT = Types.TUPLE([Types.STRING(), Types.INT()])


def state_env(parallelism=1) -> StreamExecutionEnvironment:
    conf = Configuration()
    conf.set_string("python.fn-execution.bundle.size", "1")
    conf.set_string("python.fn-execution.bundle.time", "1")
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(parallelism)
    return env


def slow(v):
    time.sleep(0.3)
    return v


class AllStates(KeyedProcessFunction):
    def open(self, ctx):
        self.cnt = ctx.get_state(ValueStateDescriptor("cnt", Types.INT()))
        self.hist = ctx.get_list_state(ListStateDescriptor("hist", Types.INT()))
        self.seen = ctx.get_map_state(MapStateDescriptor("seen", Types.INT(), Types.STRING()))
        self.total = ctx.get_reducing_state(ReducingStateDescriptor("total", lambda a, b: a + b, Types.INT()))

    def process_element(self, v, ctx):
        self.cnt.update((self.cnt.value() or 0) + 1)
        self.hist.add(v[1])
        self.seen.put(v[1], str(v[1]))
        self.total.add(v[1])
        yield (v[0], self.cnt.value(), list(self.hist.get()), sorted(self.seen.keys()), self.total.get())


def test_keyed_state_is_scoped_to_the_current_key():
    data = [("a", 1), ("b", 10), ("a", 2), ("a", 3), ("b", 20)]
    out = list(state_env().from_collection(data, type_info=TT).key_by(lambda t: t[0]).process(AllStates()).execute_and_collect())
    assert out == [("a", 1, [1], [1], 1), ("b", 1, [10], [10], 10), ("a", 2, [1, 2], [1, 2], 3),
                   ("a", 3, [1, 2, 3], [1, 2, 3], 6), ("b", 2, [10, 20], [10, 20], 30)]


class InitialAndClear(KeyedProcessFunction):
    def open(self, ctx):
        self.s = ctx.get_state(ValueStateDescriptor("s", Types.INT()))
        self.l = ctx.get_list_state(ListStateDescriptor("l", Types.INT()))

    def process_element(self, v, ctx):
        yield (self.s.value(), list(self.l.get()))
        self.s.update(v[1])
        self.s.clear()
        yield (self.s.value(), None)


def test_state_starts_empty_and_clear_resets_it():
    out = list(state_env().from_collection([("a", 1)], type_info=TT).key_by(lambda t: t[0]).process(InitialAndClear()).execute_and_collect())
    assert out == [(None, []), (None, None)]


class NonKeyedAccess(ProcessFunction):
    def open(self, ctx):
        try:
            ctx.get_state(ValueStateDescriptor("s", Types.INT()))
            self.err = None
        except Exception as ex:
            self.err = str(ex)

    def process_element(self, v, ctx):
        yield self.err


def test_keyed_state_is_unavailable_without_key_by():
    out = list(state_env().from_collection([("a", 1)], type_info=TT).process(NonKeyedAccess()).execute_and_collect())
    assert out == ["This state is only accessible by functions executed on a KeyedStream."]


class TtlCounter(KeyedProcessFunction):
    def __init__(self, ttl_ms):
        self.ttl_ms = ttl_ms

    def open(self, ctx):
        desc = ValueStateDescriptor("cnt", Types.INT())
        desc.enable_time_to_live(StateTtlConfig.new_builder(Time.milliseconds(self.ttl_ms))
                                 .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                                 .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired).build())
        self.cnt = ctx.get_state(desc)

    def process_element(self, v, ctx):
        self.cnt.update((self.cnt.value() or 0) + 1)
        yield (v[0], self.cnt.value())


def test_state_ttl_is_processing_time_since_last_write():
    seq = [("a", 1), ("b", 1), ("b", 2), ("b", 3), ("a", 2)]      # a 의 두 번째 방문은 첫 방문 1.2s 뒤, b 는 0.3s 간격

    def run(ttl_ms):
        return list(state_env().from_collection(seq, type_info=TT).map(slow, output_type=TT)
                    .key_by(lambda t: t[0]).process(TtlCounter(ttl_ms)).execute_and_collect())

    assert run(500) == [("a", 1), ("b", 1), ("b", 2), ("b", 3), ("a", 1)]    # a 는 만료돼 1 부터 다시, b 는 계속 갱신돼 살아 있음
    assert run(5000) == [("a", 1), ("b", 1), ("b", 2), ("b", 3), ("a", 2)]


class ByField1(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[1]


class CountUntilQuiet(KeyedProcessFunction):
    """마지막 이벤트 뒤 1초(이벤트 시간) 동안 조용하면 개수를 내보내고 상태를 비운다."""

    def open(self, ctx):
        self.cnt = ctx.get_state(ValueStateDescriptor("cnt", Types.INT()))
        self.timer = ctx.get_state(ValueStateDescriptor("timer", Types.LONG()))

    def process_element(self, v, ctx):
        self.cnt.update((self.cnt.value() or 0) + 1)
        if self.timer.value() is not None:
            ctx.timer_service().delete_event_time_timer(self.timer.value())
        ctx.timer_service().register_event_time_timer(v[1] + 1000)
        self.timer.update(v[1] + 1000)

    def on_timer(self, ts, ctx):
        yield (ctx.get_current_key(), ts, self.cnt.value())
        self.cnt.clear()
        self.timer.clear()


def test_timer_and_state_together_make_a_session_counter():
    tt = Types.TUPLE([Types.STRING(), Types.LONG()])
    ev = [("a", 1000), ("a", 1500), ("b", 1200), ("a", 5000), ("b", 1900)]
    ws = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(ByField1())
    out = list(state_env().from_collection(ev, type_info=tt).assign_timestamps_and_watermarks(ws)
               .key_by(lambda t: t[0]).process(CountUntilQuiet()).execute_and_collect())
    assert out == [("b", 2900, 2), ("a", 6000, 3)]     # a 의 1000/1500 타이머는 삭제되고 5000+1000 에 한 번만


RULES = MapStateDescriptor("rules", Types.STRING(), Types.INT())


class ApplyRules(KeyedBroadcastProcessFunction):
    def process_element(self, v, ctx):
        yield (v[0], v[1], ctx.get_broadcast_state(RULES).get(v[0]))

    def process_broadcast_element(self, rule, ctx):
        ctx.get_broadcast_state(RULES).put(rule[0], rule[1])


class WriteFromDataSide(KeyedBroadcastProcessFunction):
    def process_element(self, v, ctx):
        try:
            ctx.get_broadcast_state(RULES).put("x", 1)
            yield "wrote"
        except AttributeError as ex:
            yield str(ex)

    def process_broadcast_element(self, rule, ctx):
        pass


def test_broadcast_state_reaches_every_parallel_instance_and_is_read_only_on_the_data_side():
    env = state_env(parallelism=2)
    rules = env.from_collection([("a", 100), ("b", 200)], type_info=TT).broadcast(RULES)
    data = env.from_collection([("a", 1), ("b", 2), ("c", 3)], type_info=TT).map(slow, output_type=TT).disable_chaining().key_by(lambda t: t[0])
    out = data.connect(rules).process(ApplyRules()).execute_and_collect()
    assert sorted(out, key=lambda t: t[0]) == [("a", 1, 100), ("b", 2, 200), ("c", 3, None)]   # 두 subtask 모두 규칙을 갖고 있다

    env = state_env()
    rules = env.from_collection([("a", 100)], type_info=TT).broadcast(RULES)
    data = env.from_collection([("a", 1)], type_info=TT).key_by(lambda t: t[0])
    out = list(data.connect(rules).process(WriteFromDataSide(), output_type=Types.STRING()).execute_and_collect())
    assert out == ["'SynchronousReadOnlyBroadcastRuntimeState' object has no attribute 'put'"]
