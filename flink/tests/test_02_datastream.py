"""notes/02-datastream.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest
from py4j.protocol import Py4JJavaError
from pyflink.common import Row, Types
from pyflink.datastream import (CoMapFunction, FlatMapFunction, KeyedProcessFunction, OutputTag, ProcessFunction,
                                RuntimeExecutionMode)

from conftest import new_env


def test_without_output_type_everything_is_pickled_but_still_works(env):
    src = env.from_collection([1, 2, 3])
    assert str(src.get_type()) == "PickledByteArrayTypeInfo"
    mapped = src.map(lambda x: [x, {"k": x}])                        # 어떤 Python 객체든 pickle 로 흐른다
    assert str(mapped.get_type()) == "PickledByteArrayTypeInfo"
    assert sorted(mapped.execute_and_collect()) == [[1, {"k": 1}], [2, {"k": 2}], [3, {"k": 3}]]
    assert str(src.map(lambda x: x + 1, output_type=Types.INT()).get_type()) == "Integer"

    batch = new_env(RuntimeExecutionMode.BATCH)
    pickled = batch.from_collection([("a", 1), ("a", 2), ("b", 1)])
    assert sorted(pickled.key_by(lambda t: t[0]).reduce(lambda a, b: (a[0], a[1] + b[1])).execute_and_collect()) == [("a", 3), ("b", 1)]


def test_wrong_output_type_fails_at_runtime_not_at_graph_build(env):
    ds = env.from_collection([1, 2, 3], type_info=Types.INT()).map(lambda x: "s" + str(x), output_type=Types.INT())
    with pytest.raises(Py4JJavaError, match="Job execution failed"):   # Python worker 의 TypeError 가 잡 실패로 올라온다
        list(ds.execute_and_collect())


def test_declared_type_decides_python_object_shape(env):
    named = Types.ROW_NAMED(["id", "name"], [Types.INT(), Types.STRING()])
    rows = env.from_collection([Row(id=1, name="a"), Row(id=2, name="b")], type_info=named)
    assert str(rows.get_type()) == "RowTypeInfo(id: Integer, name: String)"
    assert sorted(rows.map(lambda r: r["name"] + str(r.id), output_type=Types.STRING()).execute_and_collect()) == ["a1", "b2"]

    out = list(rows.map(lambda r: Row(r.id * 10, r.name.upper()), output_type=Types.ROW([Types.INT(), Types.STRING()])).execute_and_collect())
    assert sorted(out, key=lambda r: r[0]) == [Row(f0=10, f1="A"), Row(f0=20, f1="B")]   # 이름 없는 ROW 는 f0, f1

    as_row = list(env.from_collection([(1, "a")], type_info=Types.ROW([Types.INT(), Types.STRING()])).execute_and_collect())
    as_tuple = list(env.from_collection([Row(1, "a")], type_info=Types.TUPLE([Types.INT(), Types.STRING()])).execute_and_collect())
    assert type(as_row[0]).__name__ == "Row" and type(as_tuple[0]).__name__ == "tuple"   # 넣은 객체가 아니라 선언한 타입이 결정


class Words(FlatMapFunction):
    def flat_map(self, s):
        for w in s.split(" "):
            yield w.upper()


def test_flat_map_accepts_list_generator_or_class(env):
    src = env.from_collection(["a b", "c"], type_info=Types.STRING())
    assert sorted(src.flat_map(lambda s: s.split(" "), output_type=Types.STRING()).execute_and_collect()) == ["a", "b", "c"]

    def gen(s):
        yield from s.split(" ")

    assert sorted(src.flat_map(gen, output_type=Types.STRING()).execute_and_collect()) == ["a", "b", "c"]
    assert sorted(src.flat_map(Words(), output_type=Types.STRING()).execute_and_collect()) == ["A", "B", "C"]
    assert sorted(env.from_collection([0, 1, 2, 3], type_info=Types.INT()).filter(lambda x: x % 2).execute_and_collect()) == [1, 3]


class TagKeyed(KeyedProcessFunction):
    def open(self, ctx):
        self.idx = ctx.get_index_of_this_subtask()

    def process_element(self, value, ctx):
        yield (self.idx, ctx.get_current_key(), value[1])


def test_key_by_sends_a_key_to_exactly_one_subtask_and_keeps_its_order(env):
    data = [("a", i) for i in range(5)] + [("b", i) for i in range(5)] + [("c", i) for i in range(3)]
    out = list(env.from_collection(data, type_info=Types.TUPLE([Types.STRING(), Types.INT()]))
               .key_by(lambda t: t[0])
               .process(TagKeyed(), output_type=Types.TUPLE([Types.INT(), Types.STRING(), Types.INT()]))
               .execute_and_collect())
    subtasks_of = {k: {s for s, kk, _ in out if kk == k} for k in "abc"}
    assert all(len(v) == 1 for v in subtasks_of.values())              # 같은 키는 항상 같은 subtask
    assert [v for _, k, v in out if k == "a"] == [0, 1, 2, 3, 4]         # 키 안에서 순서 유지

    batch = new_env(RuntimeExecutionMode.BATCH)
    tt = Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT()])
    ds = batch.from_collection([("x", "p", 1), ("x", "q", 2), ("x", "p", 3), ("y", "p", 4)], type_info=tt)
    out = ds.key_by(lambda t: (t[0], t[1]), key_type=Types.TUPLE([Types.STRING(), Types.STRING()])) \
            .reduce(lambda a, b: (a[0], a[1], a[2] + b[2])).execute_and_collect()
    assert sorted(out) == [("x", "p", 4), ("x", "q", 2), ("y", "p", 4)]   # 복합 키


class IntOrStr(CoMapFunction):
    def map1(self, v):
        return "int:%d" % v

    def map2(self, v):
        return "str:" + v


def test_union_needs_same_type_but_connect_does_not(env):
    a = env.from_collection([1, 2], type_info=Types.INT())
    b = env.from_collection([3], type_info=Types.INT())
    s = env.from_collection(["s"], type_info=Types.STRING())
    assert sorted(a.union(b).execute_and_collect()) == [1, 2, 3]
    with pytest.raises(Py4JJavaError, match="Cannot union streams of different types: Integer and String"):
        a.union(s)
    assert sorted(a.connect(s).map(IntOrStr(), output_type=Types.STRING()).execute_and_collect()) == ["int:1", "int:2", "str:s"]


ODD = OutputTag("odd", Types.INT())


class SplitOdd(ProcessFunction):
    def process_element(self, v, ctx):
        if v % 2:
            yield ODD, v          # (tag, value) 를 내보내면 side output
        else:
            yield v


def test_side_output_must_be_registered_before_execution(env):
    main = env.from_collection(list(range(6)), type_info=Types.INT()).process(SplitOdd(), output_type=Types.INT())
    with pytest.raises(Py4JJavaError, match="Job execution failed"):   # get_side_output 전에 실행하면 (tag, v) 가 일반 출력으로 취급돼 타입 에러
        list(main.execute_and_collect())

    main = new_env().from_collection(list(range(6)), type_info=Types.INT()).process(SplitOdd(), output_type=Types.INT())
    side = main.get_side_output(ODD)                                   # 실행 전에 태그를 등록해야 한다
    assert sorted(main.execute_and_collect()) == [0, 2, 4]
    assert sorted(side.execute_and_collect()) == [1, 3, 5]
