"""notes/01-execution.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json

import pytest
from py4j.protocol import Py4JJavaError
from pyflink.common import Types
from pyflink.datastream import MapFunction, RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.common import Configuration

from conftest import new_env


def plan_nodes(env: StreamExecutionEnvironment):
    """get_execution_plan() 의 StreamGraph JSON 을 (type, parallelism, [ship_strategy]) 로 요약."""
    nodes = json.loads(env.get_execution_plan())["nodes"]
    return [(n["type"], n["parallelism"], [p["ship_strategy"] for p in n.get("predecessors", [])]) for n in nodes]


def job_vertices(env: StreamExecutionEnvironment):
    """JobGraph 의 vertex 이름 목록. 체이닝된 연산자는 'A -> B' 한 vertex 가 된다."""
    jg = env._generate_stream_graph(False).getJobGraph()
    return sorted(v.getName() for v in jg.getVerticesAsArray())


def test_graph_is_lazy_and_plan_shows_source_parallelism_one(batch_env):
    ds = batch_env.from_collection([1, 2, 3, 4], type_info=Types.INT()).map(lambda x: x * 2, output_type=Types.INT())
    nodes = plan_nodes(batch_env)
    assert nodes == [("Source: Collection Source", 1, []), ("Map", 2, ["REBALANCE"])]   # 아직 실행 전, 계획만 있다
    assert sorted(ds.execute_and_collect()) == [2, 4, 6, 8]


def test_execute_clears_graph_but_execute_and_collect_does_not(batch_env):
    ds = batch_env.from_collection([1, 2], type_info=Types.INT())
    assert list(ds.execute_and_collect()) == [1, 2]
    assert list(ds.execute_and_collect()) == [1, 2]       # 같은 DataStream 으로 다시 실행 가능

    ds.print()
    batch_env.execute("first")
    with pytest.raises(Py4JJavaError, match="No operators defined in streaming topology"):
        batch_env.execute("second")                        # execute() 는 transformation 목록을 비운다


def test_streaming_reduce_emits_every_update_but_batch_emits_final_only():
    data = [("a", 1), ("a", 2), ("b", 5), ("a", 3)]
    tt = Types.TUPLE([Types.STRING(), Types.INT()])

    def pipeline(env):
        return env.from_collection(data, type_info=tt).key_by(lambda t: t[0]).reduce(lambda a, b: (a[0], a[1] + b[1]))

    streaming = list(pipeline(new_env(RuntimeExecutionMode.STREAMING)).execute_and_collect())
    batch = list(pipeline(new_env(RuntimeExecutionMode.BATCH)).execute_and_collect())
    assert streaming == [("a", 1), ("a", 3), ("b", 5), ("a", 6)]   # 이벤트마다 누적값을 내보낸다
    assert sorted(batch) == [("a", 6), ("b", 5)]                   # 키별 최종값만


def test_bounded_source_finishes_in_streaming_mode_too(env):
    assert sorted(env.from_collection([1, 2, 3], type_info=Types.INT()).execute_and_collect()) == [1, 2, 3]
    assert env.from_collection(list(range(10)), type_info=Types.INT()).execute_and_collect(limit=3) == [0, 1, 2]


class TagSubtask(MapFunction):
    def open(self, ctx):
        self.idx = ctx.get_index_of_this_subtask()

    def map(self, x):
        return (self.idx, x)


def test_rebalance_round_robins_and_each_subtask_keeps_order(env):
    out = list(env.from_collection(list(range(10)), type_info=Types.INT())
               .map(TagSubtask(), output_type=Types.TUPLE([Types.INT(), Types.INT()]))
               .execute_and_collect())
    by_subtask = {i: [x for s, x in out if s == i] for i in range(2)}
    assert sorted(by_subtask) == [0, 1]
    assert sorted(len(v) for v in by_subtask.values()) == [5, 5]     # 병렬도 1 소스 → 2 개 subtask 로 round-robin
    for xs in by_subtask.values():
        assert xs == sorted(xs)                                      # 한 subtask 안에서는 입력 순서 유지
    assert [x for _, x in out] != list(range(10))                    # 전체 순서는 보장되지 않는다

    ordered = list(new_env().from_collection(list(range(10)), type_info=Types.INT())
                   .map(lambda x: x, output_type=Types.INT()).set_parallelism(1).execute_and_collect())
    assert ordered == list(range(10))                                # 병렬도 1 이면 순서 유지


def test_python_operators_chain_into_one_vertex_and_how_to_break_it():
    def source(env):
        return env.from_collection([1, 2, 3], type_info=Types.INT())

    env = new_env()
    source(env).map(lambda x: x + 1, output_type=Types.INT()).filter(lambda x: x > 1).map(lambda x: x, output_type=Types.INT()).print()
    assert job_vertices(env) == ["Map, Filter, Map -> Sink: Print to Std. Out", "Source: Collection Source"]
    assert plan_nodes(env) == [("Source: Collection Source", 1, []), ("Map, Filter, Map", 2, ["REBALANCE"]),
                               ("Sink: Print to Std. Out", 2, ["FORWARD"])]

    env = new_env()
    source(env).map(lambda x: x + 1, output_type=Types.INT()).disable_chaining().filter(lambda x: x > 1).print()
    assert job_vertices(env) == ["Filter -> Sink: Print to Std. Out", "Map", "Source: Collection Source"]

    env = new_env()
    source(env).map(lambda x: x + 1, output_type=Types.INT()).set_parallelism(1).filter(lambda x: x > 1).print()
    assert job_vertices(env) == ["Filter -> Sink: Print to Std. Out", "Source: Collection Source -> Map"]
    assert plan_nodes(env)[1:3] == [("Map", 1, ["FORWARD"]), ("Filter", 2, ["REBALANCE"])]   # 병렬도가 바뀌면 체인이 끊긴다

    env = new_env()
    source(env).map(lambda x: x + 1, output_type=Types.INT()).key_by(lambda x: x % 2).map(lambda x: x, output_type=Types.INT()).print()
    strategies = {t: s for t, _, s in plan_nodes(env)}
    assert strategies["Map"] == ["HASH"]                                   # key_by 뒤 연산자는 HASH 셔플로 받는다
    assert strategies["Map, _stream_key_by_map_operator"] == ["REBALANCE"]   # key 추출 map 은 앞 Map 과 체이닝

    env = new_env()
    env.disable_operator_chaining()
    source(env).map(lambda x: x + 1, output_type=Types.INT()).filter(lambda x: x > 1).print()
    assert job_vertices(env) == ["Map, Filter", "Sink: Print to Std. Out", "Source: Collection Source"]


def test_parallelism_per_operator_and_defaults(env):
    src = env.from_collection([1, 2, 3], type_info=Types.INT())
    m = src.map(lambda x: x, output_type=Types.INT())
    m1 = m.map(lambda x: x, output_type=Types.INT()).set_parallelism(1)
    assert env.get_parallelism() == 2
    assert src._j_data_stream.getParallelism() == 1          # from_collection 은 비병렬 소스
    assert m._j_data_stream.getParallelism() == 2            # 기본은 env 병렬도
    assert m1._j_data_stream.getParallelism() == 1
    assert env.get_max_parallelism() == -1                   # 미설정 (07장 key group 과 관련)
    assert m.name("my-map").get_name() == "my-map"


def test_execute_returns_result_and_minicluster_dies_with_the_job(batch_env):
    batch_env.from_collection([1, 2, 3], type_info=Types.INT()).print()
    result = batch_env.execute("named-job")
    assert result.get_job_id() is not None
    assert result.get_net_runtime() >= 0

    env = new_env(RuntimeExecutionMode.BATCH)
    env.from_collection([1, 2, 3], type_info=Types.INT()).print()
    client = env.execute_async("async-job")
    assert client.get_job_status().result().name in ("CREATED", "RUNNING", "FINISHED")
    client.get_job_execution_result().result()
    with pytest.raises(Py4JJavaError, match="MiniCluster is not yet running or has already been shut down"):
        client.get_job_status().result()                     # 잡이 끝나면 MiniCluster 도 내려간다
