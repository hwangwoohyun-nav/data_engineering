"""notes/11-testing.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json
import socket
import time
import urllib.request

from py4j.protocol import Py4JJavaError

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import MapFunction, ProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.table import EnvironmentSettings, ExplainDetail, TableEnvironment

from conftest import new_env


def test_explain_shows_three_sections_and_details_are_opt_in():
    tenv = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    tenv.create_temporary_view("t", tenv.from_elements([(1, "a"), (2, "b")], ["id", "s"]))
    q = tenv.sql_query("SELECT s, COUNT(*) AS c FROM t GROUP BY s")
    plain = q.explain()
    assert [l for l in plain.splitlines() if l.startswith("==")] == \
        ["== Abstract Syntax Tree ==", "== Optimized Physical Plan ==", "== Optimized Execution Plan =="]
    assert "changelogMode" not in plain and "cumulative cost" not in plain
    detailed = q.explain(ExplainDetail.CHANGELOG_MODE, ExplainDetail.ESTIMATED_COST)
    assert "GroupAggregate" in detailed and "changelogMode=[I,UA]" in detailed       # 집계는 I + UA(update after) 를 낸다
    assert "cumulative cost" in detailed
    assert "nodes" in q.explain(ExplainDetail.JSON_EXECUTION_PLAN).split("== Physical Execution Plan ==")[-1]
    assert tenv.explain_sql("SELECT * FROM t WHERE id > 1").startswith("== Abstract Syntax Tree ==")


def test_datastream_execution_plan_is_json_with_chained_nodes():
    env = new_env()
    env.set_parallelism(1)
    env.from_collection([1, 2]).map(lambda x: x).map(lambda x: x + 1).print()
    nodes = json.loads(env.get_execution_plan())["nodes"]
    assert [n["type"] for n in nodes] == ["Source: Collection Source", "Map, Map, Map", "Sink: Print to Std. Out"]  # Python map 2개 + print 용 변환 Map 1개가 한 노드로 체인


class Tokens(ProcessFunction):
    def process_element(self, value, ctx):
        for w in value.split():
            yield (w, 1)


class Doubler(MapFunction):
    def map(self, v):
        return v * 2


def test_stateless_functions_are_unit_testable_without_a_cluster():
    assert list(Tokens().process_element("a b", None)) == [("a", 1), ("b", 1)]   # 제너레이터: list 로 받는다
    assert Doubler().map(21) == 42


def test_deterministic_patterns_order_sort_and_limit():
    env = new_env()
    env.set_parallelism(1)
    assert list(env.from_collection([3, 1, 2]).map(lambda x: x * 10).execute_and_collect()) == [30, 10, 20]   # 병렬도 1: 입력 순서 유지

    env = new_env()                                                                   # 병렬도 2: 키마다 subtask 가 달라 순서를 믿지 못한다
    out = env.from_collection([(k, i) for i in range(3) for k in ("a", "b")]).key_by(lambda r: r[0]) \
             .map(lambda r: (r[0], r[1] * 2)).execute_and_collect()
    assert sorted(out) == [("a", 0), ("a", 2), ("a", 4), ("b", 0), ("b", 2), ("b", 4)]

    env = new_env()                                                                   # 무한 소스: limit 으로 끊고 잡을 취소한다
    src = env.from_source(NumberSequenceSource(1, 10 ** 9), WatermarkStrategy.no_watermarks(), "seq")
    assert len(src.execute_and_collect(limit=5)) == 5


class Counting(MapFunction):
    def open(self, ctx: RuntimeContext):
        self.counter = ctx.get_metrics_group().counter("my_counter")
        self.tag = ctx.get_job_parameter("debug.tag", "none")
        self.subtask = ctx.get_index_of_this_subtask()

    def map(self, v):
        self.counter.inc()
        time.sleep(0.02)
        if v == 1:
            print("PRINT from map", self.tag, flush=True)
        return v


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def test_rest_api_exposes_running_job_metrics_and_stdout_reaches_the_driver(capsys):
    port = free_port()
    env = new_env(**{"rest.port": str(port), "python.fn-execution.bundle.size": "1", "python.fn-execution.bundle.time": "1"})
    env.get_config().set_global_job_parameters({"debug.tag": "T1"})
    env.from_source(NumberSequenceSource(1, 10 ** 9), WatermarkStrategy.no_watermarks(), "seq") \
       .map(Counting(), output_type=Types.LONG()).name("counting").print()
    client = env.execute_async("rest-demo")
    try:
        time.sleep(6)
        base = f"http://127.0.0.1:{port}"

        def get(path):
            return json.loads(urllib.request.urlopen(base + path).read())

        jid = client.get_job_id()
        assert [(j["name"], j["state"]) for j in get("/jobs/overview")["jobs"]] == [("rest-demo", "RUNNING")]
        job = get(f"/jobs/{jid}")
        assert [(v["parallelism"], v["status"]) for v in job["vertices"]] == [(2, "RUNNING")]   # 전부 한 vertex 로 체인
        vid = job["vertices"][0]["id"]
        for _ in range(40):                                                                     # 메트릭은 fetcher 주기(10s) 뒤에야 REST 에 보인다
            ids = {m["id"] for m in get(f"/jobs/{jid}/vertices/{vid}/metrics")}
            if "0.counting.my_counter" in ids:
                break
            time.sleep(0.5)
        assert {"0.counting.my_counter", "1.counting.my_counter"} <= ids                        # <subtask>.<operator>.<metric>
        values = get(f"/jobs/{jid}/vertices/{vid}/metrics?get=0.counting.my_counter,1.counting.my_counter")
        assert all(int(m["value"]) > 0 for m in values)
        assert get(f"/jobs/{jid}/config")["execution-config"]["user-config"] == {"debug.tag": "T1"}
    finally:
        client.cancel().result()
    final = None
    for _ in range(60):                                                                         # 취소가 끝나면 MiniCluster 도 내려간다 (01장)
        try:
            final = client.get_job_status().result().name
        except Py4JJavaError as ex:
            assert "MiniCluster is not yet running or has already been shut down" in str(ex)
            final = "GONE"
        if final in ("CANCELED", "GONE"):
            break
        time.sleep(0.5)
    assert final in ("CANCELED", "GONE")
    assert "PRINT from map T1" in capsys.readouterr().out                                       # loopback: 드라이버 stdout 에 찍힌다
