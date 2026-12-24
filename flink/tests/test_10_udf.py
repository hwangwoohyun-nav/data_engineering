"""notes/10-udf.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import os
import subprocess
import sys
import threading
from pathlib import Path

import pandas as pd
import pytest
from py4j.protocol import Py4JJavaError
from pyflink.common import Configuration, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.java_gateway import get_gateway
from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col
from pyflink.table.udf import AggregateFunction, ScalarFunction, udaf, udf, udtf
from pyflink.util.exceptions import TableException

ROWS = [(1, "a b"), (2, "c"), (3, None)]
ROW_TYPE = DataTypes.ROW([DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("s", DataTypes.STRING())])


def batch_tenv():
    tenv = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    tenv.get_config().set("parallelism.default", "2")
    tenv.create_temporary_view("t", tenv.from_elements(ROWS, ROW_TYPE))
    tenv.create_temporary_view("g", tenv.from_elements([("x", 1), ("x", 3), ("y", 10)], ["k", "v"]))
    return tenv


def rows(table):
    return [tuple(r) for r in table.execute().collect()]


@udf(result_type=DataTypes.INT())
def double(x):
    return x * 2


class Pid(ScalarFunction):
    def eval(self, x):
        return os.getpid()


pid_udf = udf(Pid(), result_type=DataTypes.BIGINT())


def test_scalar_udf_decorator_lambda_class_and_sql():
    tenv = batch_tenv()
    t = tenv.from_path("t")
    assert rows(t.select(col("id"), double(col("id")))) == [(1, 2), (2, 4), (3, 6)]
    upper = udf(lambda s: s.upper() if s is not None else None, result_type=DataTypes.STRING())
    assert rows(t.select(upper(col("s")))) == [("A B",), ("C",), (None,)]          # None 은 직접 다룬다
    tenv.create_temporary_function("dbl", double)
    assert rows(tenv.sql_query("SELECT id, dbl(id) FROM t")) == [(1, 2), (2, 4), (3, 6)]

    bad = udf(lambda x: "not an int", result_type=DataTypes.INT())
    with pytest.raises(Py4JJavaError, match="Job execution failed"):                 # 타입 불일치는 실행 때 (02장과 같다)
        rows(t.select(bad(col("id"))))


@udf(result_type=DataTypes.STRING(), func_type="pandas")
def batch_info(x: pd.Series) -> pd.Series:
    return pd.Series([f"{type(x).__name__}:{len(x)}"] * len(x))


def test_pandas_udf_receives_a_whole_batch_as_series():
    t = batch_tenv().from_path("t")
    pdouble = udf(lambda x: x * 2, result_type=DataTypes.INT(), func_type="pandas")
    assert rows(t.select(col("id"), pdouble(col("id")))) == [(1, 2), (2, 4), (3, 6)]
    assert rows(t.select(batch_info(col("id")))) == [("Series:3",)] * 3           # 행마다가 아니라 배치(Series) 한 번


@udtf(result_types=[DataTypes.STRING(), DataTypes.INT()])
def words(s):
    if s is None:
        return
    for w in s.split(" "):
        yield w, len(w)


def test_table_function_explodes_rows():
    tenv = batch_tenv()
    t = tenv.from_path("t")
    assert rows(t.join_lateral(words(col("s")).alias("w", "n")).select(col("id"), col("w"), col("n"))) == [(1, "a", 1), (1, "b", 1), (2, "c", 1)]
    assert rows(t.left_outer_join_lateral(words(col("s")).alias("w", "n")).select(col("id"), col("w"))) == [(1, "a"), (1, "b"), (2, "c"), (3, None)]
    tenv.create_temporary_function("my_words", words)
    assert rows(tenv.sql_query("SELECT id, w FROM t, LATERAL TABLE(my_words(s)) AS T(w, n)")) == [(1, "a"), (1, "b"), (2, "c")]
    tenv.create_temporary_function("split", words)
    with pytest.raises(Py4JJavaError, match="Function 'split' cannot be used as a table function"):   # 내장 SPLIT 과 이름 충돌
        rows(tenv.sql_query("SELECT id, w FROM t, LATERAL TABLE(split(s)) AS T(w, n)"))


class Mean(AggregateFunction):
    def create_accumulator(self):
        return [0, 0]

    def accumulate(self, acc, v):
        if v is not None:
            acc[0] += v
            acc[1] += 1

    def get_value(self, acc):
        return acc[0] / acc[1] if acc[1] else None

    def get_result_type(self):
        return DataTypes.DOUBLE()

    def get_accumulator_type(self):
        return DataTypes.ARRAY(DataTypes.BIGINT())


general_mean = udaf(Mean())


def streaming_tenv(parallelism):
    ts = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    ts.get_config().set("parallelism.default", parallelism)           # 기본은 CPU 코어 수 — 아래 테스트 참고
    ts.create_temporary_view("g", ts.from_elements([("x", 1), ("x", 3), ("y", 10)], ["k", "v"]))
    ts.create_temporary_function("my_mean", general_mean)
    return ts


HIGH_PARALLELISM_SCRIPT = """
import sys
sys.path.insert(0, %r)
from test_10_udf import streaming_tenv
ts = streaming_tenv("48")
list(ts.sql_query("SELECT k, my_mean(v) FROM g GROUP BY k").execute().collect())
"""


def test_high_default_parallelism_exhausts_minicluster_network_buffers():
    # 48코어 머신의 기본 병렬도. 같은 JVM 에서 앞 MiniCluster 뒤에 돌리면 멈추므로 새 프로세스에서 돌린다.
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYFLINK_")}     # 부모의 loopback 서버 주소를 물려주지 않는다
    proc = subprocess.run([sys.executable, "-c", HIGH_PARALLELISM_SCRIPT % str(Path(__file__).parent)],
                          capture_output=True, text=True, timeout=180, env=env)
    causes = [l.strip() for l in proc.stderr.splitlines() if "Caused by" in l]
    assert proc.returncode != 0
    assert any("Insufficient number of network buffers" in c for c in causes), proc.stderr[-1500:]          # 셔플 49개 채널 > MiniCluster 기본 버퍼


pandas_mean = udaf(lambda v: float(v.mean()), result_type=DataTypes.FLOAT(), func_type="pandas")


def test_general_udaf_is_streaming_only_and_pandas_udaf_is_batch_only():
    tb = batch_tenv()
    assert sorted(rows(tb.from_path("g").group_by(col("k")).select(col("k"), pandas_mean(col("v"))))) == [("x", 2.0), ("y", 10.0)]
    with pytest.raises(TableException, match="non-Pandas UDAFs are not supported in batch mode"):
        rows(tb.from_path("g").group_by(col("k")).select(col("k"), general_mean(col("v"))))

    ts = streaming_tenv("2")
    out = list(ts.sql_query("SELECT k, my_mean(v) FROM g GROUP BY k").execute().collect())
    assert sorted((r.get_row_kind().name, tuple(r)) for r in out) == [("INSERT", ("x", 2.0)), ("INSERT", ("y", 10.0))]
    with pytest.raises(TableException, match="Pandas UDAFs are not supported in streaming mode"):
        rows(ts.from_path("g").group_by(col("k")).select(col("k"), pandas_mean(col("v"))))


def test_local_process_mode_is_loopback_and_thread_mode_runs_in_the_jvm():
    jvm_pid = int(get_gateway().jvm.java.lang.ProcessHandle.current().pid())
    assert jvm_pid != os.getpid()

    def pids(mode):
        tenv = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
        tenv.get_config().set("python.execution-mode", mode)
        if mode == "thread":
            tenv.add_python_file(__file__)              # JVM 내장 인터프리터는 tests/ 를 모른다: 이 모듈을 못 찾는다
        return {r[0] for r in tenv.from_elements([(1,), (2,)], ["id"]).select(pid_udf(col("id"))).execute().collect()}

    assert pids("process") == {os.getpid()}      # 로컬 실행: loopback — UDF 가 드라이버 Python 프로세스(스레드)에서 돈다
    assert pids("thread") == {jvm_pid}           # thread 모드: JVM 안에 내장된 Python 인터프리터(pemja)


CALLS = []


def record(x):
    CALLS.append((os.getpid(), threading.current_thread().name))
    return x


def test_loopback_shares_module_globals_with_the_driver():
    conf = Configuration()
    conf.set_string("python.execution-mode", "process")
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(2)
    CALLS.clear()
    assert sorted(env.from_collection([1, 2, 3, 4], type_info=Types.INT()).map(record, output_type=Types.INT()).execute_and_collect()) == [1, 2, 3, 4]
    assert len(CALLS) == 4                                                 # 전역 리스트가 갱신됐다: 같은 프로세스
    assert {p for p, _ in CALLS} == {os.getpid()}
    assert len({t for _, t in CALLS}) == 2                                  # subtask 2개 = 스레드 2개
    assert all(t != threading.current_thread().name for _, t in CALLS)     # 드라이버 메인 스레드는 아니다
    assert "python.loopback-server.address" in env._j_stream_execution_environment.getConfiguration().toMap()
