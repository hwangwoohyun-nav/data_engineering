"""notes/00-setup.md 의 증거. PyFlink 가 이 환경(Python 3.12, Java 17)에서 실제로 도는지 확인한다."""
import sys

import pyflink
from pyflink.java_gateway import get_gateway


def test_pyflink_version_is_pinned():
    assert pyflink.__version__ == "2.4.0"
    assert sys.version_info[:2] == (3, 12)


def test_jvm_is_java_17():
    jvm = get_gateway().jvm
    assert jvm.System.getProperty("java.version").startswith("17.")


def test_datastream_runs_on_local_minicluster(batch_env):
    ds = batch_env.from_collection([1, 2, 3, 4]).map(lambda x: x * 2)
    assert sorted(ds.execute_and_collect()) == [2, 4, 6, 8]


def test_table_sql_runs_on_local_minicluster(tenv_batch):
    rows = list(tenv_batch.sql_query("SELECT SUM(v) AS s FROM (VALUES (1), (2), (3)) AS t(v)").execute().collect())
    assert [r[0] for r in rows] == [6]


def test_parallelism_from_fixture(env, tenv_stream):
    assert env.get_parallelism() == 2
    assert tenv_stream.get_config().get("parallelism.default", None) == "2"
