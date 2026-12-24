"""notes/07-checkpoint.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상.

소스는 FLIP-27 NumberSequenceSource 를 쓴다. from_collection(레거시 소스)과 datagen 테이블 소스는
로컬 MiniCluster 에서 주기 체크포인트가 완료되지 않아 복구 실험에 쓸 수 없었다 (노트의 함정 참고).
"""
import glob
import os
import time

import pytest
from py4j.protocol import Py4JError, Py4JJavaError
from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import KeyedProcessFunction, MapFunction, StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointRetention
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.java_gateway import get_gateway

TT = Types.TUPLE([Types.STRING(), Types.INT()])
FIXED_DELAY = {"restart-strategy.type": "fixed-delay", "restart-strategy.fixed-delay.attempts": "3",
               "restart-strategy.fixed-delay.delay": "100 ms"}


def ckpt_env(ckpt_dir, extra=None) -> StreamExecutionEnvironment:
    conf = Configuration()
    conf.set_string("python.fn-execution.bundle.size", "1")
    conf.set_string("python.fn-execution.bundle.time", "1")
    conf.set_string("execution.checkpointing.storage", "filesystem")
    conf.set_string("execution.checkpointing.dir", f"file://{ckpt_dir}")
    for k, v in (extra or {}).items():
        conf.set_string(k, v)
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(1)
    return env


def seq(env, n):
    return env.from_source(NumberSequenceSource(1, n), WatermarkStrategy.no_watermarks(), "seq") \
              .map(lambda x: ("a", int(x)), output_type=TT)


class Count(KeyedProcessFunction):
    def open(self, ctx):
        self.cnt = ctx.get_state(ValueStateDescriptor("cnt", Types.INT()))

    def process_element(self, v, ctx):
        c = (self.cnt.value() or 0) + 1
        self.cnt.update(c)
        yield (v[0], v[1], c)          # (key, 원소 id, 지금까지 센 개수)


class FailOnce(MapFunction):
    """marker 파일이 없으면 at 번째 원소에서 예외를 내고 marker 를 만든다. 재시작 뒤에는 통과한다."""

    def __init__(self, marker, at):
        self.marker, self.at = marker, at

    def map(self, v):
        time.sleep(0.05)
        if v[1] == self.at and not os.path.exists(self.marker):
            open(self.marker, "w").close()
            raise RuntimeError("boom at %d" % v[1])
        return v


class ToFile(MapFunction):
    """싱크 대용. (id, count) 를 한 줄씩 append 한다 — 재시작하면 중복이 남는 at-least-once 부수효과."""

    def __init__(self, path):
        self.path = path

    def map(self, v):
        with open(self.path, "a") as f:
            f.write("%d,%d\n" % (v[1], v[2]))
        return v


def lines(path):
    return [tuple(int(x) for x in l.split(",")) for l in open(path).read().split()]


def rollback_index(ls):
    """id 가 다시 작아지는 지점 (재시작으로 되감긴 곳). 없으면 None."""
    idx = [i for i in range(1, len(ls)) if ls[i][0] <= ls[i - 1][0]]
    return idx[0] if idx else None


def test_checkpoint_config_defaults_and_enable(tmp_path):
    env = ckpt_env(tmp_path)
    cc = env.get_checkpoint_config()
    assert (cc.is_checkpointing_enabled(), cc.get_checkpoint_interval()) == (False, -1)
    env.enable_checkpointing(100)
    assert cc.is_checkpointing_enabled() and cc.get_checkpointing_mode().name == "EXACTLY_ONCE"
    assert (cc.get_checkpoint_interval(), cc.get_max_concurrent_checkpoints(), cc.get_checkpoint_timeout()) == (100, 1, 600000)
    assert cc.get_tolerable_checkpoint_failure_number() == 0
    assert cc.get_externalized_checkpoint_retention() == ExternalizedCheckpointRetention.NO_EXTERNALIZED_CHECKPOINTS


def test_failure_without_checkpointing_and_without_restart_strategy_kills_the_job(tmp_path):
    env = ckpt_env(tmp_path)
    ds = seq(env, 60).map(FailOnce(str(tmp_path / "m"), 30), output_type=TT).key_by(lambda t: t[0]).process(Count())
    with pytest.raises(Py4JJavaError, match="Recovery is suppressed by NoRestartBackoffTimeStrategy"):
        list(ds.execute_and_collect())


def test_restart_without_checkpoint_recomputes_from_scratch(tmp_path):
    env = ckpt_env(tmp_path, FIXED_DELAY)
    out = tmp_path / "out.txt"
    seq(env, 60).map(FailOnce(str(tmp_path / "m"), 30), output_type=TT).key_by(lambda t: t[0]).process(Count()).map(ToFile(str(out)))
    env.execute()
    ls = lines(out)
    i = rollback_index(ls)
    assert ls[i - 1] == (29, 29) and ls[i] == (1, 1)     # 소스도 상태도 처음부터
    assert ls[-1] == (60, 60) and len(ls) == 60 + 29     # 29 줄이 중복으로 남는다

    env = ckpt_env(tmp_path, FIXED_DELAY)
    ds = seq(env, 60).map(FailOnce(str(tmp_path / "m2"), 30), output_type=TT).key_by(lambda t: t[0]).process(Count())
    with pytest.raises(Py4JJavaError, match="Job restarted"):   # collect 싱크는 체크포인트 없는 재시작을 못 따라간다
        list(ds.execute_and_collect())


def test_checkpoint_restores_state_and_source_offset(tmp_path):
    env = ckpt_env(tmp_path / "ckpt")                     # 재시작 전략을 따로 주지 않는다
    env.enable_checkpointing(100)
    out = tmp_path / "out.txt"
    seq(env, 60).map(FailOnce(str(tmp_path / "m"), 30), output_type=TT).key_by(lambda t: t[0]).process(Count()).uid("count").map(ToFile(str(out)))
    env.execute()
    ls = lines(out)
    assert ls[-1] == (60, 60)                              # 상태는 정확히 한 번: 마지막 원소의 count 가 60
    i = rollback_index(ls)
    if i is not None:                                      # 체크포인트 이후 ~ 장애 사이의 원소만 다시 쓰인다
        assert ls[i][0] >= 2 and ls[i][0] == ls[i][1]
        assert len(ls) - 60 <= 5
    assert all(id_ == cnt for id_, cnt in ls)              # 중복 줄이 있어도 count 는 늘 id 와 같다

    env = ckpt_env(tmp_path / "ckpt2")
    env.enable_checkpointing(100)
    ds = seq(env, 60).map(FailOnce(str(tmp_path / "m2"), 30), output_type=TT).key_by(lambda t: t[0]).process(Count())
    out = list(ds.execute_and_collect())                   # 체크포인트가 있으면 collect 싱크도 재시작을 넘긴다
    assert len(out) == 60 and out[-1] == ("a", 60, 60)
    assert [o for o in out if o[1] in (29, 30, 31)] == [("a", 29, 29), ("a", 30, 30), ("a", 31, 31)]


class Slow(MapFunction):
    def map(self, v):
        time.sleep(0.05)
        return v


def unbounded_counter(env, out_path, uid=None):
    counted = seq(env, 10 ** 9).map(Slow(), output_type=TT).key_by(lambda t: t[0]).process(Count())
    if uid:
        counted = counted.uid(uid)
    counted.map(ToFile(out_path))


def test_retained_checkpoint_layout_after_cancel(tmp_path):
    env = ckpt_env(tmp_path / "ckpt", {"execution.checkpointing.interval": "100 ms"})
    env.get_checkpoint_config().set_externalized_checkpoint_retention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION)
    unbounded_counter(env, str(tmp_path / "out.txt"))
    client = env.execute_async()
    time.sleep(2)
    client.cancel().result()
    job_dirs = os.listdir(tmp_path / "ckpt")
    assert len(job_dirs) == 1                                                   # <dir>/<job id>/
    assert {"shared", "taskowned"} <= set(os.listdir(tmp_path / "ckpt" / job_dirs[0]))
    retained = glob.glob(str(tmp_path / "ckpt" / "*" / "chk-*" / "_metadata"))
    assert len(retained) == 1 and int(retained[0].split("/chk-")[1].split("/")[0]) >= 5   # 마지막 완료 체크포인트 하나만


def test_stop_with_savepoint_and_restore(tmp_path):
    env = ckpt_env(tmp_path / "ckpt", {"execution.checkpointing.interval": "100 ms"})
    unbounded_counter(env, str(tmp_path / "before.txt"), uid="count")
    client = env.execute_async("before")
    time.sleep(2.5)
    with pytest.raises(Py4JError, match="stopWithSavepoint"):          # PyFlink 2.4 래퍼는 Java 시그니처와 안 맞는다
        client.stop_with_savepoint(False, f"file://{tmp_path}/sp").result()
    fmt = get_gateway().jvm.org.apache.flink.core.execution.SavepointFormatType.CANONICAL
    path = client._j_job_client.stopWithSavepoint(False, f"file://{tmp_path}/sp", fmt).get()
    assert path.startswith("file:") and os.path.exists(os.path.join(path[len("file:"):], "_metadata"))
    assert client.get_job_status().result().name == "FINISHED"
    last_id, last_cnt = lines(tmp_path / "before.txt")[-1]
    assert last_id == last_cnt >= 20

    env = ckpt_env(tmp_path / "ckpt2", {"execution.state-recovery.path": path})
    unbounded_counter(env, str(tmp_path / "after.txt"), uid="count")
    client = env.execute_async("after")
    time.sleep(3)
    client.cancel().result()
    first = lines(tmp_path / "after.txt")[0]
    assert first == (last_id + 1, last_cnt + 1)            # 소스 오프셋과 카운터 상태가 이어진다

    env = ckpt_env(tmp_path / "ckpt3", {"execution.state-recovery.path": path})
    unbounded_counter(env, str(tmp_path / "nouid.txt"))    # uid 가 다르면 상태를 매핑할 수 없다
    with pytest.raises(Py4JJavaError, match="Could not start the JobMaster"):
        env.execute_async("nouid")

    env = ckpt_env(tmp_path / "ckpt4", {"execution.state-recovery.path": path,
                                        "execution.state-recovery.ignore-unclaimed-state": "true"})
    unbounded_counter(env, str(tmp_path / "ignored.txt"))
    client = env.execute_async("ignored")
    time.sleep(3)
    client.cancel().result()
    assert lines(tmp_path / "ignored.txt")[0] == (last_id + 1, 1)   # 소스(자동 uid 일치)는 이어지고 카운터만 초기화


@pytest.mark.parametrize("backend", ["hashmap", "rocksdb", "forst"])
def test_state_backends_are_interchangeable(tmp_path, backend):
    env = ckpt_env(tmp_path, {"state.backend.type": backend})
    env.enable_checkpointing(100)
    out = list(seq(env, 5).key_by(lambda t: t[0]).process(Count()).execute_and_collect())
    assert out[-1] == ("a", 5, 5)
