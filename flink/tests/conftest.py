"""테스트가 공유하는 로컬 실행 환경.

PyFlink 는 클러스터 없이 실행하면 execute() 마다 같은 JVM 안에 MiniCluster 를 띄운다.
JVM(Py4J gateway)은 프로세스당 한 번만 뜨고, StreamExecutionEnvironment 는 설정이 새어 나가지 않도록
테스트마다 새로 만든다. 체크포인트/임시 파일은 이 폴더 안(.flink/, gitignore)에 둔다."""
import shutil
from pathlib import Path

import pytest
from pyflink.common import Configuration
from pyflink.datastream import RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, TableEnvironment

TOPIC = Path(__file__).resolve().parent.parent
DATA = TOPIC / "data"
SCRATCH = TOPIC / ".flink"
PARALLELISM = 2


@pytest.fixture(scope="session", autouse=True)
def scratch_dir():
    SCRATCH.mkdir(exist_ok=True)
    yield SCRATCH
    shutil.rmtree(SCRATCH, ignore_errors=True)


def new_env(mode: RuntimeExecutionMode = RuntimeExecutionMode.STREAMING, **conf) -> StreamExecutionEnvironment:
    configuration = Configuration()
    for k, v in conf.items():
        configuration.set_string(k, str(v))
    env = StreamExecutionEnvironment.get_execution_environment(configuration)
    env.set_parallelism(PARALLELISM)
    env.set_runtime_mode(mode)
    return env


@pytest.fixture
def env():
    """STREAMING 모드 DataStream 환경 (Flink 기본값)."""
    return new_env(RuntimeExecutionMode.STREAMING)


@pytest.fixture
def batch_env():
    """BATCH 모드 DataStream 환경. 유한 소스에서 결과를 한 번에 모을 때 쓴다."""
    return new_env(RuntimeExecutionMode.BATCH)


@pytest.fixture
def tenv_batch():
    tenv = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    tenv.get_config().set("parallelism.default", str(PARALLELISM))
    return tenv


@pytest.fixture
def tenv_stream():
    tenv = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    tenv.get_config().set("parallelism.default", str(PARALLELISM))
    return tenv
