"""테스트 전체가 공유하는 로컬 SparkSession. JVM 기동이 수 초 걸리므로 세션마다 한 번만 만든다.
warehouse/임시 파일은 이 폴더 안(.spark/)에 두어 홈 디렉터리를 건드리지 않는다."""
import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

TOPIC = Path(__file__).resolve().parent.parent
DATA = TOPIC / "data"
SCRATCH = TOPIC / ".spark"


@pytest.fixture(scope="session")
def spark():
    SCRATCH.mkdir(exist_ok=True)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("learn-spark")
        .config("spark.sql.warehouse.dir", str(SCRATCH / "warehouse"))
        .config("spark.local.dir", str(SCRATCH / "tmp"))
        .config("spark.sql.shuffle.partitions", "4")   # 기본 200 은 작은 데이터에 느리기만 하다
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()
    shutil.rmtree(SCRATCH, ignore_errors=True)


@pytest.fixture
def tmp_dir(tmp_path):
    """출력 경로가 필요한 테스트용. Spark 는 디렉터리 단위로 쓴다."""
    return tmp_path
