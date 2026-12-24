"""테스트 전체가 공유하는 로컬 SparkSession + Hudi 번들. JVM 기동과 jar 로드가 수 초 걸리므로 세션마다 한 번만 만든다.
Hudi 번들 jar 는 첫 실행 때 Maven Central 에서 받아 ~/.ivy2.5.2 에 캐시한다. warehouse/임시 파일은 .spark/(gitignore)."""
import shutil
from pathlib import Path

import pyspark
import pytest
from pyspark.sql import SparkSession

TOPIC = Path(__file__).resolve().parent.parent
DATA = TOPIC / "data"
SCRATCH = TOPIC / ".spark"

HUDI_VERSION = "1.2.0"
SPARK_MINOR = ".".join(pyspark.__version__.split(".")[:2])          # 4.1
HUDI_BUNDLE = f"org.apache.hudi:hudi-spark{SPARK_MINOR}-bundle_2.13:{HUDI_VERSION}"
PARQUET_VARIANT = "org.apache.parquet:parquet-variant:1.16.0"   # Hudi 번들의 parquet-avro 가 요구하지만 Spark 4.1 배포본에는 없다
PACKAGES = ",".join([HUDI_BUNDLE, PARQUET_VARIANT])


@pytest.fixture(scope="session")
def spark():
    SCRATCH.mkdir(exist_ok=True)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("learn-hudi")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.sql.warehouse.dir", str(SCRATCH / "warehouse"))
        .config("spark.local.dir", str(SCRATCH / "tmp"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()
    shutil.rmtree(SCRATCH, ignore_errors=True)


@pytest.fixture
def tmp_dir(tmp_path):
    """Hudi 테이블 base path 용. 테이블 하나에 디렉터리 하나."""
    return tmp_path
