"""notes/11-testing.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json
from datetime import datetime

import pytest
from pyspark.errors import AnalysisException, PySparkAssertionError
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from jobs.orders import INPUT_SCHEMA, add_amount_band, latest_per_order, main, user_totals

T = datetime.fromisoformat


@pytest.fixture
def orders(spark):
    return spark.createDataFrame([
        (1, "kim", 10, T("2024-01-01T10:00:00")),
        (1, "kim", 12, T("2024-01-01T11:00:00")),      # order 1 의 최신
        (2, None, 100, T("2024-01-01T10:00:00")),
        (3, "lee", 5, T("2024-01-01T10:00:00")),
    ], INPUT_SCHEMA)


def test_pure_transformation_with_assert_dataframe_equal(spark, orders):
    expected = spark.createDataFrame([("kim", 12, 1), ("unknown", 100, 1), ("lee", 5, 1)], "user STRING, total BIGINT, n_orders BIGINT")
    actual = user_totals(latest_per_order(orders))
    assertDataFrameEqual(actual, expected)                            # 기본은 행 순서 무시
    assertDataFrameEqual(actual, [Row(user="lee", total=5, n_orders=1), Row(user="kim", total=12, n_orders=1),
                                  Row(user="unknown", total=100, n_orders=1)])      # Row 리스트와도 비교 가능
    with pytest.raises(PySparkAssertionError, match="DIFFERENT_ROWS"):
        assertDataFrameEqual(actual, expected.filter("user <> 'lee'"))
    with pytest.raises(PySparkAssertionError):
        assertDataFrameEqual(actual.orderBy("user"), expected.orderBy(F.col("user").desc()), checkRowOrder=True)   # 순서까지 보라고 하면 다르다


def test_schema_contract_and_nullability(spark, orders):
    out = user_totals(orders)
    assertSchemaEqual(out.schema, StructType([StructField("user", StringType(), False),
                                              StructField("total", LongType(), True),
                                              StructField("n_orders", LongType(), False)]))
    # coalesce 뒤 user 는 non-null, sum 은 nullable, count 는 non-null: 스키마가 곧 계약이다
    all_nullable = StructType([StructField("user", StringType(), True), StructField("total", LongType(), True),
                               StructField("n_orders", LongType(), True)])
    assertSchemaEqual(out.schema, all_nullable)                       # 기본 ignoreNullable=True: nullable 차이는 무시된다!
    with pytest.raises(PySparkAssertionError, match="DIFFERENT_SCHEMA"):
        assertSchemaEqual(out.schema, all_nullable, ignoreNullable=False)
    assertDataFrameEqual(out, spark.createDataFrame([("kim", 22, 2), ("unknown", 100, 1), ("lee", 5, 1)], "user STRING, total BIGINT, n_orders BIGINT"))   # 여기서도 nullable 은 기본 무시

    with pytest.raises(PySparkAssertionError, match="DIFFERENT_SCHEMA"):
        assertDataFrameEqual(out, spark.createDataFrame([("kim", 22, 2), ("unknown", 100, 1), ("lee", 5, 1)], "user STRING, total INT, n_orders BIGINT"))   # 값이 같아도 타입이 다르면 실패

    empty = spark.createDataFrame([], INPUT_SCHEMA)                   # 빈 DataFrame 으로 스키마만 검사: job 없이 빠르다
    assert user_totals(empty).columns == ["user", "total", "n_orders"]
    with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"):
        user_totals(empty.drop("amount"))                             # 입력 계약 위반은 분석 단계에서 바로 터진다 (action 불필요)


def test_floats_need_tolerance_and_approx(spark):
    a = spark.createDataFrame([(0.1 + 0.2,)], "x DOUBLE")
    b = spark.createDataFrame([(0.3,)], "x DOUBLE")
    with pytest.raises(PySparkAssertionError):
        assertDataFrameEqual(a, b, rtol=0, atol=0)
    assertDataFrameEqual(a, b)                                        # 기본 rtol=1e-5 로 통과
    assertDataFrameEqual(a, b, atol=1e-9)


def test_determinism_and_idempotence(spark, orders):
    once = latest_per_order(orders)
    assertDataFrameEqual(latest_per_order(once), once)                # 멱등: 두 번 적용해도 같다
    assert once.count() == 3 and once.filter("order_id = 1").first().amount == 12
    # 같은 updated_at 동점이 있어도 orderBy 에 두 번째 키(amount desc)가 있어 결과가 고정된다
    tie = spark.createDataFrame([(9, "a", 1, T("2024-01-01T00:00:00")), (9, "a", 2, T("2024-01-01T00:00:00"))], INPUT_SCHEMA)
    assert all(latest_per_order(tie).first().amount == 2 for _ in range(5))


def test_plan_shape_as_a_test(spark, orders):
    narrow = add_amount_band(orders)
    assert "Exchange" not in narrow._jdf.queryExecution().executedPlan().toString()   # 셔플이 생기면 회귀로 잡는다
    assert "Exchange" in user_totals(orders)._jdf.queryExecution().executedPlan().toString()


def test_io_at_the_edges_with_tmp_path(spark, tmp_path):
    src, dst = tmp_path / "in", tmp_path / "out"
    src.mkdir()
    (src / "a.json").write_text("\n".join(json.dumps(r) for r in [
        {"order_id": 1, "user": "kim", "amount": 10, "updated_at": "2024-01-01T10:00:00"},
        {"order_id": 1, "user": "kim", "amount": 12, "updated_at": "2024-01-01T11:00:00"},
    ]))
    main(spark, str(src), str(dst))
    assertDataFrameEqual(spark.read.parquet(str(dst)), [Row(user="kim", total=12, n_orders=1)])
