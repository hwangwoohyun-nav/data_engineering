"""notes/04-join-agg.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Window
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def orders(spark):
    return spark.createDataFrame(
        [(1, "kim", "2024-01-01", 100), (2, "kim", "2024-01-02", 50), (3, "lee", "2024-01-01", 70),
         (4, "park", "2024-01-03", 70), (5, None, "2024-01-04", 10)],
        "id INT, user STRING, day STRING, amount INT",
    )


@pytest.fixture(scope="module")
def users(spark):
    return spark.createDataFrame([("kim", "seoul"), ("lee", "busan"), ("choi", "daegu"), (None, "nowhere")],
                                 "user STRING, city STRING")


def test_join_types(orders, users):
    def names(df):
        return sorted((r.user or "<null>") for r in df.collect())

    assert names(orders.join(users, "user", "inner")) == ["kim", "kim", "lee"]            # null 키는 서로 매칭되지 않는다
    assert names(orders.join(users, "user", "left")) == ["<null>", "kim", "kim", "lee", "park"]
    assert names(orders.join(users, "user", "right")) == ["<null>", "choi", "kim", "kim", "lee"]
    assert names(orders.join(users, "user", "full")) == ["<null>", "<null>", "choi", "kim", "kim", "lee", "park"]
    assert names(orders.join(users, "user", "left_semi")) == ["kim", "kim", "lee"]         # 존재 여부만, 오른쪽 컬럼 없음
    assert orders.join(users, "user", "left_semi").columns == ["user", "id", "day", "amount"]   # 키 컬럼이 맨 앞으로 온다
    assert names(orders.join(users, "user", "left_anti")) == ["<null>", "park"]            # 매칭 안 되는 왼쪽
    assert names(orders.join(users, orders.user.eqNullSafe(users.user), "inner").select(orders.user)) == ["<null>", "kim", "kim", "lee"]
    assert orders.crossJoin(users).count() == 5 * 4
    assert orders.join(users).count() == 5 * 4                                              # 조건 없는 join 도 cross (spark.sql.crossJoin.enabled 기본 true)


def test_join_key_column_duplication_and_ambiguity(orders, users):
    by_name = orders.join(users, "user")
    assert by_name.columns == ["user", "id", "day", "amount", "city"]                       # 문자열 키: 하나로 합쳐져 맨 앞
    by_expr = orders.join(users, orders.user == users.user)
    assert by_expr.columns.count("user") == 2                                               # 표현식 키: 양쪽 다 남는다
    with pytest.raises(AnalysisException, match="AMBIGUOUS_REFERENCE"):
        by_expr.select("user").collect()
    assert by_expr.select(users.user).count() == 3                                          # DataFrame 으로 한정하면 된다

    dup_users = users.union(users.filter("user = 'kim'"))                                   # 오른쪽에 kim 이 2행
    assert orders.join(dup_users, "user").filter("user = 'kim'").count() == 2 * 2           # 조인은 곱이다


def test_groupby_agg_and_nondeterministic_helpers(orders):
    agg = (orders.groupBy("user")
           .agg(F.sum("amount").alias("total"), F.count("*").alias("n"), F.max("day").alias("last_day"),
                F.countDistinct("amount").alias("distinct_amounts"), F.collect_list("amount").alias("amounts"))
           .orderBy(F.col("user").asc_nulls_last()))
    rows = {r.user: r for r in agg.collect()}
    assert rows["kim"].total == 150 and rows["kim"].n == 2 and rows["kim"].last_day == "2024-01-02"
    assert sorted(rows["kim"].amounts) == [50, 100]                                          # 순서는 보장되지 않는다
    assert rows[None].total == 10                                                           # null 도 하나의 그룹

    # 전체 집계는 groupBy() 없이 agg; approx 는 근사
    total = orders.agg(F.sum("amount"), F.approx_count_distinct("amount")).first()
    assert total[0] == 300 and total[1] in (3, 4)

    pivoted = orders.groupBy("user").pivot("day", ["2024-01-01", "2024-01-02"]).sum("amount")
    assert pivoted.columns == ["user", "2024-01-01", "2024-01-02"]
    assert pivoted.filter("user = 'kim'").first()["2024-01-02"] == 50
    assert pivoted.filter("user = 'lee'").first()["2024-01-02"] is None


def test_window_ranking_and_latest_row(orders):
    w = Window.partitionBy("user").orderBy(F.col("day").desc())
    ranked = orders.withColumn("rn", F.row_number().over(w))
    latest = ranked.filter("rn = 1").drop("rn")
    assert {r.user: r.id for r in latest.collect()} == {"kim": 2, "lee": 3, "park": 4, None: 5}

    w_amt = Window.orderBy(F.col("amount").desc())                                          # 파티션 없는 window: 단일 파티션 경고
    r = orders.select("id", F.rank().over(w_amt).alias("rank"), F.dense_rank().over(w_amt).alias("dense"),
                      F.row_number().over(w_amt).alias("rn"))
    rows = {x.id: x for x in r.collect()}
    assert (rows[3].rank, rows[4].rank) == (2, 2) and rows[2].rank == 4                     # 동점 다음 순위를 건너뛴다
    assert (rows[3].dense, rows[4].dense) == (2, 2) and rows[2].dense == 3
    assert {rows[3].rn, rows[4].rn} == {2, 3}                                               # row_number 는 동점도 갈라 준다 (순서는 임의)


def test_window_default_frame_is_range_so_ties_share_running_sum(orders):
    by_amount = Window.orderBy("amount")
    default = orders.select("id", "amount", F.sum("amount").over(by_amount).alias("run"))
    rows = {r.id: r.run for r in default.collect()}
    assert rows[5] == 10 and rows[2] == 60
    assert rows[3] == rows[4] == 60 + 70 + 70                                               # amount=70 동점 두 행이 같은 누적값

    rows_frame = by_amount.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    explicit = orders.select("id", F.sum("amount").over(rows_frame).alias("run"))
    runs = sorted(r.run for r in explicit.filter("id in (3, 4)").collect())
    assert runs == [130, 200]                                                               # ROWS 프레임은 행 단위로 누적

    lagged = orders.select("id", F.lag("amount").over(Window.partitionBy("user").orderBy("day")).alias("prev"))
    assert {r.id: r.prev for r in lagged.collect()}[2] == 100 and lagged.filter("id = 1").first().prev is None
