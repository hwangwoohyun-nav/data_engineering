"""notes/03-io.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("name", StringType()),
    StructField("score", IntegerType()),
    StructField("year", IntegerType()),
])
ROWS = [(1, "kim", 90, 2024), (2, "lee", None, 2024), (3, "park", 70, 2025), (4, "choi", 85, 2025)]


@pytest.fixture(scope="module")
def df(spark):
    return spark.createDataFrame(ROWS, SCHEMA)


def test_csv_header_inference_and_explicit_schema(spark, df, tmp_path):
    out = tmp_path / "csv"
    df.write.option("header", True).csv(str(out))
    assert (out / "_SUCCESS").exists()                                    # 출력은 파일이 아니라 디렉터리
    parts = sorted(p.name for p in out.glob("part-*.csv"))
    assert len(parts) == df.rdd.getNumPartitions() == 2                   # 파티션 하나 = part 파일 하나

    as_text = spark.read.option("header", True).csv(str(out))
    assert all(f.dataType == StringType() for f in as_text.schema)        # 추론 없이는 전부 문자열
    assert as_text.filter("score IS NULL").count() == 1                   # 빈 칸은 null 로 읽힌다

    tracker = spark.sparkContext.statusTracker()
    before = len(tracker.getJobIdsForGroup())
    inferred = spark.read.option("header", True).option("inferSchema", True).csv(str(out))
    assert len(tracker.getJobIdsForGroup()) > before                      # inferSchema 는 읽기 전에 job 을 하나 더 돈다
    assert inferred.schema["score"].dataType == IntegerType()

    before = len(tracker.getJobIdsForGroup())
    typed = spark.read.schema(SCHEMA).option("header", True).csv(str(out))
    assert len(tracker.getJobIdsForGroup()) == before                     # 스키마를 주면 job 없이 계획만
    assert typed.schema == SCHEMA
    assert typed.orderBy("id").collect() == df.orderBy("id").collect()


def test_json_is_json_lines_by_default(spark, df, tmp_path):
    out = tmp_path / "json"
    df.coalesce(1).write.json(str(out))                                   # coalesce(1) → part 파일 하나
    files = list(out.glob("part-*.json"))
    assert len(files) == 1
    lines = files[0].read_text().splitlines()
    assert len(lines) == 4 and json.loads(lines[0])["id"] in (1, 2, 3, 4)   # 한 줄에 JSON 객체 하나
    assert "score" not in json.loads([l for l in lines if '"lee"' in l][0])   # null 필드는 아예 빠진다

    back = spark.read.json(str(out))
    assert back.schema["id"].dataType == LongType()                       # JSON 정수는 Long 으로 추론
    assert back.filter("score IS NULL").count() == 1

    array_doc = tmp_path / "array.json"
    array_doc.write_text(json.dumps([{"a": 1}, {"a": 2}], indent=2))      # 보통의 "예쁜" JSON 배열
    assert spark.read.json(str(array_doc)).columns == ["_corrupt_record"] # 줄 단위로 읽으니 깨진다
    assert spark.read.option("multiLine", True).json(str(array_doc)).count() == 2


def test_parquet_keeps_schema_and_prunes_columns(spark, df, tmp_path, capsys):
    out = tmp_path / "parquet"
    df.write.parquet(str(out))
    back = spark.read.parquet(str(out))
    assert back.schema == SCHEMA                                          # 타입·이름·nullable 그대로

    back.filter(F.col("score") > 80).select("name").explain()
    plan = capsys.readouterr().out
    assert "ReadSchema: struct<name:string,score:int>" in plan            # 필요한 컬럼만 읽는다
    assert "PushedFilters: [IsNotNull(score), GreaterThan(score,80)]" in plan   # 필터를 파일 스캔까지 내린다


def test_save_modes(spark, df, tmp_path):
    out = str(tmp_path / "modes")
    df.write.parquet(out)
    with pytest.raises(AnalysisException, match="PATH_ALREADY_EXISTS"):
        df.write.parquet(out)                                             # 기본 mode 는 error
    df.write.mode("append").parquet(out)
    assert spark.read.parquet(out).count() == 8
    df.write.mode("ignore").parquet(out)                                  # 있으면 조용히 아무것도 안 함
    assert spark.read.parquet(out).count() == 8
    df.write.mode("overwrite").parquet(out)
    assert spark.read.parquet(out).count() == 4


def test_partition_by_creates_directories_and_recovers_column(spark, df, tmp_path):
    out = tmp_path / "partitioned"
    df.write.partitionBy("year").parquet(str(out))
    assert sorted(p.name for p in out.iterdir() if p.is_dir()) == ["year=2024", "year=2025"]

    one_file = next((out / "year=2024").glob("*.parquet"))
    inside = spark.read.parquet(str(one_file))
    assert "year" not in inside.columns                                   # 파티션 컬럼은 파일 안에 없다

    back = spark.read.parquet(str(out))
    assert "year" in back.columns and back.schema["year"].dataType == IntegerType()   # 경로에서 복원 + 타입 추론
    assert back.filter("year = 2025").count() == 2
    pruned = back.filter("year = 2025")
    assert "PartitionFilters: [isnotnull(year" in pruned._jdf.queryExecution().executedPlan().toString()

    out2 = tmp_path / "partitioned2"
    df.write.partitionBy("year").parquet(str(out2))
    df.filter("year = 2025").withColumn("score", F.lit(0)).write.mode("overwrite").partitionBy("year").parquet(str(out2))
    assert not (out2 / "year=2024").exists()                              # overwrite 는 기본적으로 디렉터리 전체를 지운다

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        df.write.partitionBy("year").mode("overwrite").parquet(str(out2))
        df.filter("year = 2025").withColumn("score", F.lit(0)).write.mode("overwrite").partitionBy("year").parquet(str(out2))
        assert (out2 / "year=2024").exists()                              # dynamic: 쓰인 파티션만 교체
        assert spark.read.parquet(str(out2)).filter("year = 2024").count() == 2
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")


def test_parquet_schema_evolution_needs_merge_schema(spark, tmp_path):
    out = str(tmp_path / "evolve")
    spark.createDataFrame([(1, "a")], "id INT, a STRING").write.parquet(out)
    spark.createDataFrame([(2, "b", True)], "id INT, a STRING, b BOOLEAN").write.mode("append").parquet(out)

    default_cols = set(spark.read.parquet(out).columns)
    assert default_cols in ({"id", "a"}, {"id", "a", "b"})                # 아무 파일 하나의 스키마를 쓴다 (비결정적)
    merged = spark.read.option("mergeSchema", True).parquet(out)
    assert set(merged.columns) == {"id", "a", "b"}
    assert merged.filter("id = 1").first().b is None                      # 없던 컬럼은 null 로 채워진다


def test_missing_path_fails_at_read_time_not_at_action(spark, tmp_path):
    with pytest.raises(AnalysisException, match="PATH_NOT_FOUND"):
        spark.read.parquet(str(tmp_path / "nope"))                        # 읽기 계획 단계(스키마 확인)에서 바로 실패
    with pytest.raises(AnalysisException, match="PATH_NOT_FOUND"):
        spark.read.schema(SCHEMA).csv(str(tmp_path / "nope"))             # 스키마를 줘도 경로는 즉시 확인한다
