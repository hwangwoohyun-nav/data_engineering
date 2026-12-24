"""notes/06-partition-keygen.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pyarrow.parquet as pq
import pytest

from tests.test_01_table_and_timeline import props

SCHEMA2 = "id int, name string, ts long, part string, region string"
KEYGEN = "hoodie.datasource.write.keygenerator.class"


def save(spark, path, rows, schema=SCHEMA2, recordkey="id", partition="part", **opts):
    w = (spark.createDataFrame(rows, schema).write.format("hudi")
         .option("hoodie.table.name", "t")
         .option("hoodie.datasource.write.recordkey.field", recordkey)
         .option("hoodie.datasource.write.precombine.field", "ts"))
    if partition is not None:
        w = w.option("hoodie.datasource.write.partitionpath.field", partition)
    for k, v in opts.items():
        w = w.option(k, v)
    w.mode("overwrite").save(str(path))


def dirs(path):
    """base path 아래 데이터 디렉터리(.hoodie 제외) 의 상대 경로. 리프까지."""
    out = []
    for p in path.rglob("*"):
        if p.is_dir() and ".hoodie" not in p.parts:
            out.append(str(p.relative_to(path)))
    return sorted(out)


def meta(spark, path):
    return sorted((r.id, r._hoodie_record_key, r._hoodie_partition_path) for r in spark.read.format("hudi").load(str(path)).collect())


def test_simple_and_complex_key_generator(spark, tmp_dir):
    simple = tmp_dir / "simple"
    save(spark, simple, [(1, "a", 100, "p1", "east")])
    assert props(simple)["hoodie.table.keygenerator.type"] == "SIMPLE"
    assert meta(spark, simple) == [(1, "1", "p1")]

    complex_ = tmp_dir / "complex"
    save(spark, complex_, [(1, "a", 100, "p1", "east")], recordkey="id,name")
    assert props(complex_)["hoodie.table.keygenerator.type"] == "COMPLEX"
    assert props(complex_)["hoodie.table.recordkey.fields"] == "id,name"
    assert meta(spark, complex_) == [(1, "id:1,name:a", "p1")]      # 필드 이름이 키에 들어간다


def test_multi_field_partition_and_hive_style(spark, tmp_dir):
    plain = tmp_dir / "plain"
    save(spark, plain, [(1, "a", 100, "p1", "east"), (2, "b", 100, "p2", "west")], partition="part,region")
    assert dirs(plain) == ["p1", "p1/east", "p2", "p2/west"]
    assert meta(spark, plain)[0][2] == "p1/east"
    assert props(plain)["hoodie.table.keygenerator.type"] == "COMPLEX"   # 파티션 필드가 2개여도 COMPLEX
    assert (plain / "p1" / "east" / ".hoodie_partition_metadata").read_text().count("partitionDepth=2") == 1

    hive = tmp_dir / "hive"
    save(spark, hive, [(1, "a", 100, "p1", "east")], partition="part,region",
         **{"hoodie.datasource.write.hive_style_partitioning": "true"})
    assert dirs(hive) == ["part=p1", "part=p1/region=east"]
    assert meta(spark, hive)[0][2] == "part=p1/region=east"             # 메타 컬럼에도 그대로
    assert props(hive)["hoodie.datasource.write.hive_style_partitioning"] == "true"   # 테이블 속성으로 굳는다
    # 읽을 때 파티션 컬럼 값은 원래대로
    assert spark.read.format("hudi").load(str(hive)).select("part", "region").collect()[0].asDict() == {"part": "p1", "region": "east"}


def test_slash_in_partition_value_and_urlencode(spark, tmp_dir):
    raw = tmp_dir / "raw"
    save(spark, raw, [(1, "a", 100, "2024/01", "x")])
    assert dirs(raw) == ["2024", "2024/01"]                              # 그냥 더 깊은 디렉터리가 된다
    assert meta(spark, raw) == [(1, "1", "2024/01")]
    assert spark.read.format("hudi").load(str(raw)).select("part").collect()[0][0] == "2024/01"

    enc = tmp_dir / "enc"
    save(spark, enc, [(1, "a", 100, "2024/01", "x")], **{"hoodie.datasource.write.partitionpath.urlencode": "true"})
    assert dirs(enc) == ["2024%2F01"]
    assert meta(spark, enc) == [(1, "1", "2024%2F01")]
    assert spark.read.format("hudi").load(str(enc)).select("part").collect()[0][0] == "2024/01"   # 디코딩돼 보인다


def test_timestamp_based_key_generator(spark, tmp_dir):
    path = tmp_dir / "ts"
    opts = {KEYGEN: "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
            "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS",
            "hoodie.keygen.timebased.output.dateformat": "yyyy-MM-dd",
            "hoodie.keygen.timebased.timezone": "UTC"}
    save(spark, path, [(1, "a", 1_705_276_800_000, "x", "x"), (2, "b", 1_705_363_200_000, "x", "x")], partition="ts", **opts)   # 2024-01-15, 2024-01-16 UTC
    assert dirs(path) == ["2024-01-15", "2024-01-16"]
    assert props(path)["hoodie.table.keygenerator.type"] == "TIMESTAMP"
    df = spark.read.format("hudi").load(str(path))
    # 예측: ts 는 long 그대로. 실제: 파티션 컬럼으로 취급돼 string 으로 읽힌다 (parquet 안에는 int64)
    assert dict(df.dtypes)["ts"] == "string"
    assert sorted((r.id, r.ts, r._hoodie_partition_path) for r in df.collect()) == [(1, "1705276800000", "2024-01-15"), (2, "1705363200000", "2024-01-16")]
    f = next((path / "2024-01-15").glob("*.parquet"))
    assert str(pq.read_schema(f).field("ts").type) == "int64"
    # 파티션 필터는 변환 전 컬럼이 아니라 디렉터리 값으로 걸어야 프루닝된다 (ts 컬럼 필터는 column_stats 로 걸러진다, 05장)
    assert df.filter("_hoodie_partition_path = '2024-01-16'").count() == 1


def test_non_partitioned_table(spark, tmp_dir):
    path = tmp_dir / "np"
    save(spark, path, [(1, "a", 100, "p1", "x")], partition=None)
    assert props(path)["hoodie.table.keygenerator.type"] == "NON_PARTITION"
    assert props(path)["hoodie.table.partition.fields"] == ""          # 키는 있고 값이 빈 문자열
    assert props(path)["hoodie.table.metadata.partitions"] == "column_stats,files"   # partition_stats 는 안 만든다
    assert dirs(path) == []                                              # parquet 이 base path 바로 아래
    assert meta(spark, path) == [(1, "1", "")]


def test_null_partition_value_goes_to_default_dir(spark, tmp_dir):
    path = tmp_dir / "null"
    save(spark, path, [(1, "a", 100, None, "x"), (2, "b", 100, "", "x"), (3, "c", 100, "p1", "x")])
    assert dirs(path) == ["__HIVE_DEFAULT_PARTITION__", "p1"]          # null 과 빈 문자열 모두 Hive 기본 파티션 이름
    assert meta(spark, path) == [(1, "1", "__HIVE_DEFAULT_PARTITION__"), (2, "2", "__HIVE_DEFAULT_PARTITION__"), (3, "3", "p1")]
    vals = sorted((r.id, r.part) for r in spark.read.format("hudi").load(str(path)).collect())
    assert vals == [(1, None), (2, None), (3, "p1")]                     # 파티션 컬럼 값은 경로에서 복원되므로 "" 는 null 이 된다
    f = next((path / "__HIVE_DEFAULT_PARTITION__").glob("*.parquet"))
    assert sorted(pq.read_table(f).column("part").to_pylist(), key=str) == ["", None]   # parquet 안에는 "" 가 남아 있다


def test_drop_partition_columns(spark, tmp_dir):
    path = tmp_dir / "drop"
    save(spark, path, [(1, "a", 100, "p1", "x")], **{"hoodie.datasource.write.drop.partition.columns": "true"})
    assert props(path)["hoodie.datasource.write.drop.partition.columns"] == "true"
    f = next((path / "p1").glob("*.parquet"))
    assert "part" not in pq.read_schema(f).names                        # parquet 에는 없다
    df = spark.read.format("hudi").load(str(path))
    assert df.select("part").collect()[0][0] == "p1"                     # 경로에서 복원
    assert "part" in df.columns
