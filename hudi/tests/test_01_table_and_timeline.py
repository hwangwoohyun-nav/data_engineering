"""notes/01-table-and-timeline.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json
import re

import pyarrow.parquet as pq
import pyspark
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

SCHEMA = "id int, name string, ts long, part string"
META_COLS = {"_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"}


def write(spark, path, rows, mode="append", **opts):
    w = (spark.createDataFrame(rows, SCHEMA).write.format("hudi")
         .option("hoodie.table.name", "t")
         .option("hoodie.datasource.write.recordkey.field", "id")
         .option("hoodie.datasource.write.precombine.field", "ts")
         .option("hoodie.datasource.write.partitionpath.field", "part"))
    for k, v in opts.items():
        w = w.option(k, v)
    w.mode(mode).save(str(path))


def timeline(path):
    return sorted(p.name for p in (path / ".hoodie" / "timeline").iterdir() if not p.name.startswith(".") and p.is_file())


def props(path):
    return dict(l.split("=", 1) for l in (path / ".hoodie" / "hoodie.properties").read_text().splitlines() if "=" in l and not l.startswith("#"))


def test_versions(spark):
    assert pyspark.__version__ == "4.1.1"           # 4.1.2+ 는 Jackson 2.21 이라 Hudi 1.2 번들(2.20) 과 충돌 (09장)
    # 번들 jar 가 classpath 에 있으면 hudi 포맷이 등록된다
    assert spark.conf.get("spark.sql.extensions") == "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"


def test_first_commit_layout(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p2")], mode="overwrite")

    top = sorted(p.name for p in path.iterdir())
    assert top == [".hoodie", "p1", "p2"]                       # 메타데이터 폴더 + 파티션 디렉터리(값 그대로, hive style 아님)
    hoodie = sorted(p.name for p in (path / ".hoodie").iterdir() if not p.name.startswith(".") )
    assert {"hoodie.properties", "timeline", "metadata"} <= set(hoodie)

    # 타임라인: requested → inflight → 완료(commit) 세 상태가 각각 파일로 남는다
    files = timeline(path)
    assert len(files) == 3
    instant = files[0].split(".")[0]
    assert re.fullmatch(r"\d{17}", instant)                   # yyyyMMddHHmmssSSS
    assert files == sorted([f"{instant}.commit.requested", f"{instant}.inflight", [f for f in files if f.endswith(".commit")][0]])
    completed = [f for f in files if f.endswith(".commit")][0]
    m = re.fullmatch(r"(\d{17})_(\d{17})\.commit", completed)   # 1.x: 완료 파일 이름에 완료 시각도 붙는다
    assert m and m.group(1) == instant and m.group(2) >= instant

    p = props(path)
    assert p["hoodie.table.type"] == "COPY_ON_WRITE"
    assert p["hoodie.table.recordkey.fields"] == "id"
    assert p["hoodie.table.ordering.fields"] == "ts"             # precombine.field 의 1.x 이름
    assert p["hoodie.table.partition.fields"] == "part"
    assert p["hoodie.table.version"] == "9"
    assert p["hoodie.timeline.layout.version"] == "2"


def test_commit_metadata_is_avro_not_json(spark, tmp_dir):
    """예측은 JSON 이었다. 1.x(timeline layout 2) 는 Avro 다."""
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    completed_name = [f for f in timeline(path) if f.endswith(".commit")][0]
    requested_name = [f for f in timeline(path) if f.endswith(".requested")][0]
    completed = (path / ".hoodie" / "timeline" / completed_name).read_bytes()
    requested = (path / ".hoodie" / "timeline" / requested_name).read_bytes()
    assert completed[:4] == b"Obj\x01"                          # Avro 컨테이너 매직. JSON 이 아니다
    assert b"HoodieCommitMetadata" in completed or b"partitionToWriteStats" in completed
    assert requested == b"" or requested[:4] == b"Obj\x01"

    # 사람이 읽으려면 프로시저를 쓴다. path 인자는 못 받고 카탈로그 테이블이 필요하다
    with pytest.raises(Exception, match="Argument: table is required"):
        spark.sql(f"CALL show_commits(path => '{path}')").collect()
    spark.sql(f"CREATE TABLE t01_commits USING hudi LOCATION '{path}'")
    try:
        rows = spark.sql("CALL show_commits(table => 't01_commits')").collect()
        assert len(rows) == 1
        r = rows[0].asDict()
        assert r["action"] == "commit" and r["total_files_added"] == 1 and r["total_records_written"] == 1
        assert r["commit_time"] == requested_name.split(".")[0]
        assert r["state_transition_time"] == completed_name.split("_")[1].split(".")[0]   # 완료 파일 이름의 두 번째 시각
    finally:
        spark.sql("DROP TABLE t01_commits")


def test_meta_columns_are_physical(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p2")], mode="overwrite")
    instant = timeline(path)[0].split(".")[0]

    df = spark.read.format("hudi").load(str(path))
    assert set(df.columns) == META_COLS | {"id", "name", "ts", "part"}
    assert df.columns[:5] == ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"]
    rows = {r["id"]: r for r in df.collect()}
    assert rows[1]["_hoodie_commit_time"] == instant             # 요청 시각 == instant
    assert rows[1]["_hoodie_record_key"] == "1"                  # 키는 문자열로 저장
    assert rows[1]["_hoodie_partition_path"] == "p1"
    assert rows[1]["_hoodie_commit_seqno"].startswith(instant + "_")
    assert re.fullmatch(r"[0-9a-f-]{36}-\d+_\d+-\d+-\d+_" + instant + r"\.parquet", rows[1]["_hoodie_file_name"])  # <fileId>_<writeToken>_<instant>.parquet

    # parquet 파일 자체에 메타 컬럼이 들어 있다 (Hudi 리더 없이도 보인다)
    raw = spark.read.parquet(str(path / "p1"))
    assert META_COLS <= set(raw.columns)
    assert raw.count() == 1

    # 행 1개짜리 parquet 이 400KB 가 넘는다: footer 에 bloom filter(인덱스) 와 키 범위를 넣기 때문 (04장)
    f = next((path / "p1").glob("*.parquet"))
    meta = pq.read_metadata(f).metadata
    assert f.stat().st_size > 300_000
    assert {b"org.apache.hudi.bloomfilter", b"hoodie_min_record_key", b"hoodie_max_record_key"} <= set(meta)
    assert meta[b"hoodie_min_record_key"] == b"1" and meta[b"hoodie_max_record_key"] == b"1"


def test_upsert_makes_new_file_slice_in_same_file_group(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 200, "p1")], mode="overwrite")
    first = [p.name for p in (path / "p1").glob("*.parquet")]
    write(spark, path, [(1, "a2", 300, "p1")])                     # 같은 파티션, 같은 키

    assert len(timeline(path)) == 6                              # 커밋 2개 × 3 파일
    second = [p.name for p in (path / "p1").glob("*.parquet")]
    assert len(first) == 1 and len(second) == 2                  # COW: 옛 파일은 남고 새 파일 슬라이스가 생긴다
    file_id = lambda n: n.split("_")[0]
    assert {file_id(n) for n in second} == {file_id(first[0])}  # 같은 파일 그룹(fileId)

    df = spark.read.format("hudi").load(str(path)).orderBy("id")
    assert [(r.id, r.name) for r in df.collect()] == [(1, "a2"), (2, "b")]
    commits = sorted(t.split(".")[0] for t in timeline(path) if t.endswith(".requested"))
    rows = {r.id: r for r in df.collect()}
    assert rows[1]._hoodie_commit_time == commits[1]
    assert rows[2]._hoodie_commit_time == commits[0]             # 파일은 다시 썼지만 안 바뀐 행의 커밋 시각은 그대로 복사된다
    assert rows[1]._hoodie_file_name == rows[2]._hoodie_file_name == sorted(second)[-1]   # 둘 다 새 파일 슬라이스 안에 있다
    # 옛 파일 슬라이스는 그대로 읽힌다 (Hudi 리더는 최신 슬라이스만)
    old = spark.read.parquet(str(path / "p1" / first[0]))
    assert [(r.id, r.name) for r in old.orderBy("id").collect()] == [(1, "a"), (2, "b")]


def test_partition_metadata_file(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    meta = (path / "p1" / ".hoodie_partition_metadata").read_text()
    instant = timeline(path)[0].split(".")[0]
    assert f"commitTime={instant}" in meta and "partitionDepth=1" in meta


def test_required_options(spark, tmp_dir):
    df = spark.createDataFrame([(1, "a", 100, "p1")], SCHEMA)
    with pytest.raises(Exception, match="hoodie.table.name"):
        df.write.format("hudi").mode("overwrite").save(str(tmp_dir / "no_name"))

    # 1.x: recordkey / precombine 없이도 쓸 수 있다 (키 없는 테이블 / 순서 필드 없음)
    path = tmp_dir / "pkless"
    df.write.format("hudi").option("hoodie.table.name", "t").mode("overwrite").save(str(path))
    p = props(path)
    assert "hoodie.table.recordkey.fields" not in p
    out = spark.read.format("hudi").load(str(path)).collect()[0]
    assert out["_hoodie_record_key"] is not None                # 키가 없어도 메타 컬럼의 키는 자동 생성된다
    assert out["_hoodie_partition_path"] == ""                   # 파티션 없음 → 빈 경로, 파일은 base path 바로 아래
    assert any(f.suffix == ".parquet" for f in path.iterdir())


def test_overwrite_resets_timeline(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    first = timeline(path)
    write(spark, path, [(2, "b", 200, "p2")], mode="overwrite")
    second = timeline(path)
    assert len(second) == 3 and second != first                  # 타임라인이 새로 시작
    assert sorted(p.name for p in path.iterdir()) == [".hoodie", "p2"]   # 옛 파티션 디렉터리도 사라진다
    assert spark.read.format("hudi").load(str(path)).select("id").collect()[0][0] == 2
