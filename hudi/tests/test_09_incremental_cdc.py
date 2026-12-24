"""notes/09-incremental-cdc.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json
import time

import pytest

from tests.test_01_table_and_timeline import props, timeline, write

OP = "hoodie.datasource.write.operation"


def commits(path):
    return [t.split("_")[0] for t in timeline(path) if t.endswith((".commit", ".deltacommit", ".replacecommit"))]


def incremental(spark, path, begin, end=None, **opts):
    r = (spark.read.format("hudi")
         .option("hoodie.datasource.query.type", "incremental")
         .option("hoodie.datasource.read.begin.instanttime", begin))
    if end:
        r = r.option("hoodie.datasource.read.end.instanttime", end)
    for k, v in opts.items():
        r = r.option(k, v)
    return r.load(str(path))


def rows(df, *cols):
    cols = cols or ("id", "name")
    return sorted(tuple(r) for r in df.select(*cols).collect())


def three_commits(spark, path, **opts):
    """c1: 1,2 insert / c2: 1 update + 3 insert / c3: 2 delete"""
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "a2", 200, "p1"), (3, "c", 200, "p2")], **opts)
    write(spark, path, [(2, "x", 0, "p1")], **{OP: "delete", **opts})
    return commits(path)


def test_incremental_query_returns_changed_records_in_range(spark, tmp_dir):
    path = tmp_dir / "t"
    c1, c2, c3 = three_commits(spark, path)
    # begin 만: begin 이후(포함) 커밋에서 마지막으로 바뀐 레코드의 최신 상태. 지워진 2 는 안 보인다
    assert rows(incremental(spark, path, c1)) == [(1, "a2"), (3, "c")]
    assert rows(incremental(spark, path, "0")) == [(1, "a2"), (3, "c")]
    assert rows(incremental(spark, path, c3)) == []                           # c3 는 delete 뿐
    df = incremental(spark, path, c1)
    assert set(r._hoodie_commit_time for r in df.collect()) == {c2}


def test_incremental_begin_inclusive_end_exclusive(spark, tmp_dir):
    """예측: begin 미포함, end 포함. 실제: begin 포함, end 미포함이고 스냅샷은 end 직전 커밋 시점이다."""
    path = tmp_dir / "t"
    c1, c2, c3 = three_commits(spark, path)
    assert rows(incremental(spark, path, c2)) == [(1, "a2"), (3, "c")]        # begin=c2 에 c2 의 변경이 포함된다
    assert rows(incremental(spark, path, c1, end=c2), "id", "name", "_hoodie_commit_time") == [(1, "a", c1), (2, "b", c1)]   # end=c2 미포함 → c1 시점
    assert rows(incremental(spark, path, c1, end=c3), "id", "name", "_hoodie_commit_time") == [(1, "a2", c2), (2, "b", c1), (3, "c", c2)]   # c2 시점, 2 는 아직 있다
    assert rows(incremental(spark, path, str(int(c1) - 1))) == rows(incremental(spark, path, c1))


def test_cdc_query_shows_before_after_and_deletes(spark, tmp_dir):
    path = tmp_dir / "t"
    c1, c2, c3 = three_commits(spark, path, **{"hoodie.table.cdc.enabled": "true"})
    assert props(path)["hoodie.table.cdc.enabled"] == "true"
    assert props(path)["hoodie.table.cdc.supplemental.logging.mode"] == "DATA_BEFORE_AFTER"
    cdc_logs = [p for p in path.rglob("*") if p.is_file() and "-cdc" in p.name or ".cdc" in p.name]
    assert cdc_logs                                                            # 파티션 안에 CDC 로그 파일이 생긴다

    df = incremental(spark, path, "0", **{"hoodie.datasource.query.incremental.format": "cdc"})
    assert df.columns == ["op", "ts_ms", "before", "after"]
    assert dict(df.dtypes) == {"op": "string", "ts_ms": "string", "before": "string", "after": "string"}   # before/after 는 구조체가 아니라 JSON 문자열
    def parse(r):
        b, a = (json.loads(r.before) if r.before else None), (json.loads(r.after) if r.after else None)
        return (r.op, r.ts_ms, b and b["id"], a and a["id"], a and a["name"])
    events = sorted(parse(r) for r in df.collect())
    assert events == [("d", c3, 2, None, None), ("i", c1, None, 1, "a"), ("i", c1, None, 2, "b"), ("i", c2, None, 3, "c"), ("u", c2, 1, 1, "a2")]
    full = json.loads(df.filter("op = 'u'").collect()[0].after)
    assert set(full) == {"id", "name", "ts", "part"}                           # 데이터 컬럼만, 메타 컬럼은 없다
    # begin 을 c1 로 주면 c2, c3 이벤트만
    assert sorted(r.op for r in incremental(spark, path, c1, **{"hoodie.datasource.query.incremental.format": "cdc"}).collect()) == ["d", "i", "u"]


def test_cdc_not_enabled_table_rejects_cdc_query(spark, tmp_dir):
    path = tmp_dir / "t"
    three_commits(spark, path)
    with pytest.raises(Exception, match="(?i)cdc"):
        incremental(spark, path, "0", **{"hoodie.datasource.query.incremental.format": "cdc"}).collect()


def test_dataframe_time_travel(spark, tmp_dir):
    path = tmp_dir / "t"
    c1, c2, c3 = three_commits(spark, path)
    asof = lambda t: rows(spark.read.format("hudi").option("as.of.instant", t).load(str(path)))
    assert asof(c1) == [(1, "a"), (2, "b")]
    assert asof(c2) == [(1, "a2"), (2, "b"), (3, "c")]
    assert asof(str(int(c2) - 1)) == [(1, "a"), (2, "b")]                      # 중간 시각 → 그 이전 커밋 상태
    assert asof(c3) == [(1, "a2"), (3, "c")]
    assert asof(str(int(c1) - 1)) == []                                         # 첫 커밋 이전은 빈 결과 (07장과 같다)


def test_streaming_sink_and_source(spark, tmp_dir):
    """rate 소스 대신 memory 소스로 마이크로배치 2개를 Hudi 에 쓰고, 그 테이블을 스트리밍 소스로 읽는다."""
    from pyspark.sql import functions as F
    src = tmp_dir / "src_parquet"
    sink = tmp_dir / "sink"
    out = tmp_dir / "out"
    # 파일 소스: 파일 하나가 마이크로배치 하나
    spark.createDataFrame([(1, "a", 100, "p1"), (2, "b", 100, "p1")], "id int, name string, ts long, part string").coalesce(1).write.parquet(str(src / "b1"))
    stream = spark.readStream.schema("id int, name string, ts long, part string").option("maxFilesPerTrigger", "1").parquet(str(src / "*"))
    q = (stream.writeStream.format("hudi")
         .option("hoodie.table.name", "t")
         .option("hoodie.datasource.write.recordkey.field", "id")
         .option("hoodie.datasource.write.precombine.field", "ts")
         .option("hoodie.datasource.write.partitionpath.field", "part")
         .option("checkpointLocation", str(tmp_dir / "ckpt_sink"))
         .trigger(availableNow=True)
         .start(str(sink)))
    q.awaitTermination(120)
    assert len(commits(sink)) == 1
    spark.createDataFrame([(1, "a2", 200, "p1"), (3, "c", 200, "p2")], "id int, name string, ts long, part string").coalesce(1).write.parquet(str(src / "b2"))
    q = (stream.writeStream.format("hudi")
         .option("hoodie.table.name", "t").option("hoodie.datasource.write.recordkey.field", "id")
         .option("hoodie.datasource.write.precombine.field", "ts").option("hoodie.datasource.write.partitionpath.field", "part")
         .option("checkpointLocation", str(tmp_dir / "ckpt_sink")).trigger(availableNow=True).start(str(sink)))
    q.awaitTermination(120)
    assert len(commits(sink)) == 2                                              # 마이크로배치마다 커밋 하나
    assert rows(spark.read.format("hudi").load(str(sink))) == [(1, "a2"), (2, "b"), (3, "c")]

    # 스트리밍 소스: 전체 커밋을 증분으로 읽어 parquet 에 쌓는다
    reader = spark.readStream.format("hudi").load(str(sink))
    q = reader.writeStream.format("parquet").option("path", str(out)).option("checkpointLocation", str(tmp_dir / "ckpt_src")).trigger(availableNow=True).start()
    q.awaitTermination(120)
    got = sorted(tuple(r) for r in spark.read.parquet(str(out)).select("id", "name", "_hoodie_commit_time").collect())
    assert [g[:2] for g in got] == [(1, "a2"), (2, "b"), (3, "c")]              # 각 레코드의 최신 상태 (1 의 'a' 는 안 나온다)
    # 새 커밋을 더하고 다시 돌리면 체크포인트 이후 것만
    write(spark, sink, [(4, "d", 300, "p2")])
    q = reader.writeStream.format("parquet").option("path", str(out)).option("checkpointLocation", str(tmp_dir / "ckpt_src")).trigger(availableNow=True).start()
    q.awaitTermination(120)
    got2 = sorted(tuple(r) for r in spark.read.parquet(str(out)).select("id", "name").collect())
    assert got2 == [(1, "a2"), (2, "b"), (3, "c"), (4, "d")]
