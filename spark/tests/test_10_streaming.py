"""notes/10-streaming.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import json
import os
from datetime import datetime

import pytest
from pyspark.errors import AnalysisException, IllegalArgumentException
from pyspark.sql import functions as F

SCHEMA = "user STRING, amount INT, ts TIMESTAMP"


def write_batch(src_dir, name, rows, mtime):
    """JSON Lines 파일 하나 = 소스 입력 한 덩어리. mtime 으로 처리 순서를 고정한다."""
    src_dir.mkdir(exist_ok=True)
    path = src_dir / f"{name}.json"
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    os.utime(path, (mtime, mtime))
    return path


def run_available_now(stream_df, name, output_mode="append", checkpoint=None, max_files=None):
    """availableNow: 지금 있는 입력을 다 처리하고 스스로 끝난다. 테스트가 결정적으로 끝나는 이유."""
    writer = stream_df.writeStream.format("memory").queryName(name).outputMode(output_mode).trigger(availableNow=True)
    if checkpoint:
        writer = writer.option("checkpointLocation", str(checkpoint))
    q = writer.start()
    q.awaitTermination()
    return q


def test_streaming_dataframe_needs_schema_and_cannot_run_batch_actions(spark, tmp_path):
    src = tmp_path / "src"
    write_batch(src, "a", [{"user": "kim", "amount": 1, "ts": "2024-01-01T10:00:00"}], 1_700_000_000)
    with pytest.raises(IllegalArgumentException, match="Schema must be specified"):
        spark.readStream.json(str(src))                               # 스트리밍 소스는 스키마 추론을 안 한다 (기본)
    stream = spark.readStream.schema(SCHEMA).json(str(src))
    assert stream.isStreaming and not spark.read.schema(SCHEMA).json(str(src)).isStreaming
    with pytest.raises(AnalysisException, match="writeStream.start"):
        stream.count()                                               # 배치 action 금지
    with pytest.raises(AnalysisException, match="CALL_ON_STREAMING_DATASET_UNSUPPORTED"):
        stream.write.parquet(str(tmp_path / "x"))                    # 배치 writer 도 금지
    assert stream.filter("amount > 0").select("user").isStreaming    # 변환은 똑같이 lazy 하게 쌓인다


def test_file_source_with_checkpoint_processes_each_file_once(spark, tmp_path):
    src, ckpt, out = tmp_path / "src", tmp_path / "ckpt", tmp_path / "out"
    write_batch(src, "b1", [{"user": "kim", "amount": 10, "ts": "2024-01-01T10:00:00"},
                            {"user": "lee", "amount": 5, "ts": "2024-01-01T10:01:00"}], 1_700_000_000)
    stream = spark.readStream.schema(SCHEMA).json(str(src)).select("user", "amount")

    def run_to_parquet():
        q = (stream.writeStream.format("parquet").option("path", str(out)).option("checkpointLocation", str(ckpt))
             .trigger(availableNow=True).start())
        q.awaitTermination()
        return sum(p["numInputRows"] for p in q.recentProgress)

    assert run_to_parquet() == 2
    assert spark.read.parquet(str(out)).count() == 2
    assert (ckpt / "sources" / "0").is_dir() and (ckpt / "offsets").is_dir()   # 어디까지 읽었는지 기록
    assert (out / "_spark_metadata").is_dir()                         # 파일 싱크도 자기 커밋 로그를 둔다 (부분 쓰기 격리)

    write_batch(src, "b2", [{"user": "park", "amount": 7, "ts": "2024-01-01T10:02:00"}], 1_700_000_100)
    assert run_to_parquet() == 1                                      # 같은 체크포인트: 새 파일만 처리 (b1 은 다시 안 읽는다)
    assert spark.read.parquet(str(out)).count() == 3
    assert run_to_parquet() == 0                                      # 새 입력이 없으면 아무것도 안 한다

    with pytest.raises(AnalysisException, match="does not support recovering from checkpoint"):
        run_available_now(stream, "fresh", checkpoint=ckpt)
    run_available_now(stream, "fresh")                                # 체크포인트 없음: 처음부터 전부
    assert spark.table("fresh").count() == 3


def test_output_modes_and_aggregation_constraints(spark, tmp_path):
    src = tmp_path / "src"
    write_batch(src, "c1", [{"user": "kim", "amount": 10, "ts": "2024-01-01T10:00:00"},
                            {"user": "kim", "amount": 5, "ts": "2024-01-01T10:01:00"},
                            {"user": "lee", "amount": 1, "ts": "2024-01-01T10:02:00"}], 1_700_000_000)
    stream = spark.readStream.schema(SCHEMA).json(str(src))
    totals = stream.groupBy("user").agg(F.sum("amount").alias("total"))

    with pytest.raises(AnalysisException, match="watermark"):
        run_available_now(totals, "agg_append", "append")            # 집계 + append 는 워터마크 없이는 불가 (언제 확정할지 모르니까)
    run_available_now(totals, "agg_complete", "complete")            # complete: 매번 전체 결과 테이블
    assert {r.user: r.total for r in spark.table("agg_complete").collect()} == {"kim": 15, "lee": 1}
    run_available_now(totals, "agg_update", "update")                # update: 바뀐 행만
    assert {r.user: r.total for r in spark.table("agg_update").collect()} == {"kim": 15, "lee": 1}

    with pytest.raises(AnalysisException):
        run_available_now(stream.select("user"), "proj_complete", "complete")   # 집계 없는 쿼리는 complete 불가


def test_watermark_closes_windows_and_drops_late_rows(spark, tmp_path):
    src = tmp_path / "src"
    t0 = 1_700_000_000
    write_batch(src, "w1", [{"user": "a", "amount": 1, "ts": "2024-01-01T10:01:00"},
                            {"user": "b", "amount": 1, "ts": "2024-01-01T10:02:00"}], t0)
    write_batch(src, "w2", [{"user": "c", "amount": 1, "ts": "2024-01-01T10:30:00"}], t0 + 10)      # 이 배치 뒤 워터마크 → 10:20
    write_batch(src, "w3", [{"user": "d", "amount": 1, "ts": "2024-01-01T10:50:00"}], t0 + 20)      # 10:20 적용(10:00 창 확정), 뒤 → 10:40
    write_batch(src, "w4", [{"user": "late", "amount": 1, "ts": "2024-01-01T10:03:00"},          # 10:00 창은 이미 닫혔다 → 폐기
                            {"user": "e", "amount": 1, "ts": "2024-01-01T11:00:00"}], t0 + 30)      # 10:40 적용(10:30 창 확정), 뒤 → 10:50

    stream = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(str(src))        # 파일 하나 = 마이크로배치 하나
    windowed = (stream.withWatermark("ts", "10 minutes")
                .groupBy(F.window("ts", "5 minutes").alias("w")).agg(F.count("*").alias("n")))
    q = run_available_now(windowed, "windows", "append")

    out = {r.w.start.strftime("%H:%M"): r.n for r in spark.table("windows").collect()}
    assert out == {"10:00": 2, "10:30": 1}                           # 확정된 창만 나온다. 10:50/11:00 창은 아직 열려 있다
    progress = q.recentProgress
    assert [p["numInputRows"] for p in progress][:4] == [2, 1, 1, 2]  # 파일 하나 = 배치 하나 (+ 마지막 빈 배치)
    watermarks = [p["eventTime"]["watermark"] for p in progress]
    assert watermarks[0] == "1970-01-01T00:00:00.000Z"                # 첫 배치는 워터마크 없음
    assert watermarks[2].endswith("01:20:00.000Z")                    # 배치 2 에 적용된 워터마크 = 배치 1 의 max(10:30) − 10분 (UTC 표기)
    dropped = [op.get("numRowsDroppedByWatermark", 0) for p in progress for op in p["stateOperators"]]
    assert sum(dropped) == 1 and dropped[3] == 1                      # 늦은 행은 배치 3 에서 버려졌다


def test_stream_static_join_and_foreach_batch(spark, tmp_path):
    src = tmp_path / "src"
    write_batch(src, "j1", [{"user": "kim", "amount": 3, "ts": "2024-01-01T10:00:00"},
                            {"user": "zzz", "amount": 4, "ts": "2024-01-01T10:00:00"}], 1_700_000_000)
    users = spark.createDataFrame([("kim", "seoul")], "user STRING, city STRING")      # 정적 DataFrame
    stream = spark.readStream.schema(SCHEMA).json(str(src))
    enriched = stream.join(users, "user", "left")
    assert enriched.isStreaming
    run_available_now(enriched.select("user", "city"), "joined")
    assert {r.user: r.city for r in spark.table("joined").collect()} == {"kim": "seoul", "zzz": None}

    seen = []
    out = tmp_path / "out"

    def sink(batch_df, batch_id):                                     # 배치 DataFrame 은 일반 DataFrame: 아무 데나 쓸 수 있다
        seen.append((batch_id, batch_df.count()))
        batch_df.write.mode("append").parquet(str(out))

    q = (stream.writeStream.foreachBatch(sink).option("checkpointLocation", str(tmp_path / "ckpt"))
         .trigger(availableNow=True).start())
    q.awaitTermination()
    assert seen == [(0, 2)]
    assert spark.read.parquet(str(out)).count() == 2
