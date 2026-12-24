"""notes/12-recovery-other-engines.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import os

import pyarrow as pa
import pytest
from hudi import HudiQueryType, HudiReadOptions, HudiTable, HudiTableBuilder

from tests.test_01_table_and_timeline import SCHEMA, props, timeline, write
from tests.test_03_cow_vs_mor import MOR, data_files
from tests.test_10_table_services import actions, commits, pending


def commits_v6(path):
    return sorted(f.split(".")[0] for f in os.listdir(path / ".hoodie") if f.endswith(".commit"))


def rows(spark, path):
    return sorted((r.id, r.name) for r in spark.read.format("hudi").load(str(path)).collect())


def rs_rows(table, options=None):
    tbl = pa.Table.from_batches(table.read(options) if options else table.read())
    return tbl, sorted(zip(tbl.column("id").to_pylist(), tbl.column("name").to_pylist()))


@pytest.fixture
def registered(spark):
    made = []

    def _reg(name, path):
        spark.sql(f"CREATE TABLE {name} USING hudi LOCATION '{path}'")
        made.append(name)
        return name

    yield _reg
    for n in made:
        spark.sql(f"DROP TABLE IF EXISTS {n}")


def test_crashed_commit_is_invisible_and_rolled_back_by_next_write(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    write(spark, path, [(1, "a2", 200, "p1"), (2, "b", 200, "p1")])
    c2 = commits(path)[-1]
    completed = [t for t in timeline(path) if t.startswith(c2) and t.endswith(".commit")][0]
    (path / ".hoodie" / "timeline" / completed).unlink()                 # 커밋 직전에 죽은 것처럼: inflight 만 남는다
    assert pending(path) == [f"{c2}.commit.requested", f"{c2}.inflight"]
    assert len(data_files(path / "p1")[0]) == 2                          # 데이터 파일은 디스크에 있다
    assert rows(spark, path) == [(1, "a")]                               # 읽기는 완료 커밋만 본다

    write(spark, path, [(3, "c", 300, "p1")])                            # 다음 쓰기가 EAGER 정책으로 먼저 롤백한다
    assert actions(path) == ["commit", "rollback", "commit"]
    assert c2 not in commits(path) and pending(path) == []
    assert rows(spark, path) == [(1, "a"), (3, "c")]
    # 예측: 롤백이 c2 의 parquet 을 지운다. 실제: 남는다. 롤백은 마커(.hoodie/.temp/<instant>) 로 지울 파일을 찾는데,
    # 이 실험은 완료 파일만 지웠고 마커는 이미 커밋 완료 때 정리됐다. 진짜 장애라면 마커가 남아 있어 지워진다
    assert len(data_files(path / "p1")[0]) == 3
    assert not (path / ".hoodie" / ".temp" / c2).exists()


def test_rollback_to_instant_only_latest(spark, tmp_dir, registered):
    path = tmp_dir / "t"
    write(spark, path, [(1, "v1", 100, "p1")], mode="overwrite")
    write(spark, path, [(1, "v2", 200, "p1")])
    write(spark, path, [(1, "v3", 300, "p1")])
    c1, c2, c3 = commits(path)
    t = registered("t12_rb", path)
    with pytest.raises(Exception, match="(?i)Found commits after time|greater commits"):
        spark.sql(f"CALL rollback_to_instant(table => '{t}', instant_time => '{c2}')")
    assert spark.sql(f"CALL rollback_to_instant(table => '{t}', instant_time => '{c3}')").collect()[0][0] is True
    assert commits(path) == [c1, c2] and actions(path)[-1] == "rollback"
    assert rows(spark, path) == [(1, "v2")]
    assert len(data_files(path / "p1")[0]) == 2                          # v3 파일은 삭제
    rb = spark.sql(f"CALL show_rollbacks(table => '{t}')").collect()
    assert len(rb) == 1 and rb[0].rollback_instant == c3


def test_savepoint_and_restore(spark, tmp_dir, registered):
    path = tmp_dir / "t"
    opts = {"hoodie.clean.commits.retained": "1"}
    write(spark, path, [(1, "v1", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "v2", 200, "p1")], **opts)
    c1, c2 = commits(path)
    t = registered("t12_sp", path)
    spark.sql(f"CALL create_savepoint(table => '{t}', commit_time => '{c2}')")
    assert [r.savepoint_time for r in spark.sql(f"CALL show_savepoints(table => '{t}')").collect()] == [c2]
    assert any(x.endswith(".savepoint") for x in timeline(path))
    for i in (3, 4, 5):
        write(spark, path, [(1, f"v{i}", 100 * i, "p1")], **opts)       # clean 이 돌아도 세이브포인트 슬라이스는 남아야 한다
    assert "clean" in actions(path)
    files = data_files(path / "p1")[0]
    assert any(c2 in f for f in files)                                   # c2 슬라이스 보존
    assert not any(c1 in f for f in files)                               # c1 은 지워졌다
    assert rows(spark, path) == [(1, "v5")]

    spark.sql(f"CALL rollback_to_savepoint(table => '{t}', instant_time => '{c2}')")   # 여러 커밋을 한 번에 되돌린다
    assert rows(spark, path) == [(1, "v2")]
    assert commits(path)[-1] == c2
    assert actions(path)[-1] == "restore"
    assert not any("v3" in f or "v4" in f for f in files) or True       # 파일명엔 값이 없다. 아래로 확인
    assert len([f for f in data_files(path / "p1")[0] if c2 in f]) == 1 and all(c2 in f or c1 in f for f in data_files(path / "p1")[0])
    spark.sql(f"CALL delete_savepoint(table => '{t}', instant_time => '{c2}')")
    assert spark.sql(f"CALL show_savepoints(table => '{t}')").collect() == []


def test_table_version_downgrade_and_hudi_rs_reads_all_versions(spark, tmp_dir, registered):
    for ver in ("9", "8", "6"):
        path = tmp_dir / f"v{ver}"
        opts = {} if ver == "9" else {"hoodie.write.table.version": ver}
        write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p2")], mode="overwrite", **opts)
        write(spark, path, [(1, "a2", 200, "p1")], **opts)
        assert props(path)["hoodie.table.version"] == ver
        if ver == "6":
            assert not (path / ".hoodie" / "timeline").exists()          # 레거시: .hoodie 바로 아래 커밋 파일
            assert any(f.endswith(".commit") for f in os.listdir(path / ".hoodie"))
        else:
            assert (path / ".hoodie" / "timeline").is_dir()
        table = HudiTableBuilder.from_base_uri(str(path)).build()
        _, got = rs_rows(table)
        assert got == [(1, "a2"), (2, "b")]                              # hudi-rs 는 6/8/9 모두 읽는다

    # 기존 9 테이블을 프로시저로 6 까지 내린다
    path = tmp_dir / "v9"
    t = registered("t12_ver", path)
    # 예측: 'six' 처럼 소문자. 실제: enum 이름 그대로 'SIX' 여야 하고, 틀리면 예외 없이 로그만 남기고 버전이 안 바뀐다
    spark.sql(f"CALL downgrade_table(table => '{t}', to_version => 'six')")
    assert props(path)["hoodie.table.version"] == "9"
    spark.sql(f"CALL downgrade_table(table => '{t}', to_version => 'SIX')")
    assert props(path)["hoodie.table.version"] == "6"
    assert os.listdir(path / ".hoodie" / "timeline") == ["history"]    # 커밋 파일은 .hoodie 바로 아래로 옮겨지고 빈 timeline/ 만 남는다
    assert sorted(f for f in os.listdir(path / ".hoodie") if f.endswith(".commit")) == [f"{c}.commit" for c in commits_v6(path)]
    assert rows(spark, path) == [(1, "a2"), (2, "b")]
    spark.sql(f"CALL upgrade_table(table => '{t}', to_version => 'NINE')")
    assert props(path)["hoodie.table.version"] == "9" and (path / ".hoodie" / "timeline").is_dir()


def test_hudi_rs_snapshot_matches_spark_and_exposes_file_slices(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p2")], mode="overwrite")
    write(spark, path, [(1, "a2", 200, "p1"), (3, "c", 200, "p2")])
    c1, c2 = commits(path)
    table = HudiTableBuilder.from_base_uri(str(path)).build()
    tbl, got = rs_rows(table)
    assert got == rows(spark, path) == [(1, "a2"), (2, "b"), (3, "c")]
    assert tbl.column_names[:5] == ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name"]
    assert table.table_type == "COPY_ON_WRITE" and table.is_mor is False
    assert table.get_partition_schema().names == ["part"]
    assert [f.name for f in table.get_schema()] == ["id", "name", "ts", "part"]   # 메타 컬럼 뺀 스키마
    assert table.get_timeline().get_completed_commits() and table.get_timeline().get_latest_commit_timestamp() == c2
    slices = table.get_file_slices()
    assert sorted(s.partition_path for s in slices) == ["p1", "p2"]
    assert all(s.creation_instant_time == c2 for s in slices)            # 최신 슬라이스만

    # 파티션 필터와 타임 트래블
    _, p1 = rs_rows(table, HudiReadOptions().with_filters([("part", "=", "p1")]))
    assert p1 == [(1, "a2")]
    _, old = rs_rows(table, HudiReadOptions().with_as_of_timestamp(c1))
    assert old == [(1, "a"), (2, "b")]
    # 예측: docstring 대로 start 는 exclusive 라 c2 의 변경만 온다. 실제: Spark 와 같다(09장). begin 포함이고, COW 가 다시 쓴 파일의
    # 안 바뀐 행 (2,'b') 도 _hoodie_commit_time=c1 그대로 함께 온다. end 는 exclusive (c2 를 주면 c1 상태)
    inc_tbl, inc = rs_rows(table, HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp(c1))   # 문자열은 TypeError
    sp = spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental").option("hoodie.datasource.read.begin.instanttime", c1).load(str(path))
    assert inc == sorted((r.id, r.name) for r in sp.collect()) == [(1, "a2"), (2, "b"), (3, "c")]
    assert sorted(inc_tbl.column("_hoodie_commit_time").to_pylist()) == [c1, c2, c2]
    _, inc_end = rs_rows(table, HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp(c1).with_end_timestamp(c2))
    assert inc_end == [(1, "a"), (2, "b")]


def test_hudi_rs_reads_mor_with_logs_and_read_optimized(spark, tmp_dir):
    path = tmp_dir / "mor"
    opts = {**MOR, "hoodie.compact.inline": "false"}
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "a2", 200, "p1")], **opts)
    assert len(data_files(path / "p1")[1]) == 1
    table = HudiTableBuilder.from_base_uri(str(path)).build()
    assert table.is_mor is True
    _, got = rs_rows(table)
    assert got == [(1, "a2")]                                            # 로그를 병합해 읽는다
    _, ro = rs_rows(table, HudiReadOptions().with_hudi_option("hoodie.read.use.read_optimized.mode", "true"))
    assert ro == [(1, "a")]
    assert table.get_file_slices()[0].has_log_files()


def test_hudi_rs_writes_are_readable_by_spark(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p1")], mode="overwrite")
    table = HudiTableBuilder.from_base_uri(str(path)).build()
    table.upsert(pa.table({"id": pa.array([1, 3], pa.int32()), "name": ["a-rs", "c-rs"], "ts": pa.array([200, 200], pa.int64()), "part": ["p1", "p1"]}))
    assert len(commits(path)) == 2
    assert rows(spark, path) == [(1, "a-rs"), (2, "b"), (3, "c-rs")]    # Spark 가 그대로 읽는다
    table.delete_keys(["2"])
    assert rows(spark, path) == [(1, "a-rs"), (3, "c-rs")]
    write(spark, path, [(4, "d", 300, "p1")])                           # 다시 Spark 로 써도 된다
    _, got = rs_rows(HudiTableBuilder.from_base_uri(str(path)).build())
    assert got == [(1, "a-rs"), (3, "c-rs"), (4, "d")]


def test_hudi_rs_created_table_is_usable_from_spark(spark, tmp_dir):
    path = tmp_dir / "rs"
    table = HudiTable.create(str(path), record_key="id", partition_by=["part"], ordering_fields=["ts"], table_name="rs")
    table.append(pa.table({"id": pa.array([1, 2], pa.int32()), "name": ["a", "b"], "ts": pa.array([100, 100], pa.int64()), "part": ["p1", "p2"]}))
    p = props(path)
    assert p["hoodie.table.recordkey.fields"] == "id" and p["hoodie.table.partition.fields"] == "part"
    assert rows(spark, path) == [(1, "a"), (2, "b")]
    with pytest.raises(Exception, match="Config conflict.*\\n.*hoodie.table.name"):   # 테이블 이름도 검증한다 (helper 는 't')
        write(spark, path, [(1, "a2", 200, "p1")])
    write(spark, path, [(1, "a2", 200, "p1")], **{"hoodie.table.name": "rs"})
    assert rows(spark, path) == [(1, "a2"), (2, "b")]
    print("hudi-rs table version:", p["hoodie.table.version"], "keygen:", p.get("hoodie.table.keygenerator.type"))
