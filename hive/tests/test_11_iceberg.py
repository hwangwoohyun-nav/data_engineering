"""notes/11-iceberg.md 의 증거. Hive 4 내장 Iceberg: 메타데이터 테이블, MOR/COW, 타임 트래블, 브랜치, 진화, 인플레이스 마이그레이션, pyiceberg."""
import json
from pathlib import Path

import pytest
from impala.error import Error as ImpalaError
from pymetastore.hive_metastore import ttypes as T
from pymetastore.metastore import HMS

from conftest import HMS_PORT, HOST, HOST_DATA, describe_formatted, host_path, run


@pytest.fixture(scope="module")
def loc(db):
    """호스트와 HS2 가 같은 문자열로 보는 경로 (docker 모드는 compose 가 같은 경로로 마운트). pyiceberg 가 호스트에서 읽는다."""
    def _loc(name):
        return str(HOST_DATA / "custom" / db / name)
    return _loc


def metadata(conn, table):
    ml = describe_formatted(conn, table)["params"]["metadata_location"]
    return ml, json.loads(host_path(ml).read_text())


def test_create_iceberg_table_layout(conn, db, loc):
    run(conn, f"CREATE TABLE ice (id INT, v STRING) PARTITIONED BY (dt STRING) STORED BY ICEBERG LOCATION '{loc('ice')}'")
    run(conn, "INSERT INTO ice VALUES (1, 'a', '2024-01-01'), (2, 'b', '2024-01-02')")
    info = describe_formatted(conn, "ice")
    assert info["Table Type:"] == "EXTERNAL_TABLE"                                                       # Iceberg 는 늘 EXTERNAL (ACID 는 Iceberg 가 담당)
    assert info["SerDe Library:"] == "org.apache.iceberg.mr.hive.HiveIcebergSerDe"
    p = info["params"]
    assert p["table_type"] == "ICEBERG" and p["format-version"] == "2" and p["storage_handler"].endswith("HiveIcebergStorageHandler")
    assert p["write.update.mode"] == "merge-on-read" and p["write.delete.mode"] == "merge-on-read"        # Hive 4 기본은 MOR
    assert p["metadata_location"].startswith("file:" + loc("ice") + "/metadata/0000")
    root = Path(loc("ice"))
    assert sorted(d.name for d in root.iterdir() if d.is_dir()) == ["data", "metadata", "stats", "temp"]   # stats: Hive 열 통계(puffin), temp: 쓰기 중간 파일
    assert sorted(d.name for d in (root / "data").iterdir()) == ["dt=2024-01-01", "dt=2024-01-02"]       # Hive 식 k=v 디렉터리
    assert [f.suffix for f in (root / "data" / "dt=2024-01-01").iterdir() if not f.name.startswith(".")] == [".parquet"]
    assert run(conn, "SELECT * FROM ice ORDER BY id") == [(1, "a", "2024-01-01"), (2, "b", "2024-01-02")]
    assert "# Partition Transform Information" in [r[0] for r in run(conn, "DESCRIBE FORMATTED ice")]


def test_metadata_tables(conn, db):
    snaps = run(conn, f"SELECT snapshot_id, parent_id, operation FROM {db}.ice.snapshots")
    assert len(snaps) == 1 and snaps[0][1] is None and snaps[0][2] == "append"
    files = run(conn, f"SELECT content, file_format, `partition`, record_count FROM {db}.ice.files ORDER BY `partition`")   # partition 은 예약어
    assert files == [(0, "PARQUET", '{"dt":"2024-01-01"}', 1), (0, "PARQUET", '{"dt":"2024-01-02"}', 1)]
    assert run(conn, f"SELECT count(*) FROM {db}.ice.manifests") == [(1,)]
    assert run(conn, f"SELECT name, type FROM {db}.ice.refs") == [("main", "BRANCH")]
    with pytest.raises(Exception):
        run(conn, f"SELECT made_current_at FROM {db}.ice.history")                                       # impyla 가 timestamp with local tz 를 못 받는다
    hist = run(conn, f"SELECT cast(made_current_at AS string), snapshot_id, is_current_ancestor FROM {db}.ice.history")
    assert hist[0][0].endswith(" GMT") and hist[0][1] == snaps[0][0] and hist[0][2] is True
    assert run(conn, f"SELECT count(*) FROM {db}.ice.metadata_log_entries")[0][0] >= 2                  # 생성 + INSERT (+ 통계 커밋)


def test_update_delete_merge_on_read_then_copy_on_write(conn, db):
    run(conn, "UPDATE ice SET v = 'z' WHERE id = 1")
    assert run(conn, "SELECT v FROM ice WHERE id = 1") == [("z",)]
    deletes = run(conn, f"SELECT content, file_path, record_count FROM {db}.ice.delete_files")
    assert len(deletes) == 1 and deletes[0][0] == 1 and deletes[0][1].endswith("-pos-deletes.parquet")  # MOR: position delete 파일 + 새 데이터 파일
    assert run(conn, f"SELECT count(*) FROM {db}.ice.files WHERE content = 0") == [(3,)]                # 옛 파일은 그대로 남는다
    assert run(conn, f"SELECT operation FROM {db}.ice.snapshots ORDER BY committed_at") == [("append",), ("overwrite",)]

    run(conn, "ALTER TABLE ice SET TBLPROPERTIES ('write.update.mode' = 'copy-on-write', 'write.delete.mode' = 'copy-on-write')")
    run(conn, "DELETE FROM ice WHERE id = 2")
    assert run(conn, f"SELECT count(*) FROM {db}.ice.delete_files") == [(1,)]                           # COW: delete 파일이 늘지 않고
    assert run(conn, f"SELECT count(*) FROM {db}.ice.files WHERE content = 0") == [(2,)]                # 파티션 파일을 다시 써서 교체
    assert run(conn, "SELECT * FROM ice ORDER BY id") == [(1, "z", "2024-01-01")]


def test_time_travel_and_rollback(conn, db):
    snaps = [r[0] for r in run(conn, f"SELECT snapshot_id FROM {db}.ice.snapshots ORDER BY committed_at")]
    assert len(snaps) == 3
    assert run(conn, f"SELECT * FROM ice FOR SYSTEM_VERSION AS OF {snaps[0]} ORDER BY id") == [(1, "a", "2024-01-01"), (2, "b", "2024-01-02")]
    assert run(conn, f"SELECT * FROM ice FOR SYSTEM_VERSION AS OF {snaps[1]} ORDER BY id") == [(1, "z", "2024-01-01"), (2, "b", "2024-01-02")]
    assert run(conn, "SELECT * FROM ice FOR SYSTEM_TIME AS OF '2030-01-01 00:00:00'") == [(1, "z", "2024-01-01")]   # 미래 = 현재
    with pytest.raises(ImpalaError, match="(?i)snapshot"):
        run(conn, "SELECT * FROM ice FOR SYSTEM_TIME AS OF '2000-01-01 00:00:00'")                     # 첫 스냅샷 이전
    run(conn, f"ALTER TABLE ice EXECUTE ROLLBACK({snaps[0]})")
    assert run(conn, "SELECT * FROM ice ORDER BY id") == [(1, "a", "2024-01-01"), (2, "b", "2024-01-02")]
    assert run(conn, f"SELECT count(*) FROM {db}.ice.snapshots") == [(3,)]                              # 스냅샷은 안 지워진다 (포인터만 이동)
    assert run(conn, f"SELECT snapshot_id, is_current_ancestor FROM {db}.ice.history ORDER BY made_current_at")[-1] == (snaps[0], True)


def test_branches_and_tags(conn, db):
    run(conn, "ALTER TABLE ice CREATE TAG before_branch")
    run(conn, "ALTER TABLE ice CREATE BRANCH b1")
    run(conn, f"INSERT INTO {db}.ice.branch_b1 VALUES (9, 'nine', '2024-01-09')")                       # 브랜치 쓰기는 db.table.branch_<이름>
    with pytest.raises(ImpalaError, match="Table not found branch_b1"):
        run(conn, "INSERT INTO ice.branch_b1 VALUES (9, 'nine', '2024-01-09')")                         # db 없이는 ice 를 db 로 본다
    assert run(conn, "SELECT count(*) FROM ice") == [(2,)]                                               # main 은 그대로
    assert run(conn, f"SELECT id FROM {db}.ice.branch_b1 ORDER BY id") == [(1,), (2,), (9,)]
    assert run(conn, "SELECT id FROM ice FOR SYSTEM_VERSION AS OF 'b1' ORDER BY id") == [(1,), (2,), (9,)]
    assert run(conn, "SELECT count(*) FROM ice FOR SYSTEM_VERSION AS OF 'before_branch'") == [(2,)]
    refs = dict((r[0], r[1]) for r in run(conn, f"SELECT name, type FROM {db}.ice.refs"))
    assert refs == {"main": "BRANCH", "b1": "BRANCH", "before_branch": "TAG"}
    run(conn, "ALTER TABLE ice DROP BRANCH b1")
    run(conn, "ALTER TABLE ice DROP TAG before_branch")
    assert run(conn, f"SELECT name FROM {db}.ice.refs") == [("main",)]


def test_partition_and_schema_evolution(conn, db, loc):
    run(conn, "ALTER TABLE ice SET PARTITION SPEC (dt, bucket(4, id))")
    run(conn, "INSERT INTO ice VALUES (5, 'e', '2024-01-05')")
    paths = [r[0] for r in run(conn, f"SELECT file_path FROM {db}.ice.files")]
    assert any("/dt=2024-01-05/id_bucket_4=" in p for p in paths) and any(p.endswith(".parquet") and "/dt=2024-01-01/" in p and "id_bucket" not in p for p in paths)   # 옛 파일은 옛 레이아웃
    assert run(conn, "SELECT id FROM ice WHERE dt = '2024-01-05'") == [(5,)]
    specs = run(conn, "DESCRIBE FORMATTED ice")
    assert ("id", "BUCKET[4]", None) in [tuple(r) for r in specs] and ("dt", "IDENTITY", None) in [tuple(r) for r in specs]

    run(conn, "ALTER TABLE ice ADD COLUMNS (extra INT)")
    run(conn, "ALTER TABLE ice CHANGE COLUMN v label STRING")                                            # 이름 변경도 id 기반이라 옛 파일을 다시 읽을 수 있다
    assert run(conn, "SELECT id, label, extra FROM ice ORDER BY id") == [(1, "a", None), (2, "b", None), (5, "e", None)]
    _, md = metadata(conn, "ice")
    assert [f["name"] for f in md["schemas"][-1]["fields"]] == ["id", "label", "dt", "extra"] and md["schemas"][-1]["fields"][1]["id"] == 2
    assert len(md["partition-specs"]) == 2 and len(md["schemas"]) >= 2                                   # 메타데이터에 이력이 남는다


def test_convert_to_iceberg_keeps_files_in_place(conn, db, loc):
    run(conn, f"CREATE TABLE plain (id INT, v STRING) STORED AS PARQUET LOCATION '{loc('plain')}'")
    run(conn, "INSERT INTO plain VALUES (1, 'a')")
    before = sorted(f.name for f in Path(loc("plain")).iterdir() if not f.name.startswith("."))
    assert before == ["000000_0"]
    run(conn, "ALTER TABLE plain CONVERT TO ICEBERG")
    p = describe_formatted(conn, "plain")["params"]
    assert p["table_type"] == "ICEBERG" and p["MIGRATED_TO_ICEBERG"] == "true" and p["write.format.default"] == "parquet"
    assert run(conn, f"SELECT file_path FROM {db}.plain.files") == [("file:" + loc("plain") + "/000000_0",)]   # 원래 파일을 그대로 가리킨다 (복사 없음)
    assert sorted(f.name for f in Path(loc("plain")).iterdir() if not f.name.startswith(".")) == ["000000_0", "metadata"]
    mapping = json.loads(p["schema.name-mapping.default"].replace('\\"', '"').replace("\\n", ""))     # DESCRIBE 는 따옴표를 이스케이프해 보여 준다
    assert mapping[0] == {"field-id": 1, "names": ["id"]}                                                  # 옛 파일에는 field id 가 없어 이름 매핑으로 읽는다
    run(conn, "INSERT INTO plain VALUES (2, 'b')")
    assert sorted(run(conn, "SELECT * FROM plain")) == [(1, "a"), (2, "b")]
    assert run(conn, f"SELECT count(*) FROM {db}.plain.files") == [(2,)]
    with pytest.raises(ImpalaError):
        run(conn, "ALTER TABLE plain CONVERT TO ICEBERG")                                                # 두 번은 안 된다


def test_pyiceberg_cannot_use_hms4_catalog_but_can_read_metadata_file(conn, db, loc):
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import ValidationError
    from pyiceberg.table import StaticTable
    from thrift.Thrift import TApplicationException

    cat = load_catalog("hms", **{"type": "hive", "uri": f"thrift://{HOST}:{HMS_PORT}"})
    assert (db,) in cat.list_namespaces()
    with pytest.raises(TApplicationException, match="Invalid method name: 'get_table'"):
        cat.load_table(f"{db}.ice")                                                                      # pyiceberg 0.12 는 Hive 4.2 HMS 가 없앤 Thrift 메서드를 쓴다

    with HMS.create(HOST, HMS_PORT) as hms:                                                             # 그래서 metadata_location 만 HMS 에서 얻고
        ml = hms.client.get_table_req(T.GetTableRequest(dbName=db, tblName="ice")).table.parameters["metadata_location"]
    with pytest.raises(ValidationError, match="ColumnStatisticsObj"):
        StaticTable.from_metadata(ml)                                                                    # Hive 가 넣은 열 통계 blob 타입을 pyiceberg 가 모른다

    run(conn, "SET hive.iceberg.stats.source=metastore")                                                 # 통계를 Iceberg 메타데이터 대신 HMS 에 두면
    run(conn, f"CREATE TABLE ice2 (id INT, v STRING) STORED BY ICEBERG LOCATION '{loc('ice2')}'")
    run(conn, "INSERT INTO ice2 VALUES (1, 'a'), (2, 'b')")
    ml, md = metadata(conn, "ice2")
    assert md.get("statistics", []) == []
    t = StaticTable.from_metadata(ml)
    assert t.metadata.format_version == 2 and sorted(t.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]
    assert [f.name for f in t.schema().fields] == ["id", "v"]


def test_expire_snapshots(conn, db):
    before = run(conn, f"SELECT count(*) FROM {db}.ice.snapshots")[0][0]
    assert before >= 3
    run(conn, "ALTER TABLE ice EXECUTE EXPIRE_SNAPSHOTS('2030-01-01 00:00:00')")
    assert run(conn, f"SELECT count(*) FROM {db}.ice.snapshots")[0][0] < before                         # 현재 스냅샷(과 참조된 것)만 남는다
    with pytest.raises(ImpalaError):
        run(conn, "SELECT * FROM ice FOR SYSTEM_VERSION AS OF 1")
