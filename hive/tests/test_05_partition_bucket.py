"""notes/05-partition-bucket.md 의 증거. 파티션 = 디렉터리 + 메타스토어 항목, 버킷 = 파일 수."""
import re

import pytest
from impala.error import Error as ImpalaError

from conftest import HOST_DATA, describe_formatted, host_path, hs2_data_path, run, table_files


def partition_dirs(conn, table):
    root = host_path(describe_formatted(conn, table)["Location:"])
    return sorted(p.name for p in root.iterdir() if p.is_dir())


def test_static_partition_insert_makes_a_directory_and_keeps_value_out_of_files(conn):
    run(conn, "CREATE TABLE ev (id INT, v STRING) PARTITIONED BY (dt STRING)")
    run(conn, "INSERT INTO ev PARTITION (dt = '2024-01-01') VALUES (1, 'a'), (2, 'b')")
    assert partition_dirs(conn, "ev") == ["dt=2024-01-01"]
    (f,) = table_files(conn, "ev")
    assert f.parent.name == "dt=2024-01-01"
    assert f.read_bytes() == b"1\x01a\n2\x01b\n"                       # 파티션 열 값은 파일에 없다
    assert run(conn, "SHOW PARTITIONS ev") == [("dt=2024-01-01",)]
    assert run(conn, "SELECT dt, id FROM ev ORDER BY id") == [("2024-01-01", 1), ("2024-01-01", 2)]   # 읽을 때 디렉터리 이름에서 채운다
    assert describe_formatted(conn, "ev")["partition_columns"] == [("dt", "string")]


def test_dynamic_partition_insert_takes_value_from_last_columns(conn):
    assert run(conn, "SET hive.exec.dynamic.partition.mode") == [("hive.exec.dynamic.partition.mode=nonstrict",)]   # Hive 4 기본
    run(conn, "INSERT INTO ev PARTITION (dt) SELECT 3, 'c', '2024-01-02' UNION ALL SELECT 4, 'd', '2024-01-03'")
    assert partition_dirs(conn, "ev") == ["dt=2024-01-01", "dt=2024-01-02", "dt=2024-01-03"]
    run(conn, "SET hive.exec.dynamic.partition.mode=strict")
    with pytest.raises(ImpalaError, match="(?i)strict"):
        run(conn, "INSERT INTO ev PARTITION (dt) SELECT 5, 'e', '2024-01-04'")   # strict 면 정적 파티션이 하나는 있어야 한다


def test_files_in_a_new_directory_are_invisible_until_metastore_knows(conn):
    d = host_path(describe_formatted(conn, "ev")["Location:"]) / "dt=2024-02-01"
    d.mkdir()
    (d / "hand.txt").write_text("9\x01z\n")
    assert run(conn, "SELECT count(*) FROM ev WHERE dt = '2024-02-01'") == [(0,)]   # 디렉터리만으론 모른다
    assert run(conn, "SELECT count(*) FROM ev") == [(4,)]
    run(conn, "MSCK REPAIR TABLE ev")                                   # 디렉터리를 훑어 메타스토어에 추가
    assert ("dt=2024-02-01",) in run(conn, "SHOW PARTITIONS ev")
    assert run(conn, "SELECT id FROM ev WHERE dt = '2024-02-01'") == [(9,)]


def test_add_and_drop_partition_explicitly(conn):
    run(conn, "ALTER TABLE ev ADD PARTITION (dt = '2024-03-01')")        # 빈 디렉터리가 생긴다
    assert "dt=2024-03-01" in partition_dirs(conn, "ev")
    run(conn, "ALTER TABLE ev DROP PARTITION (dt = '2024-03-01')")
    assert "dt=2024-03-01" not in partition_dirs(conn, "ev")           # 번역된(purge) 테이블이라 디렉터리도 지운다
    run(conn, "ALTER TABLE ev DROP PARTITION (dt < '2024-01-02')")      # 비교 연산자로 여러 파티션
    assert run(conn, "SHOW PARTITIONS ev") == [("dt=2024-01-02",), ("dt=2024-01-03",), ("dt=2024-02-01",)]


def test_drop_partition_of_real_external_table_keeps_directory(conn, db):
    run(conn, f"CREATE EXTERNAL TABLE ev_ext (id INT) PARTITIONED BY (dt STRING) LOCATION '{hs2_data_path(f'custom/{db}_ev_ext')}'")
    run(conn, "INSERT INTO ev_ext PARTITION (dt = 'x') VALUES (1)")
    d = HOST_DATA / "custom" / f"{db}_ev_ext" / "dt=x"
    assert d.is_dir()
    run(conn, "ALTER TABLE ev_ext DROP PARTITION (dt = 'x')")
    assert d.is_dir() and run(conn, "SHOW PARTITIONS ev_ext") == []   # 메타데이터만 지워진다


def test_special_characters_and_null_in_partition_values(conn):
    run(conn, "INSERT INTO ev PARTITION (dt) VALUES (6, 'f', 'a/b c'), (7, 'g', NULL)")
    dirs = partition_dirs(conn, "ev")
    assert "dt=a%2Fb c" in dirs                                        # '/' 는 URL 인코딩, 공백은 그대로
    assert "dt=__HIVE_DEFAULT_PARTITION__" in dirs                      # NULL 은 기본 파티션 이름
    assert run(conn, "SELECT id FROM ev WHERE dt = 'a/b c'") == [(6,)]
    assert run(conn, "SELECT id, dt FROM ev WHERE id = 7") == [(7, "__HIVE_DEFAULT_PARTITION__")]   # 읽으면 NULL 이 아니라 그 문자열이다
    assert run(conn, "SELECT id FROM ev WHERE dt IS NULL") == []
    assert run(conn, "SELECT id FROM ev WHERE dt = '__HIVE_DEFAULT_PARTITION__'") == [(7,)]


def test_partition_pruning_reads_only_matching_directories(conn):
    def partition_paths(where):
        plan = "\n".join(r[0] for r in run(conn, f"EXPLAIN EXTENDED SELECT id FROM ev {where}"))
        return sorted(set(re.findall(r"dt=(?:2024-\d\d-\d\d|__HIVE_DEFAULT_PARTITION__|a%2Fb c)", plan)))   # Path -> Partition 항목의 디렉터리 이름
    assert len(partition_paths("")) == 5
    assert partition_paths("WHERE dt = '2024-01-02'") == ["dt=2024-01-02"]
    assert partition_paths("WHERE dt >= '2024-01-03' AND dt < '2024-03'") == ["dt=2024-01-03", "dt=2024-02-01"]
    assert partition_paths("WHERE substr(dt, 1, 4) = '2024'") == ["dt=2024-01-02", "dt=2024-01-03", "dt=2024-02-01"]   # 결정적 함수는 파티션 값에 미리 적용해 프루닝한다
    assert partition_paths("WHERE v = 'c'") == ["dt=2024-01-02", "dt=2024-01-03", "dt=2024-02-01", "dt=__HIVE_DEFAULT_PARTITION__", "dt=a%2Fb c"]  # 일반 열 필터는 다 읽는다


def test_multi_level_partition_and_typed_partition_column(conn):
    run(conn, "CREATE TABLE ev2 (id INT) PARTITIONED BY (y INT, m INT)")
    run(conn, "INSERT INTO ev2 PARTITION (y = 2024, m) VALUES (1, 1), (2, 12)")
    files = table_files(conn, "ev2")
    assert sorted(str(f.relative_to(f.parents[2])) for f in files) == ["y=2024/m=1/000000_0", "y=2024/m=12/000000_0"]
    assert run(conn, "SELECT id FROM ev2 WHERE m = '12'") == [(2,)]     # 문자열 비교도 되지만 타입은 int
    assert run(conn, "SELECT id FROM ev2 WHERE y = 2024 AND m > 1") == [(2,)]
    assert run(conn, "SHOW PARTITIONS ev2 PARTITION (m = 1)") == [("y=2024/m=1",)]


def test_bucketed_table_writes_one_file_per_bucket(conn):
    run(conn, "CREATE TABLE bk (id INT, v STRING) CLUSTERED BY (id) INTO 4 BUCKETS STORED AS ORC")
    info = describe_formatted(conn, "bk")
    assert info["Num Buckets:"] == "4" and info["Bucket Columns:"] == "[id]" and info["params"]["bucketing_version"] == "2"
    run(conn, "INSERT INTO bk SELECT pos, 'v' FROM (SELECT posexplode(split(space(99), ' ')) AS (pos, x)) s")
    files = table_files(conn, "bk")
    assert [f.name for f in files] == ["000000_0", "000001_0", "000002_0", "000003_0"]   # 버킷 번호 = 파일 이름 앞 숫자
    run(conn, "INSERT INTO bk VALUES (0, 'again')")                     # 두 번째 INSERT 는 데이터가 간 버킷에만 새 파일 (id=0 은 murmur 해시로 버킷 1)
    assert [f.name for f in table_files(conn, "bk")] == ["000000_0", "000001_0", "000001_0_copy_1", "000002_0", "000003_0"]


def test_tablesample_bucket_reads_only_that_bucket(conn):
    """bucketing_version=2 는 murmur3 해시라 id % 4 가 아니다. 버킷 N 의 행 = 파일 00000(N-1)_* 의 행."""
    import pyarrow.orc as orc
    files = table_files(conn, "bk")
    in_file = {f.name: sorted(orc.ORCFile(f).read().to_pydict()["id"]) for f in files}
    rows = sorted(r[0] for r in run(conn, "SELECT id FROM bk TABLESAMPLE (BUCKET 1 OUT OF 4 ON id)"))
    assert rows == in_file["000000_0"] and any(i % 4 != 0 for i in rows)
    rows = sorted(r[0] for r in run(conn, "SELECT id FROM bk TABLESAMPLE (BUCKET 2 OUT OF 4 ON id)"))
    assert rows == sorted(in_file["000001_0"] + in_file["000001_0_copy_1"])
    assert run(conn, "SELECT count(*) FROM bk TABLESAMPLE (BUCKET 1 OUT OF 2 ON id)") == [(len(in_file["000000_0"]) + len(in_file["000002_0"]),)]   # 4 버킷 중 1,3 번째
    (n,) = run(conn, "SELECT count(*) FROM bk TABLESAMPLE (BUCKET 1 OUT OF 4 ON rand())")[0]
    assert 10 < n < 45                                                  # rand() 면 버킷 파일을 못 쓰고 전체를 읽어 무작위 표본
