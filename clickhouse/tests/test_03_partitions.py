"""notes/03-partitions.md 의 증거. PARTITION BY 가 파트를 어떻게 나누고(프루닝, 머지 경계) 파티션 단위 조작이 무엇을 하는지 본다."""
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, parts, q, q1, rows, run


def read_rows(ch, sql, **settings):
    return int(run(ch, sql, **settings).summary["read_rows"])


@pytest.fixture(scope="module")
def ev(ch, db):
    """90초 간격 9만 행 = 2024-01 ~ 2024-04, 월 파티션, 정렬 키는 (site, uid) (ts 는 정렬 키에 없다)."""
    cmd(ch, "CREATE TABLE ev (ts DateTime, site UInt8, uid UInt32, v UInt32) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY (site, uid)")
    cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-01') + number * 90, number % 3, number % 1000, number FROM numbers(90000)", max_insert_threads=1)
    return "ev"


def test_one_insert_makes_one_part_per_partition(ch, db, ev):
    ps = parts(ch, db, "ev")
    assert [(p["name"], p["partition"], p["rows"]) for p in ps] == [("202401_1_1_0", "202401", 29760), ("202402_2_2_0", "202402", 27840),
                                                                    ("202403_3_3_0", "202403", 29760), ("202404_4_4_0", "202404", 2640)]   # 파트 이름 앞이 파티션 id
    assert q(ch, "SELECT partition_key, sorting_key FROM system.tables WHERE database = {db:String} AND name = 'ev'", {"db": db}) == [("toYYYYMM(ts)", "site, uid")]
    assert q(ch, "SELECT _partition_id, _part, count() FROM ev GROUP BY 1, 2 ORDER BY 1") == [(p["partition_id"], p["name"], p["rows"]) for p in ps]   # 가상 열


def test_partition_pruning_works_without_sorting_key(ch, ev):
    assert read_rows(ch, "SELECT count() FROM ev WHERE ts >= '2024-02-01' AND ts < '2024-03-01'") == 27840     # ts 는 정렬 키가 아닌데도 2월 파트만 읽는다
    assert read_rows(ch, "SELECT count() FROM ev WHERE toYYYYMM(ts) = 202402") == 27840
    plan = "\n".join(r[0] for r in q(ch, "EXPLAIN indexes = 1 SELECT count() FROM ev WHERE ts >= '2024-02-01' AND ts < '2024-03-01'"))
    assert "Min-Max" in plan and "Parts: 1/4" in plan                                  # 파트별 파티션 열 min/max 로 먼저 거른다
    assert "Partition" in plan and "toYYYYMM(ts)" in plan
    assert "PrimaryKey\n             Condition: true" in plan                           # 정렬 키 인덱스는 할 일이 없다


def test_merges_never_cross_partitions(ch, db, ev):
    for _ in range(3):
        cmd(ch, "INSERT INTO ev SELECT toDateTime('2024-01-15') + number, 1, number, number FROM numbers(10)")
    assert len(parts(ch, db, "ev")) == 7
    cmd(ch, "OPTIMIZE TABLE ev FINAL")
    assert [(p["name"], p["rows"]) for p in parts(ch, db, "ev")] == [("202401_1_7_1", 29790), ("202402_2_2_1", 27840), ("202403_3_3_1", 29760), ("202404_4_4_1", 2640)]   # 파티션마다 하나, 합쳐지지 않는다


def test_detach_and_attach_partition(ch, db, ev):
    cmd(ch, "ALTER TABLE ev DETACH PARTITION 202402")
    assert q1(ch, "SELECT count() FROM ev") == 90030 - 27840
    det = rows(ch, "SELECT name, partition_id FROM system.detached_parts WHERE database = {db:String} AND table = 'ev'", {"db": db})
    assert det == [{"name": "202402_2_2_1", "partition_id": "202402"}]
    table_dir = parts(ch, db, "ev")[0]["path"].rsplit("/", 2)[0]
    assert docker_exec("ls", table_dir + "/detached/").stdout.split() == ["202402_2_2_1"]   # 디스크의 detached/ 로 옮겨졌을 뿐 지워지지 않았다
    cmd(ch, "ALTER TABLE ev ATTACH PARTITION 202402")
    assert q1(ch, "SELECT count() FROM ev") == 90030
    assert [p["name"] for p in parts(ch, db, "ev") if p["partition_id"] == "202402"] == ["202402_8_8_0"]   # 다시 붙으면 새 블록 번호를 받는다


def test_drop_partition_is_instant_metadata_operation(ch, db, ev):
    cmd(ch, "ALTER TABLE ev DROP PARTITION 202404")
    assert q(ch, "SELECT count(), toYYYYMM(max(ts)) FROM ev") == [(90030 - 2640, 202403)]
    assert [p for p in parts(ch, db, "ev") if p["partition_id"] == "202404"] == []        # 활성 파트가 사라진다 (mutation 없이)
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "ALTER TABLE ev DROP PARTITION '2024-01'")
    assert "Code: 53" in str(e.value)                                                      # 파티션 식은 키 타입(UInt32) 그대로 줘야 한다


def test_move_partition_to_table(ch, db, ev):
    cmd(ch, "CREATE TABLE ev_arch AS ev")
    cmd(ch, "ALTER TABLE ev MOVE PARTITION 202401 TO TABLE ev_arch")                        # 같은 구조·파티션 키·정렬 키면 파트를 통째로 옮긴다
    assert q1(ch, "SELECT count() FROM ev") == 57600 and q1(ch, "SELECT count() FROM ev_arch") == 29790


def test_too_many_partitions_in_one_insert(ch, db):
    cmd(ch, "CREATE TABLE pp (id UInt32) ENGINE = MergeTree PARTITION BY id ORDER BY id")
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO pp SELECT number FROM numbers(150)")
    assert "Code: 252" in str(e.value) and "Too many partitions for single INSERT block (more than 100)" in str(e.value)
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'max_partitions_per_insert_block'") == "100"
    cmd(ch, "INSERT INTO pp SELECT number FROM numbers(150)", max_partitions_per_insert_block=200)
    assert len(parts(ch, db, "pp")) == 150                                                 # 행 150개가 파트 150개: 행당 ~470B 의 메타데이터 비용


def test_parts_limit_is_per_partition(ch, db):
    cmd(ch, "CREATE TABLE tp (id UInt32, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY id SETTINGS parts_to_throw_insert = 2, parts_to_delay_insert = 100")
    cmd(ch, "SYSTEM STOP MERGES tp")
    for i in range(4):
        ch.insert("tp", [(i, i)], column_names=["id", "p"])                                 # 파티션 4개에 파트 1개씩: 한도 2 를 안 넘는다
    assert len(parts(ch, db, "tp")) == 4
    with pytest.raises(DatabaseError) as e:
        for i in range(3):
            ch.insert("tp", [(i, 9)], column_names=["id", "p"])                             # 한 파티션에 3번째 파트
    assert "Code: 252" in str(e.value) and "Too many parts (2" in str(e.value)
    cmd(ch, "SYSTEM START MERGES tp")


def test_partition_id_forms(ch, db):
    cmd(ch, "CREATE TABLE tt (ts Date, site UInt8) ENGINE = MergeTree PARTITION BY (toYYYYMM(ts), site) ORDER BY ts")
    cmd(ch, "INSERT INTO tt VALUES ('2024-01-05', 1), ('2024-01-06', 2)")
    assert [(p["name"], p["partition"], p["partition_id"]) for p in parts(ch, db, "tt")] == [("202401-1_1_1_0", "(202401,1)", "202401-1"), ("202401-2_2_2_0", "(202401,2)", "202401-2")]
    cmd(ch, "CREATE TABLE ts_ (k String) ENGINE = MergeTree PARTITION BY k ORDER BY k")
    cmd(ch, "INSERT INTO ts_ VALUES ('kr'), ('us')")
    ps = parts(ch, db, "ts_")
    assert {p["partition"] for p in ps} == {"kr", "us"} and all(len(p["partition_id"]) == 32 for p in ps)   # 문자열 키는 해시가 파티션 id
