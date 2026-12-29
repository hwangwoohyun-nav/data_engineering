"""notes/01-storage.md 의 증거. 단일 파일의 블록/row group/압축/WAL/checkpoint 와 파일 크기가 언제 줄어드는지."""
from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pytest

from conftest import one, q

BLOCK = 256 * 1024
HEADERS = 3 * 4096
ROW_GROUP = 122_880          # 60 벡터 × 2048


def storage(con, table: str) -> list[tuple]:
    return q(con, f"""select column_name, segment_type, compression, count(*) segs, count(distinct block_id) blocks
                      from pragma_storage_info('{table}') group by all order by min(column_id), segment_type""")


def test_row_groups_and_compression_choice(tmp_path: Path):
    """row group 122,880 행. 열마다 데이터 성질에 따라 압축을 고른다: 연속 정수 BitPacking, 상수 Constant, 반복 RLE,
    문자열 DICT_FSST(2.0 은 dictionary+FSST 한 알고리즘), 난수 실수 ALPRD. null 없는 validity 는 Constant."""
    p = tmp_path / "s.duckdb"
    con = duckdb.connect(str(p))
    con.execute("""create table t as select i, 7 as const, i // 1000 as runs, 'cat_' || (i % 5) as cat,
                   md5(i::varchar) as rnd, random() as f,
                   case when i % 3 = 0 then null else i end as nulls,
                   case when i % 1000 = 0 then null else i end as sparse_nulls
                   from range(1000000) r(i)""")
    con.execute("checkpoint")
    assert one(con, "select count(distinct row_group_id) from pragma_storage_info('t')") == 9       # ceil(1e6 / 122880)
    assert q(con, "select row_group_id, count from pragma_storage_info('t') where column_name='i' and segment_type='BIGINT' order by 1")[:2] == [(0, ROW_GROUP), (1, ROW_GROUP)]
    comp = {(c, t): k for c, t, k, _, _ in storage(con, "t")}
    assert comp[("i", "BIGINT")] == "BitPacking"
    assert comp[("const", "INTEGER")] == "Constant"
    assert comp[("runs", "BIGINT")] == "RLE"
    assert comp[("cat", "VARCHAR")] == "DICT_FSST"
    assert comp[("rnd", "VARCHAR")] == "DICT_FSST"
    assert comp[("f", "DOUBLE")] == "ALPRD"
    assert comp[("i", "VALIDITY")] == "Constant"           # null 이 하나도 없으면 비트맵을 저장하지 않는다
    assert comp[("nulls", "VALIDITY")] == "Uncompressed"   # 1/3 이 null: 비트맵 그대로
    assert comp[("sparse_nulls", "VALIDITY")] == "Roaring" # 1/1000 만 null: Roaring

    # 세그먼트마다 zonemap(min/max) 이 있다 → 03장 프루닝의 재료
    stats = q(con, "select stats from pragma_storage_info('t') where column_name='i' and segment_type='BIGINT' and row_group_id=0")[0][0]
    assert (stats["min"], stats["max"], stats["has_null"]) == (0, ROW_GROUP - 1, False)

    size = p.stat().st_size
    (_, _, block_size, total, used, free, *_), = q(con, "select * from pragma_database_size()")
    assert block_size == BLOCK and free == 0 and size == HEADERS + total * BLOCK
    assert one(con, "select estimated_size from duckdb_tables() where table_name='t'") == 1_000_000


def test_force_compression_and_size(tmp_path: Path):
    """같은 데이터를 압축 없이 쓰면 20 배 넘게 크다. 2.0 은 문자열 압축 이름이 DICT_FSST 하나라 옛 이름 'Dictionary'/'FSST' 를 강제하면 Uncompressed 가 된다."""
    def size_with(fc: str) -> tuple[int, set[str]]:
        p = tmp_path / f"{fc}.duckdb"
        con = duckdb.connect(str(p))
        con.execute(f"set force_compression = '{fc}'")
        con.execute("create table t as select i, 'cat_' || (i % 5) s from range(1000000) r(i)")
        con.execute("checkpoint")
        comps = {r[0] for r in q(con, "select distinct compression from pragma_storage_info('t') where segment_type <> 'VALIDITY'")}
        con.close()
        return p.stat().st_size, comps

    auto, c_auto = size_with("auto")
    raw, c_raw = size_with("Uncompressed")
    assert c_auto == {"BitPacking", "DICT_FSST"} and c_raw == {"Uncompressed"}
    assert raw / auto > 20
    assert raw == HEADERS + 67 * BLOCK                                 # 8 B × 1e6 + 문자열 ≈ 16.8 MB
    _, c_dict = size_with("Dictionary")
    assert c_dict == {"BitPacking", "Uncompressed"}                     # 문자열에 'Dictionary' 는 더 이상 없다


def test_row_group_size_option(tmp_path: Path):
    con = duckdb.connect()
    con.execute(f"attach '{tmp_path}/rg.duckdb' as rg (ROW_GROUP_SIZE 10240)")
    con.execute("create table rg.t as select i from range(100000) r(i)")
    con.execute("checkpoint rg")
    assert one(con, "select count(distinct row_group_id) from pragma_storage_info('rg.t')") == 10


def test_delete_frees_blocks_but_file_shrinks_only_at_next_checkpoint(tmp_path: Path):
    """DELETE + CHECKPOINT: 블록은 free list 로 가지만 파일 크기는 그대로(직전 체크포인트가 가리키던 블록을 지킨다).
    그 다음에 뭔가 쓰고 CHECKPOINT 하면 꼬리의 빈 블록이 잘려 파일이 줄어든다. VACUUM 은 공간을 돌려주지 않는다."""
    p = tmp_path / "d.duckdb"
    con = duckdb.connect(str(p))
    con.execute("create table t as select i, md5(i::varchar) s from range(1000000) r(i)")
    con.execute("checkpoint")
    full = p.stat().st_size
    used0, free0 = q(con, "select used_blocks, free_blocks from pragma_database_size()")[0]
    assert free0 == 0 and used0 == 70

    con.execute("delete from t")
    con.execute("checkpoint")
    assert p.stat().st_size == full
    assert q(con, "select used_blocks, free_blocks from pragma_database_size()")[0] == (1, 69)
    con.execute("vacuum"); con.execute("checkpoint")
    assert p.stat().st_size == full                                   # 바뀐 게 없는 CHECKPOINT 는 아무 일도 안 한다

    con.execute("insert into t values (1, 'x')")
    con.execute("checkpoint")
    assert p.stat().st_size == HEADERS + 2 * BLOCK                    # 잘렸다
    assert q(con, "select used_blocks, free_blocks from pragma_database_size()")[0] == (2, 0)


def test_wal_crash_recovery_and_auto_checkpoint(tmp_path: Path):
    """커밋은 .wal 에 먼저 간다. 프로세스가 죽어도 다음에 열 때 WAL 을 재생한다. 정상 close 는 체크포인트를 하고 WAL 을 지운다.
    WAL 이 checkpoint_threshold(기본 16 MiB) 를 넘으면 자동 체크포인트."""
    p = tmp_path / "crash.duckdb"
    code = textwrap.dedent(f"""
        import duckdb, os
        c = duckdb.connect({str(p)!r})
        c.execute("create table t(i int)"); c.execute("insert into t select range from range(1000)")
        os._exit(0)                      # close() 없이 죽는다
    """)
    subprocess.run([sys.executable, "-c", code], check=True)
    wal = Path(str(p) + ".wal")
    assert p.stat().st_size == HEADERS and wal.exists() and wal.stat().st_size > 0
    con = duckdb.connect(str(p))
    assert one(con, "select count(*) from t") == 1000
    assert wal.exists()                                                # 재생했지만 아직 체크포인트 전
    con.close()
    assert not wal.exists() and p.stat().st_size == HEADERS + 2 * BLOCK

    p2 = tmp_path / "ct.duckdb"
    con = duckdb.connect(str(p2))
    assert one(con, "select current_setting('checkpoint_threshold')") == "16.0 MiB"
    con.execute("set checkpoint_threshold = '1MB'")
    con.execute("create table t(i bigint, s varchar)")
    con.execute("insert into t select i, md5(i::varchar) from range(100000) r(i)")       # ≈ 3.5 MB > 1 MB
    assert not Path(str(p2) + ".wal").exists()                         # 커밋 직후 자동 체크포인트
    assert p2.stat().st_size > HEADERS + 5 * BLOCK


def test_encryption_at_rest(tmp_path: Path):
    """ATTACH (ENCRYPTION_KEY) 로 블록을 AES-GCM 으로 암호화. 헤더의 매직은 평문이라 'DuckDB 파일인 것' 은 보이고 키 없이는 열 수 없다."""
    p = tmp_path / "enc.duckdb"
    con = duckdb.connect()
    con.execute(f"attach '{p}' as enc (ENCRYPTION_KEY 'secret')")
    con.execute("create table enc.t as select 'top secret' as s")
    assert q(con, "select encrypted, cipher from duckdb_databases() where database_name='enc'") == [(True, "GCM")]
    con.execute("detach enc")
    assert p.read_bytes()[8:12] == b"DUCK"
    assert b"top secret" not in p.read_bytes()
    with pytest.raises(duckdb.CatalogException, match="without a key"):
        duckdb.connect(str(p))
    con.execute(f"attach '{p}' as enc (ENCRYPTION_KEY 'secret')")
    assert one(con, "select s from enc.t") == "top secret"


def test_storage_compatibility_gates_new_types(tmp_path: Path):
    """옛 포맷으로 쓰라고 하면 그 포맷에 없는 타입은 거부한다 (VARIANT 는 v1.5.0 부터)."""
    con = duckdb.connect(str(tmp_path / "old.duckdb"), config={"storage_compatibility_version": "v1.0.0"})
    with pytest.raises(duckdb.InvalidInputException, match="VARIANT columns are not supported in storage versions prior to v1.5.0"):
        con.execute("create table v(x variant)")
    con.execute("create table ok(x int)")


def test_read_duckdb_without_attach(tmp_path: Path):
    """read_duckdb(path, table_name=) 는 ATTACH 없이 다른 DuckDB 파일의 테이블을 읽는 테이블 함수 (1.5)."""
    p = tmp_path / "src.duckdb"
    c = duckdb.connect(str(p)); c.execute("create table t as select range i from range(10)"); c.close()
    con = duckdb.connect()
    assert one(con, f"select count(*) from read_duckdb('{p}', table_name='t')") == 10
    assert one(con, "select count(*) from duckdb_databases() where database_name <> 'memory' and not internal") == 0
