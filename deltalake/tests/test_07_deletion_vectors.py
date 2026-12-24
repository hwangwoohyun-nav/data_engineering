"""notes/07-deletion-vectors.md 의 증거. DV 는 '지운 행 번호' 만 담은 작은 비트맵 파일로, 파일 재작성 없이 행을 숨긴다.
delta-rs 1.7 은 DV 를 '읽기' 만 지원한다. 쓰기 쪽 증거를 위해 Spark 가 만든 테이블(delta-rs 테스트 데이터)을 fixture 로 둔다."""
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable, TableFeatures, write_deltalake
from deltalake.exceptions import DeltaProtocolError

from conftest import read

DV_TABLE = Path(__file__).parent / "fixtures" / "table-with-dv-small"     # Spark 가 DELETE 로 DV 를 만든 테이블 (10행 중 2행 삭제)


def test_a_deletion_vector_hides_rows_without_rewriting_the_parquet():
    dt = DeltaTable(DV_TABLE)
    [parquet] = DV_TABLE.glob("*.parquet")
    assert pq.read_table(parquet).column("value").to_pylist() == list(range(10))   # parquet 에는 10행 그대로
    assert dt.to_pyarrow_table(engine="datafusion").column("value").to_pylist() == list(range(1, 9))   # 0 과 9 가 숨겨졌다
    assert dt.count() == 8
    [dv] = pa.table(dt.deletion_vectors().read_all()).to_pylist()
    assert dv["selection_vector"] == [False] + [True] * 8 + [False]          # 파일의 행 번호별 '살아 있나'
    [bin_file] = DV_TABLE.glob("deletion_vector_*.bin")
    assert bin_file.stat().st_size == 45                                      # 2행 삭제의 비용: 45바이트


def test_the_log_records_the_dv_on_the_same_file_path():
    lines = [json.loads(l) for l in (DV_TABLE / "_delta_log" / "00000000000000000001.json").read_text().splitlines()]
    acts = {next(iter(a)): a[next(iter(a))] for a in lines}
    assert acts["remove"]["path"] == acts["add"]["path"]                      # 같은 parquet 을 remove 하고 DV 를 붙여 다시 add
    assert acts["add"]["deletionVector"] == {"storageType": "u", "pathOrInlineDv": "vBn[lx{q8@P<9BNH/isA",
                                             "offset": 1, "sizeInBytes": 36, "cardinality": 2}   # u = 상대 경로(UUID), 지운 행 2
    m = acts["commitInfo"]["operationMetrics"]
    assert (m["numDeletionVectorsAdded"], m["numCopiedRows"], m["numAddedFiles"]) == ("1", "0", "0")   # 06장과 달리 복사 0
    assert DeltaTable(DV_TABLE).protocol().reader_features == ["deletionVectors"]


def test_pyarrow_engine_refuses_dv_tables_datafusion_reads_them():
    with pytest.raises(DeltaProtocolError, match="reader features: \\{'deletionVectors'\\}"):
        DeltaTable(DV_TABLE).to_pyarrow_table(engine="pyarrow")
    with pytest.raises(DeltaProtocolError):
        DeltaTable(DV_TABLE).to_pyarrow_dataset()                             # dataset API 도 pyarrow 경로
    assert DeltaTable(DV_TABLE).to_pyarrow_table(engine="datafusion").num_rows == 8


def test_delta_rs_1_7_does_not_write_deletion_vectors_even_when_enabled(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": list(range(100_000)), "v": ["payload" * 5] * 100_000}),
                    configuration={"delta.enableDeletionVectors": "true"})
    assert DeltaTable(t).protocol().reader_features == ["deletionVectors"]    # 프로토콜은 올라간다
    m = DeltaTable(t).delete("id = 42")
    assert (m["num_removed_files"], m["num_added_files"], m["num_copied_rows"]) == (1, 1, 99_999)   # 그래도 copy-on-write
    assert list(t.rglob("*.bin")) == [] and len(list(t.glob("*.parquet"))) == 2
    adds = pa.table(DeltaTable(t).get_add_actions()).to_pylist()
    assert adds[0]["deletion_vector"] is None


def test_enabling_the_feature_locks_out_pyarrow_readers_for_nothing(tmp_path):
    t = tmp_path / "t"
    write_deltalake(t, pa.table({"id": [1, 2]}))
    DeltaTable(t).alter.add_feature(TableFeatures.DeletionVectors, allow_protocol_versions_increase=True)
    p = DeltaTable(t).protocol()
    assert (p.min_reader_version, p.min_writer_version) == (3, 7)
    with pytest.raises(DeltaProtocolError):
        DeltaTable(t).to_pyarrow_table(engine="pyarrow")                      # DV 가 하나도 없어도 거부
    assert read(t).column("id").to_pylist() == [1, 2]
