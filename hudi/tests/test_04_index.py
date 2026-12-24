"""notes/04-index.md 의 증거. 노트의 '오해 → 실제' 항목마다 assert 하나 이상."""
import pytest

from tests.test_01_table_and_timeline import props, write
from tests.test_03_cow_vs_mor import MOR, data_files

IDX = "hoodie.index.type"


def rows(spark, path):
    return sorted((r.id, r.name, r._hoodie_partition_path) for r in spark.read.format("hudi").load(str(path)).collect())


def metadata_partitions(path):
    return sorted(p.name for p in (path / ".hoodie" / "metadata").iterdir() if p.is_dir() and p.name != ".hoodie")


def test_default_index_is_simple_and_not_a_table_property(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    p = props(path)
    assert "hoodie.index.type" not in p                               # 쓰기 설정이지 테이블 속성이 아니다
    # 기본값은 문서상 SIMPLE (Spark). 같은 테이블에 다른 인덱스로 써도 된다
    write(spark, path, [(2, "b", 200, "p1")], **{IDX: "BLOOM"})
    write(spark, path, [(3, "c", 300, "p1")], **{IDX: "SIMPLE"})
    assert rows(spark, path) == [(1, "a", "p1"), (2, "b", "p1"), (3, "c", "p1")]


def test_non_global_index_duplicates_key_across_partitions(spark, tmp_dir):
    path = tmp_dir / "t"
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite")
    write(spark, path, [(1, "moved", 200, "p2")])                      # 같은 키, 다른 파티션
    assert rows(spark, path) == [(1, "a", "p1"), (1, "moved", "p2")]   # 파티션 안에서만 유일


@pytest.mark.parametrize("index", ["GLOBAL_SIMPLE", "GLOBAL_BLOOM"])
def test_global_index_moves_record_to_new_partition(spark, tmp_dir, index):
    path = tmp_dir / index
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p1")], mode="overwrite", **{IDX: index})
    write(spark, path, [(1, "moved", 200, "p2")], **{IDX: index})
    assert rows(spark, path) == [(1, "moved", "p2"), (2, "b", "p1")]  # p1 에서 지워지고 p2 로
    # 옛 파티션도 다시 썼다 (삭제 반영)
    parquet, _ = data_files(path / "p1")
    assert len(parquet) == 2


def test_global_index_update_partition_path_false_keeps_old_partition(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {IDX: "GLOBAL_SIMPLE", "hoodie.simple.index.update.partition.path": "false"}
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(1, "moved", 200, "p2")], **opts)
    assert rows(spark, path) == [(1, "moved", "p1")]                  # 값은 갱신되지만 파티션은 옛 것에 머문다


def test_record_index_lives_in_metadata_table_and_is_global(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {IDX: "RECORD_INDEX", "hoodie.metadata.record.index.enable": "true"}
    write(spark, path, [(1, "a", 100, "p1"), (2, "b", 100, "p1")], mode="overwrite", **opts)
    assert "record_index" in metadata_partitions(path)
    assert "record_index" in props(path)["hoodie.table.metadata.partitions"].split(",")
    write(spark, path, [(1, "moved", 200, "p2")], **opts)
    # 글로벌이지만 기본값 hoodie.record.index.update.partition.path=false 라 옛 파티션에 머문 채 값만 갱신된다
    assert rows(spark, path) == [(1, "moved", "p1"), (2, "b", "p1")]
    assert not (path / "p2").exists()

    moved = tmp_dir / "moved"
    opts2 = {**opts, "hoodie.record.index.update.partition.path": "true"}
    write(spark, moved, [(1, "a", 100, "p1"), (2, "b", 100, "p1")], mode="overwrite", **opts2)
    write(spark, moved, [(1, "moved", 200, "p2")], **opts2)
    assert rows(spark, moved) == [(1, "moved", "p2"), (2, "b", "p1")]   # GLOBAL_SIMPLE 과 같은 동작

    # 예측: 다른 인덱스 타입으로 써도 메타데이터의 record_index 파티션은 남는다.
    # 실제: enable 플래그 없이 쓰면 그 쓰기가 record_index 파티션을 지운다 (쓰기 설정이 메타데이터 테이블 구성을 결정)
    write(spark, path, [(3, "c", 300, "p1")], **{IDX: "SIMPLE"})
    assert "record_index" not in metadata_partitions(path)
    assert "record_index" not in props(path)["hoodie.table.metadata.partitions"].split(",")
    assert (1, "moved", "p1") in rows(spark, path)
    # 플래그를 다시 주면 다음 쓰기에서 다시 만든다
    write(spark, path, [(4, "d", 400, "p1")], **opts)
    assert "record_index" in metadata_partitions(path)


def test_bucket_index_fixed_file_groups(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {IDX: "BUCKET", "hoodie.bucket.index.num.buckets": "4", "hoodie.bucket.index.hash.field": "id"}
    write(spark, path, [(i, f"n{i}", 100, "p1") for i in range(40)], mode="overwrite", **opts)
    parquet, _ = data_files(path / "p1")
    assert len(parquet) == 4                                          # 버킷 수만큼 파일 그룹
    prefixes = sorted(p.split("-")[0] for p in parquet)
    assert prefixes == ["00000000", "00000001", "00000002", "00000003"]   # fileId 가 버킷 번호로 시작
    assert "hoodie.index.type" not in props(path)                   # 테이블 속성에 남지 않는다 (버킷 수도)

    write(spark, path, [(1, "u", 200, "p1")], **opts)                 # 갱신은 해시로 버킷을 바로 찾는다 (인덱스 조회 없음)
    parquet2, _ = data_files(path / "p1")
    assert len(parquet2) == 5                                         # 버킷 하나만 새 슬라이스
    assert (1, "u", "p1") in rows(spark, path)
    # 예측: 버킷 수를 바꾸면 예외. 실제: 막지 않는다. 새 해시로 계산한 버킷(00000004) 파일 그룹이 생겨 레이아웃이 섞인다
    write(spark, path, [(41, "w", 200, "p1")], **{**opts, "hoodie.bucket.index.num.buckets": "8"})
    parquet3, _ = data_files(path / "p1")
    assert "00000004" in {p.split("-")[0] for p in parquet3}


def test_mor_record_index_inserts_still_create_base_files(spark, tmp_dir):
    path = tmp_dir / "t"
    opts = {**MOR, IDX: "RECORD_INDEX", "hoodie.metadata.record.index.enable": "true", "hoodie.parquet.small.file.limit": "0"}
    write(spark, path, [(1, "a", 100, "p1")], mode="overwrite", **opts)
    write(spark, path, [(2, "b", 100, "p1")], **opts)                 # 신규 키
    parquet, log = data_files(path / "p1")
    assert len(parquet) == 2 and log == []
    write(spark, path, [(2, "b2", 200, "p1")], **opts)                # 갱신
    parquet, log = data_files(path / "p1")
    assert len(parquet) == 2 and len(log) == 1
