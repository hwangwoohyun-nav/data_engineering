"""11. REST 카탈로그와 S3 — 카탈로그는 HTTP 서버, 파일은 객체 저장소. 포인터 교체는 서버가 한다."""
import pyarrow.parquet as pq
import pytest
import requests
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.table import StaticTable

from conftest import REST_URI, S3_PROPS, rest_catalog_or_skip, rows, sorted_rows
from test_02_snapshots import SCHEMA


def s3_files(s3, t):
    return sorted(p.split("/", 1)[1] for p in s3.find(t.location().removeprefix("s3://")))


def test_catalog_is_an_http_server_that_returns_metadata(rest, ns, s3):
    t = rest.create_table(f"{ns}.t", schema=SCHEMA)
    assert t.location() == f"s3://warehouse/{ns}/t" and t.metadata_location.startswith(f"s3://warehouse/{ns}/t/metadata/00000-")
    body = requests.get(f"{REST_URI}/v1/namespaces/{ns}/tables/t", timeout=5).json()
    assert body["metadata-location"] == t.metadata_location
    assert body["metadata"]["format-version"] == 2 and body["metadata"]["table-uuid"] == str(t.metadata.table_uuid)   # metadata.json 내용을 통째로 돌려준다
    assert s3_files(s3, t) == [p for p in s3_files(s3, t) if p.endswith(".metadata.json")]   # 서버가 쓴 metadata.json 하나
    t.append(rows(3))                                                      # 클라이언트가 parquet/avro/metadata.json 을 직접 S3 에 쓴다
    kinds = sorted({p.rsplit(".", 1)[1] for p in s3_files(s3, t)})
    assert kinds == ["avro", "json", "parquet"]
    assert requests.get(f"{REST_URI}/v1/namespaces/{ns}/tables/t", timeout=5).json()["metadata-location"] == t.metadata_location
    [parquet] = [p for p in s3_files(s3, t) if p.endswith(".parquet")]
    assert pq.read_table("warehouse/" + parquet, filesystem=s3).num_rows == 3   # 평범한 parquet: S3 에서 바로 읽힌다


def test_two_clients_share_the_table_through_the_server(rest, ns):
    t1 = rest.create_table(f"{ns}.t", schema=SCHEMA)
    other = rest_catalog_or_skip()                                         # 다른 프로세스/머신이라고 치자
    t2 = other.load_table(f"{ns}.t")
    t1.append(rows(2))
    assert t2.scan().count() == 0
    t2.refresh()
    assert t2.scan().count() == 2
    t2.append(rows(2, start=2))                                            # 오래된 t1 으로 커밋 → 서버가 409 → 자동 재시도
    t1.append(rows(1, start=9))
    t2.refresh()
    assert [r["id"] for r in sorted_rows(t2.scan().to_arrow())] == [0, 1, 2, 3, 9]
    assert len(t2.snapshots()) == 3


def test_conflict_without_retry_is_409(rest, ns):
    t1 = rest.create_table(f"{ns}.t", schema=SCHEMA, properties={"commit.retry.num-retries": "0"})
    t2 = rest_catalog_or_skip().load_table(f"{ns}.t")
    t1.append(rows(1))
    with pytest.raises(CommitFailedException):
        t2.append(rows(1, start=1))
    t2.refresh()
    t2.append(rows(1, start=1))
    assert rest.load_table(f"{ns}.t").scan().count() == 2


def test_drop_keeps_files_purge_deletes_them(rest, ns, s3):
    t = rest.create_table(f"{ns}.a", schema=SCHEMA)
    t.append(rows(2))
    loc = t.location()
    rest.drop_table(f"{ns}.a")
    with pytest.raises(NoSuchTableError):
        rest.load_table(f"{ns}.a")
    assert len(s3.find(loc.removeprefix("s3://"))) == 5                     # 카탈로그에서만 빠졌다: parquet 1 + avro 2 + metadata.json 2
    assert StaticTable.from_metadata(t.metadata_location, properties=S3_PROPS).scan().count() == 2   # 포인터만 알면 여전히 읽힌다
    t2 = rest.create_table(f"{ns}.b", schema=SCHEMA)
    t2.append(rows(2))
    loc2 = t2.location()
    rest.purge_table(f"{ns}.b")
    assert s3.find(loc2.removeprefix("s3://")) == []                        # purge 는 파일까지


def test_rename_table_does_not_move_files(rest, ns, s3):
    t = rest.create_table(f"{ns}.old", schema=SCHEMA)
    t.append(rows(1))
    rest.rename_table(f"{ns}.old", f"{ns}.new")
    t2 = rest.load_table(f"{ns}.new")
    assert t2.location() == f"s3://warehouse/{ns}/old" and t2.scan().count() == 1   # 이름은 카탈로그의 것, 경로는 그대로
    assert rest.list_tables(ns) == [(ns, "new")]


def test_wrong_s3_secret_can_still_talk_to_catalog_but_not_write(rest, ns):
    bad = rest_catalog_or_skip(**{"s3.secret-access-key": "wrong-secret"})
    assert ns in [n[0] for n in bad.list_namespaces()]                     # 카탈로그 호출은 S3 자격 증명과 무관
    t = bad.create_table(f"{ns}.t", schema=SCHEMA)                         # 첫 metadata.json 은 서버가 쓴다 → 성공
    with pytest.raises(OSError):                                           # 데이터는 클라이언트가 S3 에 직접 쓴다 → 거부
        t.append(rows(1))
    assert rest.load_table(f"{ns}.t").scan().count() == 0


def test_custom_location_and_properties(rest, ns, s3):
    t = rest.create_table(f"{ns}.c", schema=SCHEMA, location=f"s3://warehouse/custom/{ns}", properties={"owner": "me"})
    t.append(rows(1))
    assert t.location() == f"s3://warehouse/custom/{ns}" and t.properties["owner"] == "me"
    assert any(p.endswith(".parquet") for p in s3.find(f"warehouse/custom/{ns}"))
