"""notes/14-shared-data.md 의 증거. 저장·계산 분리(shared-data) 컨테이너: 스토리지 볼륨, 데이터는 S3 에 / 로컬 디스크는 datacache, shared-nothing 과의 DDL 차이."""
import subprocess
import time
import uuid

import pymysql
import pytest

from conftest import env_file, rows, s3_client, scalar, sql

SD_PORT = 19031                 # docker-compose.shared-data.yml (scripts/shared-data-up.sh)
BUCKET = "starrocks-sd"
VOLUME = "learn_default"        # 테스트가 한 번 만들고 기본 볼륨으로 둔다 (기본 볼륨은 지울 수 없다)
S3_IN_DOCKER = "http://rustfs:9000"


@pytest.fixture(scope="module")
def sd():
    """shared-data 컨테이너의 FE 연결. 없으면 skip."""
    try:
        c = pymysql.connect(host="127.0.0.1", port=SD_PORT, user="root", password="", autocommit=True, connect_timeout=3)
    except Exception as e:
        pytest.skip(f"shared-data 컨테이너 없음 (127.0.0.1:{SD_PORT}): {e}. starrocks/ 에서 scripts/shared-data-up.sh")
    assert rows(c, "ADMIN SHOW FRONTEND CONFIG LIKE 'run_mode'")[0]["Value"] == "shared_data"
    yield c
    c.close()


@pytest.fixture(scope="module")
def s3(sd):
    c = s3_client()
    if BUCKET not in [b["Name"] for b in c.list_buckets()["Buckets"]]:
        c.create_bucket(Bucket=BUCKET)
    return c


def default_volume(sd):
    for r in rows(sd, "SHOW STORAGE VOLUMES"):
        if rows(sd, f"DESC STORAGE VOLUME {r['Storage Volume']}")[0]["IsDefault"] == "true":
            return r["Storage Volume"]
    return None


@pytest.fixture(scope="module")
def volume(sd, s3):
    """기본 스토리지 볼륨. 없으면 (첫 실행) 만들어서 기본으로 지정하고, 그때 '볼륨 없이는 DB 를 못 만든다' 도 확인한다."""
    had_default = default_volume(sd)
    if had_default is None:
        with pytest.raises(pymysql.err.OperationalError, match="default storage volume does not exist"):
            sql(sd, "CREATE DATABASE learn_sd_nodefault")
    env = env_file()
    sql(sd, f"""CREATE STORAGE VOLUME IF NOT EXISTS {VOLUME} TYPE = S3 LOCATIONS = ('s3://{BUCKET}/{VOLUME}') PROPERTIES (
        "aws.s3.region" = "us-east-1", "aws.s3.endpoint" = "{S3_IN_DOCKER}", "aws.s3.enable_path_style_access" = "true",
        "aws.s3.use_aws_sdk_default_behavior" = "false", "aws.s3.use_instance_profile" = "false",
        "aws.s3.access_key" = "{env['LEARN_S3_ACCESS_KEY']}", "aws.s3.secret_key" = "{env['LEARN_S3_SECRET_KEY']}")""")
    if had_default is None:
        sql(sd, f"SET {VOLUME} AS DEFAULT STORAGE VOLUME")
    return VOLUME


@pytest.fixture(scope="module")
def sd_db(sd, volume):
    name = f"learn_sd_{uuid.uuid4().hex[:6]}"
    sql(sd, f"CREATE DATABASE {name} PROPERTIES ('storage_volume' = '{volume}')")
    sql(sd, f"USE {name}")
    yield name
    sql(sd, f"DROP DATABASE {name} FORCE")


def be_storage_tree(container="learn-starrocks-sd"):
    out = subprocess.run(["docker", "exec", container, "bash", "-c", "cd /data/deploy/starrocks/be/storage && du -sb * | sort -k2"],
                         capture_output=True, text=True, check=True).stdout
    return {line.split("\t")[1]: int(line.split("\t")[0]) for line in out.strip().splitlines()}


def table_id(sd, db, table):
    return scalar(sd, "SELECT TABLE_ID FROM information_schema.tables_config WHERE TABLE_NAME = %s AND TABLE_SCHEMA = %s", (table, db))


def test_storage_volume_points_at_s3(sd, s3, volume):
    d = rows(sd, f"DESC STORAGE VOLUME {volume}")[0]
    assert (d["Type"], d["Location"], d["Enabled"], d["IsDefault"]) == ("S3", f"s3://{BUCKET}/{volume}", "true", "true")
    assert '"aws.s3.access_key":"******"' in d["Params"] and '"aws.s3.enable_path_style_access":"true"' in d["Params"]   # 키는 가려진다
    assert f"{volume}/" in [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=volume)["Contents"]]            # 생성 때 접근 검사(쓰고 지우기)로 접두사가 생긴다
    with pytest.raises(pymysql.err.ProgrammingError, match="default storage volume can not be removed"):
        sql(sd, f"DROP STORAGE VOLUME {volume}")


def test_data_lives_in_s3_and_local_disk_is_only_cache(sd, s3, volume, sd_db):
    sql(sd, "CREATE TABLE t (id INT, v INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2")
    ddl = sql(sd, "SHOW CREATE TABLE t")[0][1]
    for prop in ('"storage_volume" = "%s"' % volume, '"datacache.enable" = "true"', '"enable_async_write_back" = "false"', '"file_bundling" = "true"', '"replication_num" = "1"'):
        assert prop in ddl                                                                           # shared-nothing 엔 없는 속성들
    sql(sd, "INSERT INTO t SELECT generate_series, generate_series * 2 FROM TABLE(generate_series(1, 1000))")
    assert scalar(sd, "SELECT count(*) FROM t") == 1000
    tid = table_id(sd, sd_db, "t")
    tablets = rows(sd, "SELECT TABLET_ID, NUM_ROW, DATA_DIR FROM information_schema.be_tablets WHERE TABLE_ID = %s ORDER BY TABLET_ID", (tid,))
    assert len(tablets) == 2 and sum(t["NUM_ROW"] for t in tablets) == 1000
    assert all(t["DATA_DIR"].startswith(f"s3://{BUCKET}/{volume}/") and f"/{tid}/" in t["DATA_DIR"] for t in tablets)   # tablet 의 데이터 디렉터리가 S3
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=volume)["Contents"] if f"/{tid}/" in o["Key"]]
    assert {k.split("/")[-2] for k in keys} == {"data", "meta", "log"} | {k.split("/")[-2] for k in keys if k.split("/")[-1].startswith("SCHEMA_")}
    assert sum(k.endswith(".dat") for k in keys) == 1 and sum(k.endswith(".meta") for k in keys) == 2   # file_bundling: 한 적재의 두 tablet 세그먼트가 .dat 하나로, 메타는 tablet 마다
    tree = be_storage_tree()
    assert tree["data"] == 0 and tree["datacache"] > 0                                               # BE 로컬 디스크: data/ 는 비었고 datacache/ 만 쓴다
    metrics = rows(sd, "SELECT STATUS, DIR_SPACES FROM information_schema.be_datacache_metrics")[0]
    assert metrics["STATUS"] == "NORMAL" and "/be/storage/datacache" in metrics["DIR_SPACES"]
    assert rows(sd, "SHOW PARTITIONS FROM t")[0]["EnableDataCache"] == "true"


def test_shared_nothing_concepts_that_change(sd, volume, sd_db):
    sql(sd, "CREATE TABLE r3 (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '3')")
    assert '"replication_num" = "3"' in sql(sd, "SHOW CREATE TABLE r3")[0][1]                       # BE 1 대인데도 받아들인다: 내구성은 S3 의 몫
    assert rows(sd, "SHOW TABLET FROM r3")[0]["BackendId"] == "[10001]"                               # tablet 은 복제본 없이 노드 하나에 배정
    sql(sd, "CREATE TABLE nc (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('datacache.enable' = 'false')")
    assert '"datacache.enable" = "false"' in sql(sd, "SHOW CREATE TABLE nc")[0][1]
    sql(sd, "CREATE TABLE pk (id INT NOT NULL, v INT) PRIMARY KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1")
    sql(sd, "INSERT INTO pk VALUES (1, 1)")
    sql(sd, "UPDATE pk SET v = 2 WHERE id = 1")
    assert rows(sd, "SELECT * FROM pk") == [{"id": 1, "v": 2}]                                        # PK 테이블/UPDATE 도 된다
    sql(sd, "CREATE MATERIALIZED VIEW smv AS SELECT id, sum(id) FROM nc GROUP BY id")               # 동기 MV 도 된다 (PK 테이블 위엔 원래 못 만든다)


def test_drop_table_keeps_s3_objects_until_vacuum(sd, s3, volume, sd_db):
    tid = table_id(sd, sd_db, "t")
    sql(sd, "DROP TABLE t FORCE")
    time.sleep(2)
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=volume)["Contents"]]
    assert any(f"/{tid}/" in k for k in keys)                                                         # FORCE 로 지워도 S3 파일은 바로 안 사라진다 (백그라운드 vacuum)
