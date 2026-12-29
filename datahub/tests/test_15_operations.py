"""notes/15-operations.md 의 증거: MySQL metadata_aspect_v2 와 버전/보존 정책, 검색 인덱스 목록과 RestoreIndices, system-update 재실행의 멱등성,
mysqldump 백업/복원, /config·system-info·Prometheus 메트릭·datahub docker check, DataHub Lite(DuckDB).
system-update 재실행은 `docker compose run` 이라 compose 파일이 있는 datahub/ 에서 돌린다."""
import json
import re
import subprocess

import pymysql
import pytest
import requests

from conftest import GMS, MYSQL, ROOT, SEARCH, cli, dataset_urn, gql, search_urns, unique, wait_for, wait_indexed
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import EditableDatasetPropertiesClass

METRICS = "http://127.0.0.1:17318/metrics"


@pytest.fixture(scope="module")
def mysql():
    conn = pymysql.connect(**MYSQL, autocommit=True)
    yield conn.cursor()
    conn.close()


@pytest.fixture(scope="module")
def versioned(graph, urns):
    """editableDatasetProperties 를 25번 쓴 dataset (v0..v24)."""
    urn = dataset_urn(unique("15ops"))
    urns.append(urn)
    for i in range(25):
        graph.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=EditableDatasetPropertiesClass(description=f"v{i}")))
    wait_indexed(graph, urn)
    return urn


def aspect_version(urn, aspect, version):
    r = requests.get(f"{GMS}/openapi/v3/entity/dataset/{requests.utils.quote(urn, safe='')}/{aspect}", params={"version": version}, timeout=30)
    return r.json()["value"]["description"] if r.status_code == 200 else r.status_code


def test_mysql_aspect_table_versions_and_retention(mysql, versioned):
    mysql.execute("show columns from metadata_aspect_v2")
    assert [c[0] for c in mysql.fetchall()] == ["urn", "aspect", "version", "metadata", "systemmetadata", "createdon", "createdby", "createdfor"]
    mysql.execute("select version, metadata, systemmetadata, createdby from metadata_aspect_v2 where urn=%s and aspect='editableDatasetProperties' order by version", (versioned,))
    rows = mysql.fetchall()
    assert len(rows) == 21 and [r[0] for r in rows] == [0, *range(5, 25)]                    # 보존 정책 maxVersions 20: 최신(0) + 번호 붙은 최근 20개, 쓰는 즉시 적용
    assert json.loads(rows[0][1])["description"] == "v24" and json.loads(rows[1][1])["description"] == "v4"   # version 0 = 최신, 번호 N = N번째 쓰기(1 이 첫 번째)
    assert json.loads(rows[0][2])["version"] == "25" and rows[0][3] == "urn:li:corpuser:__datahub_system"     # systemmetadata.version 은 누적 쓰기 횟수
    mysql.execute("select urn, metadata from metadata_aspect_v2 where aspect='dataHubRetentionConfig' and version=0 order by urn")
    policies = {u: json.loads(m)["retention"] for u, m in mysql.fetchall()}
    assert policies["urn:li:dataHubRetention:(*,*)"] == {"version": {"maxVersions": 20}}                     # 기본 정책은 dataHubRetention 엔터티로 저장
    assert policies["urn:li:dataHubRetention:(dataHubExecutionRequest,dataHubExecutionRequestResult)"] == {"version": {"maxVersions": 1}}
    assert requests.get(f"{GMS}/config", timeout=30).json()["retention"] == "true"
    assert aspect_version(versioned, "editableDatasetProperties", 0) == "v24"
    assert aspect_version(versioned, "editableDatasetProperties", 10) == "v9" and aspect_version(versioned, "editableDatasetProperties", 24) == "v23"
    assert aspect_version(versioned, "editableDatasetProperties", 4) == 404                                 # 보존 정책이 지운 버전
    assert aspect_version(versioned, "editableDatasetProperties", 25) == "v24"                              # 다음 번호(= 최신) 는 version 0 과 같다


def test_search_indices_and_restore_indices(graph, versioned):
    indices = {l.split()[0] for l in requests.get(f"{SEARCH}/_cat/indices?h=index", timeout=30).text.splitlines()}
    assert {"datasetindex_v2", "graph_service_v1", "system_metadata_service_v1", "dataset_datasetprofileaspect_v1", "datahubretentionindex_v2"} <= indices   # 엔터티 인덱스 _v2, 그래프, systemmetadata, timeseries <entity>_<aspect>aspect_v1
    r = requests.post(f"{SEARCH}/datasetindex_v2/_delete_by_query?refresh=true", json={"query": {"term": {"urn": versioned}}}, timeout=30)
    assert r.json()["deleted"] == 1
    assert versioned not in search_urns(graph, urn=versioned)                                               # 인덱스에서 사라졌지만
    assert graph.get_aspect(versioned, EditableDatasetPropertiesClass).description == "v24"                  # MySQL 의 원본은 그대로
    r = requests.get(f"{GMS}/openapi/operations/elasticSearch/restoreIndices", params={"urn": versioned}, timeout=120)
    assert r.status_code == 200 and r.json()[0]["rowsMigrated"] == 4 and r.json()[0]["ignored"] == 0            # version 0 행 4개(key, browsePathsV2, dataPlatformInstance, editable…) 를 MCL 로 다시 보낸다
    assert wait_indexed(graph, versioned)
    checks = requests.get(f"{GMS}/openapi/operations/consistency/checks", timeout=30).json()["checks"]
    assert {c["entityType"] for c in checks} >= {"assertion"} and "dataset" not in {c["entityType"] for c in checks}   # 1.9.1 의 consistency check 는 assertion 류만


def test_system_update_rerun_is_idempotent(mysql):
    r = subprocess.run(["docker", "compose", "run", "--rm", "system-update"], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert r.returncode == 0, r.stderr[-2000:]
    log = r.stdout + r.stderr
    assert "Completed upgrade with id SystemUpdate successfully" in log
    assert len(re.findall(r"Skipping Step \d+/\d+", log)) >= 20 and "was already run. State: Optional[SUCCEEDED] Skipping" in log   # 끝난 단계는 dataHubUpgrade 엔터티(SUCCEEDED) 를 보고 건너뛴다
    mysql.execute("select urn, metadata from metadata_aspect_v2 where aspect='dataHubUpgradeResult' and version=0")
    results = {u: json.loads(m) for u, m in mysql.fetchall()}
    assert len(results) >= 50 and all(v.get("state") == "SUCCEEDED" for v in results.values() if "state" in v)
    assert {"urn:li:dataHubUpgrade:ingest-retention-policies", "urn:li:dataHubUpgrade:ingest-entity-types-v1"} <= set(results)   # 매번 다시 도는 단계
    assert requests.get(f"{GMS}/health", timeout=30).status_code == 200                                      # GMS 는 영향 없음


def test_mysqldump_backup_and_restore(mysql, versioned):
    mysql.execute("select count(*) from metadata_aspect_v2 where urn=%s", (versioned,))
    expected = mysql.fetchone()[0]
    pw = MYSQL["password"]
    dump = subprocess.run(["docker", "exec", "learn-datahub-mysql", "mysqldump", f"-p{pw}", "--no-tablespaces", "datahub", "metadata_aspect_v2", f"--where=urn='{versioned}'"],
                          capture_output=True, text=True, timeout=120)
    assert dump.returncode == 0 and "CREATE TABLE `metadata_aspect_v2`" in dump.stdout and dump.stdout.count("INSERT INTO") == 1
    db = unique("15bk")
    try:
        r = subprocess.run(["docker", "exec", "-i", "learn-datahub-mysql", "sh", "-c", f"mysql -p{pw} -e 'create database {db}' && mysql -p{pw} {db}"], input=dump.stdout, capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stderr
        mysql.execute(f"select count(*) from {db}.metadata_aspect_v2")
        assert mysql.fetchone()[0] == expected == 24                                                        # 21 + datasetKey + browsePathsV2 + dataPlatformInstance
    finally:
        mysql.execute(f"drop database if exists {db}")


def counters():
    text = requests.get(METRICS, timeout=30).text
    return {k: float(v) for k, v in re.findall(r"^(metrics_\S+?_Count)(?:\{[^}]*\})? (\S+)$", text, re.M)}


def test_config_system_info_metrics_and_docker_check(graph):
    cfg = requests.get(f"{GMS}/config", timeout=30).json()
    assert cfg["versions"]["acryldata/datahub"]["version"] == "v1.9.1" and cfg["statefulIngestionCapable"] and cfg["patchCapable"] and cfg["datahub"]["serverType"] == "quickstart"
    info = requests.get(f"{GMS}/openapi/v1/system-info", timeout=30).json()["springComponents"]
    assert {k: v["status"] for k, v in info.items()} == {"gms": "AVAILABLE", "maeConsumer": "AVAILABLE", "mceConsumer": "AVAILABLE"}   # 단일 컨테이너에 소비자까지
    props = requests.get(f"{GMS}/openapi/v1/system-info/properties", timeout=30).json()["properties"]
    assert props["entityService.retention.enabled"]["resolvedValue"] == "true" and props["ENTITY_SERVICE_ENABLE_RETENTION"]["resolvedValue"] == "true"
    assert requests.get(f"{GMS}/actuator/prometheus", timeout=30).status_code == 404                        # Spring actuator 가 아니라
    text = requests.get(METRICS, timeout=30).text                                                             # ENABLE_PROMETHEUS=true → JMX exporter javaagent :4318
    assert "jvm_memory_used_bytes" in text and "kafka_consumer_consumer_fetch_manager_metrics_records_lag_max" in text and "metrics_ebeans_connection_pool_size_main_Count" in text
    before = counters()
    q = unique("15metric")
    for _ in range(2):
        gql(graph, 'query($q:String!){ search(input:{type:DATASET, query:$q, start:0, count:1}){ total } }', {"q": q})
    after = counters()
    assert after["metrics_com_datahub_graphql_GraphQLController_search_Count"] - before.get("metrics_com_datahub_graphql_GraphQLController_search_Count", 0) == 2
    assert after["metrics_requestContext_system_sdk_graphql_Count"] - before["metrics_requestContext_system_sdk_graphql_Count"] == 2   # 호출 주체(system)/경로(graphql) 별 요청 수
    r = cli("docker", "check", check=False)
    assert r.returncode != 0 and "system-update is not running" in r.stdout + r.stderr                      # 컨테이너 이름이 달라도 찾는다. 한 번 돌고 끝난 system-update 만 문제 삼는다


def test_datahub_lite_duckdb(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    lite_file = tmp_path / "lite.duckdb"
    (home / ".datahubenv").write_text(f"gms:\n  server: {GMS}\n  token: ''\nlite:\n  type: duckdb\n  config:\n    file: {lite_file}\n")   # datahub lite init 이 쓰는 파일
    env = {"HOME": str(home), "LEARN_LITE_FILE": str(lite_file)}
    r = cli("ingest", "-c", str(ROOT / "recipes/15-operations/lite.yml"), env=env)
    assert "'total_records_written': 3" in r.stdout + r.stderr
    lite = lambda *a: cli("lite", *a, env=env).stdout.strip()
    urn = "urn:li:dataset:(urn:li:dataPlatform:learn,lite.orders,PROD)"
    assert lite("list-urns") == urn
    got = json.loads(lite("get", "--urn", urn))
    assert got["datasetProperties"]["description"] == "lite 설명 v2" and got["globalTags"]["tags"] == [{"tag": "urn:li:tag:lite"}]
    assert json.loads(lite("get", "--urn", urn, "--aspect", "datasetProperties", "--version", "1"))["value"]["customProperties"] == {"k": "v"}   # 버전 1 = 첫 쓰기
    assert [h["version"] for h in json.loads(lite("history", "--urn", urn, "--aspect", "datasetProperties"))] == [1, 2]
    assert lite("ls") == "data_platforms" and lite("ls", "/data_platforms") == "learn" and lite("ls", "/data_platforms/learn/instances") == "default"   # 경로 브라우징 (edge 테이블)
    assert "lite.orders" in lite("ls", "/data_platforms/learn/instances/default/datasets")
    out = tmp_path / "export.json"
    lite("export", "--file", str(out))
    assert [m["aspectName"] for m in json.loads(out.read_text())] == ["datasetProperties", "globalTags"]      # 최신 버전만 MCP 로 내보낸다
    import duckdb
    con = duckdb.connect(str(lite_file), read_only=True)
    assert {t[0] for t in con.sql("show tables").fetchall()} == {"metadata_aspect_v2", "metadata_edge_v2"}
    assert con.sql("select aspect_name, version from metadata_aspect_v2 order by 1, 2").fetchall() == [("datasetProperties", 0), ("datasetProperties", 1), ("datasetProperties", 2), ("globalTags", 0), ("globalTags", 1)]   # GMS 와 같은 0 = 최신 + 번호
