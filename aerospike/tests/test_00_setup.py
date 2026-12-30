"""notes/00-setup.md 의 증거: CE 버전/피처, 네임스페이스 2개와 저장 엔진, 데이터 모델(namespace/set/record/bin), digest 계산(RIPEMD-160),
키는 기본 저장 안 됨, 이름 한도, info 프로토콜, 노드 ID 구조, 관리 포트, 기본 정책, aql."""
import hashlib
import importlib.metadata
import struct

import aerospike
import pytest
from aerospike import exception as ex

from conftest import CLUSTER_PORTS, HOST, MEM_NS, NS, PORT, aql, asinfo, info, ns_stats, parse_info, set_stats, stats


def test_versions_edition_and_features(client):
    assert importlib.metadata.version("aerospike") == "20.0.0"   # aerospike.__version__ 은 없다 (15.1.0 에서 제거)
    assert info(client, "build") == "8.2.0.2"
    assert info(client, "edition") == "Aerospike Community Edition"
    assert info(client, "version") == "Aerospike Community Edition build 8.2.0.2"
    assert info(client, "status") == "ok"
    assert info(client, "cluster-name") == "learn"
    assert info(client, "partitions") == "4096"                     # 네임스페이스당 파티션 수 (10장)
    feats = set(info(client, "features").split(";"))
    # 클라이언트가 보고 기능을 고르는 피처 플래그. CE 도 CDT/geo/float/udf/배치/파티션 쿼리를 다 가진다
    assert {"cdt-list", "cdt-map", "cdt-index", "geo", "float", "udf", "batch-any", "pquery", "pscans", "sindex-exists"} <= feats


def test_two_namespaces_with_different_storage_engines(client):
    assert info(client, "namespaces") == "test;mem"               # CE 는 최대 2개 (EE 32). 네임스페이스는 설정 파일 전용 → 동적 추가 불가
    test = ns_stats(client, NS)
    mem = ns_stats(client, MEM_NS)
    assert test["storage-engine"] == "device" and test["storage-engine.file[0]"] == "/opt/aerospike/data/test.dat"
    assert test["storage-engine.filesize"] == str(2 * 1024**3) and test["storage-engine.read-page-cache"] == "true"
    assert mem["storage-engine"] == "memory" and mem["storage-engine.data-size"] == str(512 * 1024**2)
    assert "storage-engine.stripe[7]" in mem                      # 메모리 엔진도 8개 stripe 로 device 처럼 블록 관리
    # 공통: 인덱스는 메모리(index-type mem), 복제 1, 기본 TTL 0(영구), nsup 5초(우리 설정), 레코드 최대 1MB
    for ns in (test, mem):
        assert ns["index-type"] == "mem" and ns["replication-factor"] == "1"
        assert ns["default-ttl"] == "0" and ns["nsup-period"] == "5" and ns["max-record-size"] == str(1024**2)
        assert ns["storage-engine.stop-writes-used-pct"] == "70" and ns["stop-writes-sys-memory-pct"] == "90"


def test_record_put_get_shape_and_key_not_stored(client, setname):
    """레코드 = (namespace, set, key) → bins dict. get 은 (key, meta, bins) 튜플을 주고 meta 는 ttl/gen."""
    s = setname("00")
    key = (NS, s, "u1")
    client.put(key, {"name": "kim", "age": 30, "tags": ["a", "b"], "m": {"x": 1}, "f": 1.5, "b": b"\x00\x01", "ok": True})
    k, meta, bins = client.get(key)
    assert bins == {"name": "kim", "age": 30, "tags": ["a", "b"], "m": {"x": 1}, "f": 1.5, "b": b"\x00\x01", "ok": True}
    assert meta == {"ttl": 4294967295, "gen": 1}                # ttl 0xFFFFFFFF = 만료 없음, gen 은 쓰기마다 +1 (01장)
    # 돌아온 키 튜플: (ns, set, user_key, digest). user_key 는 None — 서버는 기본적으로 digest 만 저장한다 (key 정책 SEND 면 저장, 01장)
    assert k[0] == NS and k[1] == s and k[2] is None and isinstance(k[3], bytearray) and len(k[3]) == 20
    # exists 는 (key, meta); 없는 레코드는 meta None (예외 아님)
    assert client.exists(key)[1] == {"ttl": 4294967295, "gen": 1}
    assert client.exists((NS, s, "nope"))[1] is None
    with pytest.raises(ex.RecordNotFound) as e:
        client.get((NS, s, "nope"))
    assert e.value.code == 2
    # 셋은 첫 put 때 암묵적으로 생기고, 레코드를 다 지워도 이름은 남는다 (objects=0)
    assert set_stats(client, NS, s)["objects"] == "1"
    client.remove(key)
    assert set_stats(client, NS, s)["objects"] == "0"


def test_digest_is_ripemd160_of_set_and_typed_key(client, setname):
    """digest(20B) = RIPEMD-160(set 이름 + 키 타입 바이트 + 키 바이트). 네임스페이스는 들어가지 않는다."""
    s = setname("00")

    def ripemd(set_name, type_byte, key_bytes):
        h = hashlib.new("ripemd160")
        h.update(set_name.encode())
        h.update(type_byte + key_bytes)
        return h.hexdigest()

    assert aerospike.calc_digest(NS, s, "u1").hex() == ripemd(s, b"\x03", b"u1")                 # 문자열 키: 타입 3
    assert aerospike.calc_digest(NS, s, 1).hex() == ripemd(s, b"\x01", struct.pack(">q", 1))       # 정수 키: 타입 1 + 8바이트 big-endian
    assert aerospike.calc_digest(NS, s, bytearray(b"1")).hex() == ripemd(s, b"\x04", b"1")      # bytearray 키: blob 타입 4
    assert aerospike.calc_digest(NS, s, "u1") == aerospike.calc_digest(MEM_NS, s, "u1")          # 네임스페이스 무관
    assert aerospike.calc_digest(NS, s, "u1") != aerospike.calc_digest(NS, s + "2", "u1")        # 셋은 digest 에 들어간다
    assert aerospike.calc_digest(NS, s, 1) != aerospike.calc_digest(NS, s, "1")                 # 1 과 "1" 은 다른 레코드
    # 서버가 돌려주는 digest 와 같다
    client.put((NS, s, 1), {"a": 1})
    assert client.get((NS, s, 1))[0][3] == aerospike.calc_digest(NS, s, 1)
    # 파티션 ID = digest 앞 12비트 (little-endian) → 0~4095
    d = aerospike.calc_digest(NS, s, 1)
    assert 0 <= ((d[0] | (d[1] << 8)) & 0xFFF) < 4096
    # Python bytes 키는 문자열 키로 취급된다 (calc_digest 는 거부, put 은 str 과 같은 digest)
    with pytest.raises(TypeError):
        aerospike.calc_digest(NS, s, b"1")
    client.put((NS, s, b"1"), {"a": 2})
    assert client.get((NS, s, "1"))[2] == {"a": 2}
    # set 이 None 이면 셋 없는 레코드 (sets 목록에 안 나온다)
    client.put((NS, None, "noset"), {"a": 3})
    assert client.get((NS, None, "noset"))[0][1] is None
    client.remove((NS, None, "noset"))


def test_name_limits(client, setname):
    s = setname("00")
    with pytest.raises(ex.ParamError) as e:                      # 셋 이름 64자: 클라이언트가 먼저 거른다 (code -2)
        client.put((NS, "x" * 64, "k"), {"a": 1})
    assert e.value.code == -2
    with pytest.raises(ex.BinNameError) as e:                    # bin 이름 16자: 서버 오류 21
        client.put((NS, s, "k"), {"a" * 16: 1})
    assert e.value.code == 21 and "15 characters" in e.value.msg
    with pytest.raises(ex.NamespaceNotFound) as e:               # 네임스페이스는 미리 설정돼 있어야 한다 (20)
        client.put(("nope", s, "k"), {"a": 1})
    assert e.value.code == 20
    client.put((NS, s, "k"), {"a" * 15: 1})                      # 15자 bin, 63자 셋은 된다
    client.put((NS, "y" * 63, "k"), {"a": 1})
    client.remove((NS, "y" * 63, "k"))


def test_info_protocol_and_node_id(client):
    """info 는 '명령\\t응답' 텍스트 프로토콜. 응답은 k=v;k=v (statistics) 또는 k=v:k=v (sets)."""
    st = stats(client)
    assert st["cluster_size"] == "1" and st["cluster_principal"] == st["paxos_principal"]
    assert int(st["client_connections"]) >= 1 and int(st["process_rss_bytes"]) > 0   # process_rss_bytes 는 8.2 추가
    node = info(client, "node")
    # 노드 ID = fabric 포트(3001 = 0xBB9) + MAC 주소 6바이트 → 'BB9' 로 시작하는 15자리 hex. node-id 를 설정하면 그 값 (클러스터 장)
    assert node.startswith("BB9") and len(node) == 15 and node == st["cluster_principal"]
    assert client.get_node_names() == [{"address": HOST, "port": PORT, "node_name": node}]
    # service 는 컨테이너 IP, service-clear-alt 는 우리가 광고한 호스트 주소 → 클라이언트는 use_services_alternate 로 후자를 쓴다
    assert info(client, "service").endswith(":3000") and not info(client, "service").startswith("127.")
    assert info(client, "service-clear-alt") == f"127.0.0.1:{PORT}"
    # get-config 로 설정 조회
    svc = parse_info(info(client, "get-config:context=service"))
    assert svc["proto-fd-max"] == "15000" and svc["node-id"] == node
    # info_all 은 노드별 dict
    assert set(client.info_all("build")) == {node}
    # 8.1+ 관리 포트 3003 (proto-fd-max 에 안 걸린다). 컨테이너 안 asinfo 로 확인
    assert asinfo("-p", "3003", "-v", "status") == "ok"
    assert asinfo("-p", "3003", "-v", "namespaces") == "test;mem"


def test_default_policies(client):
    """클라이언트 기본 정책: 읽기는 재시도 2회, 쓰기는 0회(멱등 아님), 쿼리/스캔은 total_timeout 0(무한)."""
    p = client.get_policies()
    assert p["read"]["max_retries"] == 2 and p["write"]["max_retries"] == 0
    assert p["read"]["socket_timeout"] == 30000 and p["query"]["total_timeout"] == 0 and p["query"]["max_retries"] == 5
    assert p["write"]["key"] == aerospike.POLICY_KEY_DIGEST == 0        # 키 저장 안 함이 기본
    assert p["write"]["exists"] == aerospike.POLICY_EXISTS_IGNORE == 0  # upsert
    assert p["write"]["gen"] == aerospike.POLICY_GEN_IGNORE == 0
    assert p["read"]["replica"] == aerospike.POLICY_REPLICA_SEQUENCE == 2
    assert p["write"]["commit_level"] == aerospike.POLICY_COMMIT_LEVEL_ALL == 0
    assert p["write"]["durable_delete"] is False                           # CE 는 켜도 거부된다 (09장)
    # conftest 가 read/write total_timeout 을 5000 으로 올렸고 나머지(operate/remove/apply) 는 기본 1000
    assert p["read"]["total_timeout"] == 5000 and p["operate"]["total_timeout"] == 1000


def test_aql_tool_sees_the_same_record(client, setname):
    s = setname("00")
    client.put((NS, s, "u1"), {"name": "kim", "age": 30})
    out = aql(f"select * from {NS}.{s}")
    assert '"kim"' in out and "1 row" in out
    out = aql("show namespaces")
    assert '"test"' in out and '"mem"' in out


def test_cluster_profile_is_optional(client):
    """클러스터 프로필(13010~13030) 은 10~11장에서 쓴다. 여기서는 떠 있으면 3 노드임을 확인만 하고 없으면 넘어간다."""
    try:
        c = aerospike.client({"hosts": [(HOST, CLUSTER_PORTS[0])], "use_services_alternate": True, "connect_timeout": 1000}).connect()
    except ex.AerospikeError:
        pytest.skip("클러스터 프로필이 떠 있지 않음")
    try:
        assert len(c.get_node_names()) == 3
        assert info(c, "cluster-name") == "learn-cluster"
    finally:
        c.close()
