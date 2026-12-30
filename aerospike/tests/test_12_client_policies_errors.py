"""notes/12-client-policies-errors.md 의 증거: 정책 3단계(기본값 → client config policies → 호출 policy), 기본값(쓰기 max_retries 0/읽기 2/query 5, operate·remove·batch total_timeout 1000),
알 수 없는 정책 키는 무시(validate_keys 로 거부), 예외 계층(ClientError -1 / ServerError 1 / TimeoutError 9) 과 속성(code/msg/file/line/in_doubt), 쓰기 타임아웃의 in_doubt,
ParamError -2 사례, 닫힌 클라이언트 ClusterError 11, 연결 실패/cluster_name 불일치, CE 에서 EE 전용(compress 25, admin 51), 사용자 serializer 는 str 반환·SERIALIZER_JSON, 클라이언트 metrics."""
import json
import time

import aerospike
import pytest
from aerospike import exception as ex
from aerospike_helpers import expressions as exp
from aerospike_helpers import metrics
from aerospike_helpers.operations import expression_operations as eo

from conftest import HOST, NS, PORT, aql, connect


def test_policy_layers_and_defaults(client, setname):
    s = setname("12")
    pol = client.get_policies()
    assert set(pol) >= {"read", "write", "apply", "remove", "query", "scan", "operate", "info", "admin", "batch", "batch_apply", "batch_remove", "batch_write", "batch_parent_write", "txn_verify", "txn_roll"}
    # conftest.connect 가 read/write total_timeout 5000 을 줬다. 나머지는 C 클라이언트 기본값
    assert pol["write"]["total_timeout"] == 5000 and pol["read"]["total_timeout"] == 5000
    assert pol["operate"]["total_timeout"] == 1000 and pol["remove"]["total_timeout"] == 1000 and pol["batch"]["total_timeout"] == 1000 and pol["query"]["total_timeout"] == 0
    assert pol["write"]["max_retries"] == 0 and pol["operate"]["max_retries"] == 0 and pol["read"]["max_retries"] == 2 and pol["batch"]["max_retries"] == 2 and pol["query"]["max_retries"] == 5
    assert pol["write"]["socket_timeout"] == 30000 and pol["write"]["sleep_between_retries"] == 0 and pol["write"]["timeout_delay"] == 3000
    assert pol["write"]["key"] == aerospike.POLICY_KEY_DIGEST and pol["write"]["commit_level"] == aerospike.POLICY_COMMIT_LEVEL_ALL and pol["read"]["replica"] == aerospike.POLICY_REPLICA_SEQUENCE
    assert pol["read"]["read_mode_ap"] == aerospike.POLICY_READ_MODE_AP_ONE and pol["info"] == {"timeout": 1000}
    # client config 의 policies 가 기본값을 덮고, 호출 policy 가 그 위를 덮는다
    c2 = aerospike.client({"hosts": [(HOST, PORT)], "use_services_alternate": True,
                           "policies": {"write": {"key": aerospike.POLICY_KEY_SEND, "total_timeout": 1234}, "read": {"total_timeout": 777}}}).connect()
    try:
        assert c2.get_policies()["write"]["key"] == aerospike.POLICY_KEY_SEND and c2.get_policies()["write"]["total_timeout"] == 1234 and c2.get_policies()["read"]["total_timeout"] == 777
        def key_stored(k):   # 서버에 키가 저장됐는지는 KeyExists 표현식으로 본다 (get 의 key 는 요청에서 되돌려 줄 수도 있어 증거가 아니다)
            return client.operate((NS, s, k), [eo.expression_read("ke", exp.KeyExists().compile())])[2]["ke"]
        c2.put((NS, s, "sk"), {"a": 1})
        assert key_stored("sk") is True                                                   # config 의 key SEND 가 적용되어 키가 저장됨
        assert c2.get((NS, s, "sk"))[0][2] is None                                        # 저장돼 있어도 읽기 policy 에 key SEND 가 없으면 돌려주지 않는다
        assert c2.get((NS, s, "sk"), policy={"key": aerospike.POLICY_KEY_SEND})[0][2] == "sk"
        c2.put((NS, s, "sk2"), {"a": 1}, policy={"key": aerospike.POLICY_KEY_DIGEST})
        assert key_stored("sk2") is True                                                  # 함정: DIGEST(=0) 는 "미지정" 과 같은 값이라 config 의 SEND 를 못 되돌린다
        client.put((NS, s, "sk4"), {"a": 1})
        assert key_stored("sk4") is False and client.get((NS, s, "sk4"), policy={"key": aerospike.POLICY_KEY_SEND})[0][2] == "sk4"   # 저장 안 됐는데도 돌려준다
    finally:
        c2.close()
    # 모르는 정책 키는 조용히 무시된다. validate_keys=True 로 만들어야 ParamError
    assert client.put((NS, s, "x"), {"a": 1}, policy={"bogus": 1}) == 0
    with pytest.raises(ex.ParamError):
        client.put((NS, s, "x"), {"a": 1}, policy={"total_timeout": "abc"})
    c3 = aerospike.client({"hosts": [(HOST, PORT)], "use_services_alternate": True, "validate_keys": True}).connect()
    try:
        with pytest.raises(ex.ParamError):
            c3.put((NS, s, "x"), {"a": 1}, policy={"bogus": 1})
    finally:
        c3.close()


def test_exception_hierarchy_and_attributes(client, setname):
    s = setname("12")
    assert issubclass(ex.RecordNotFound, ex.RecordError) and issubclass(ex.RecordError, ex.ServerError) and issubclass(ex.ServerError, ex.AerospikeError)
    assert issubclass(ex.ParamError, ex.ClientError) and issubclass(ex.ConnectionError, ex.ClientError) and issubclass(ex.TimeoutError, ex.AerospikeError)
    assert (ex.ClientError.code, ex.ServerError.code, ex.TimeoutError.code) == (-1, 1, 9)        # 음수 = 클라이언트, 양수 = 서버, 9 = 타임아웃
    assert (ex.RecordNotFound.code, ex.RecordGenerationError.code, ex.RecordExistsError.code, ex.BinNotFound.code, ex.FilteredOut.code,
            ex.ForbiddenError.code, ex.ServerFull.code, ex.UDFError.code, ex.IndexNotFound.code, ex.NamespaceNotFound.code) == (2, 3, 5, 17, 27, 22, 8, 100, 201, 20)
    assert (ex.ParamError.code, ex.ConnectionError.code, ex.BatchFailed.code, ex.NoResponse.code, ex.MaxRetriesExceeded.code, ex.ClusterError.code) == (-2, -10, -16, -15, -12, 11)
    with pytest.raises(ex.RecordNotFound) as e:
        client.get((NS, s, "nope"))
    err = e.value
    assert err.code == 2 and err.msg.endswith("AEROSPIKE_ERR_RECORD_NOT_FOUND") and err.msg.startswith("127.0.0.1:13000")   # 메시지 앞에 노드 주소
    assert err.file.endswith(".c") and err.line > 0 and err.in_doubt is False and err.subcode == 0
    assert isinstance(err, ex.ServerError) and err.args[0] == 2                                   # except ServerError 로 묶어 잡을 수 있다
    # 서버에 못 보낸 클라이언트 쪽 오류들은 전부 ParamError(-2)
    with pytest.raises(ex.ParamError, match="Cannot serialize: SERIALIZER_NONE"):
        client.put((NS, s, "o"), {"a": object()})
    with pytest.raises(ex.ParamError, match="key is invalid"):
        client.put((NS, "s" * 70, "o"), {"a": 1})
    with pytest.raises(ex.NamespaceNotFound, match="Invalid namespace"):                             # 네임스페이스는 서버가 거른다 (20)
        client.get(("nons", s, "o"))


def test_timeouts_and_in_doubt(client, setname):
    """쓰기 타임아웃은 '적용됐는지 모름' 상태다 — in_doubt=True. 실제로는 적용돼 있을 수 있다."""
    s = setname("12")
    big = bytearray(b"z" * 900_000)
    err = None
    for i in range(30):                                                                             # 로컬이라 1ms 안에 끝날 때도 있어 타임아웃이 날 때까지 반복
        try:
            client.put((NS, s, f"big{i}"), {"b": big}, policy={"total_timeout": 1, "max_retries": 0})
        except ex.TimeoutError as e:
            err = e
            break
    assert err is not None and err.code == 9 and err.in_doubt is True and "total=1" in err.msg
    time.sleep(0.5)
    assert client.exists((NS, s, f"big{i}"))[1] is not None                                        # 서버는 받아서 처리했다 — 타임아웃 ≠ 미적용
    # 서버 오류는 재시도 대상이 아니다: RecordNotFound 에 max_retries 를 줘도 즉시 돌아온다
    t0 = time.time()
    with pytest.raises(ex.RecordNotFound):
        client.get((NS, s, "nope"), policy={"max_retries": 3, "sleep_between_retries": 300})
    assert time.time() - t0 < 0.3


def test_connection_errors_and_closed_client(setname):
    t0 = time.time()
    with pytest.raises(ex.ConnectionError) as e:                                                    # 포트가 닫혀 있으면 -10, connect_timeout 안에
        aerospike.client({"hosts": [(HOST, 1)], "connect_timeout": 500}).connect()
    assert e.value.code == -10 and "Failed to connect" in e.value.msg and time.time() - t0 < 5
    with pytest.raises(ex.ClientError, match="Invalid node"):                                       # cluster_name 이 다르면 노드를 거부
        aerospike.client({"hosts": [(HOST, PORT)], "use_services_alternate": True, "cluster_name": "wrong"}).connect()
    c = connect()
    assert c.is_connected()
    c.close()
    assert not c.is_connected()
    with pytest.raises(ex.ClusterError) as e:                                                       # 닫힌 뒤 쓰면 11
        c.get((NS, setname("12"), "x"))
    assert e.value.code == 11 and "No connection" in e.value.msg


def test_enterprise_only_features_on_ce(client, setname):
    s = setname("12")
    with pytest.raises(ex.AerospikeError) as e:                                                     # 8.2 wire compression 은 EE
        client.put((NS, s, "cmp"), {"b": bytearray(b"a" * 20000)}, policy={"compress": True})
    assert e.value.code == 25 and "ENTERPRISE_ONLY" in e.value.msg
    with pytest.raises(ex.SecurityNotSupported) as e:                                                # 보안(사용자/역할) 도 EE
        client.admin_query_users_info()
    assert e.value.code == 51
    assert client.put((NS, s, "cl"), {"a": 1}, policy={"commit_level": aerospike.POLICY_COMMIT_LEVEL_MASTER}) == 0   # AP 정책들은 CE 에서도 받는다
    assert client.get((NS, s, "cl"), policy={"read_mode_ap": aerospike.POLICY_READ_MODE_AP_ALL})[2] == {"a": 1}


class Point:
    def __init__(self, x, y):
        self.x, self.y = x, y

    def __eq__(self, other):
        return (self.x, self.y) == (other.x, other.y)


def test_user_serializer_and_json(client, setname):
    """지원 안 되는 타입은 기본(SERIALIZER_NONE) 에선 ParamError. 사용자 serializer 는 str 을 돌려줘야 하고 blob 으로 저장된다."""
    s = setname("12")
    aerospike.set_serializer(lambda v: json.dumps(v.__dict__))
    aerospike.set_deserializer(lambda b: Point(**json.loads(b)))
    try:
        client.put((NS, s, "p"), {"p": Point(1, 2)}, serializer=aerospike.SERIALIZER_USER)
        assert client.get((NS, s, "p"))[2]["p"] == Point(1, 2)
        assert "7B 22 78 22" in aql(f"SELECT * FROM test.{s} WHERE PK='p'")                           # aql 에선 바이트 덤프('{"x"…') = blob
        aerospike.set_serializer(lambda v: b"\x80")                                                 # bytes 를 돌려주면 실패
        with pytest.raises(ex.ClientError, match="Unable to set as_bytes"):
            client.put((NS, s, "p2"), {"p": Point(1, 2)}, serializer=aerospike.SERIALIZER_USER)
    finally:
        aerospike.unset_serializers()
    client.put((NS, s, "j"), {"p": {"x": 1}}, serializer=aerospike.SERIALIZER_JSON)
    assert client.get((NS, s, "j"))[2] == {"p": {"x": 1}} and "MAP('{\"x\":1}')" in aql(f"SELECT * FROM test.{s} WHERE PK='j'")   # dict 는 네이티브 MAP 그대로
    with pytest.raises(ex.ParamError):
        client.put((NS, s, "p3"), {"p": Point(1, 2)})


def test_client_metrics(setname, tmp_path):
    s = setname("12")
    c = connect()
    try:
        c.enable_metrics(metrics.MetricsPolicy(interval=1, report_dir=str(tmp_path)))      # 기본 report_dir="." 에 metrics-*.log 를 쓴다
        for i in range(5):
            c.put((NS, s, i), {"a": 1})
            c.get((NS, s, i))
        st = c.get_stats()
        assert isinstance(st, metrics.ClusterStats) and st.retry_count == 0 and len(st.nodes) == 1
        n = st.nodes[0]
        assert (n.address, n.port) == (HOST, PORT) and n.name.startswith("BB9") and n.error_count == 0 and n.timeout_count == 0
        assert n.conns.opened >= 1 and n.conns.in_pool >= 1 and n.conns.in_use == 0                   # 동기 클라이언트: 요청 끝나면 풀로 반납
        c.disable_metrics()
    finally:
        c.close()
