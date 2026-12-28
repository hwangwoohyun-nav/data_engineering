"""notes/12-semi-structured.md 의 증거. JSON 타입은 경로마다 서브컬럼 파일을 만들어 한 필드만 읽을 수 있다(typed hint / SKIP / max_dynamic_paths 와 shared data), String 에 JSON 함수를 쓰면 전체를 읽는다, Array/Map/Nested, Variant/Dynamic."""
import json

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, parts, q, q1, run

S = {"async_insert": 0}


def read_bytes(ch, sql, **settings):
    return int(run(ch, sql, **{"use_query_condition_cache": 0, **settings}).summary["read_bytes"])


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


def event(i):
    d = {"user": {"id": i % 1000, "name": f"n{i % 1000}"}, "event": ["click", "view", "buy"][i % 3], "amount": i % 100,
         "tags": ["a", "b"] if i % 2 else ["c"], "pad": "x" * 100}
    if i % 2 == 0:
        d["amount"] = str(i % 100)                       # 같은 경로에 Int 와 String 이 섞인다
    if i % 1000 == 0:
        d["rare"] = {"deep": {"flag": True}}             # 드문 경로
    return json.dumps(d)


def part_files(ch, db, table, prefix):
    return sorted(f for f in docker_exec("ls", parts(ch, db, table)[0]["path"]).stdout.split() if f.startswith(prefix))


@pytest.fixture(scope="module")
def ev(ch):
    cmd(ch, "CREATE TABLE ev (id UInt64, data JSON, raw String) ORDER BY id SETTINGS min_bytes_for_wide_part = 0")
    ch.insert("ev", [(i, event(i), event(i)) for i in range(200000)], column_names=["id", "data", "raw"], settings=S)
    return "ev"


def test_json_paths_become_dynamic_subcolumns(ch, db, ev):
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'enable_json_type'") == "1"
    assert [r[0] for r in q(ch, "SELECT arrayJoin(distinctJSONPaths(data)) AS p FROM ev ORDER BY p")] == ["amount", "event", "pad", "rare.deep.flag", "tags", "user.id", "user.name"]
    types = {r[0]["keys"]: r[0]["values"] for r in q(ch, "SELECT arrayJoin(distinctJSONPathsAndTypes(data)) FROM ev")}
    assert types["amount"] == ["Int64", "String"] and types["user.id"] == ["Int64"] and types["tags"] == ["Array(Nullable(String))"]   # 경로마다 값에서 타입을 추론
    assert q(ch, "SELECT toTypeName(data.user.id), toTypeName(data.amount), toTypeName(data.rare.deep.flag) FROM ev LIMIT 1") == [("Dynamic", "Dynamic", "Dynamic")]
    assert q(ch, "SELECT data.user.id, data.amount, data.tags, data.rare.deep.flag FROM ev WHERE id IN (0, 1) ORDER BY id") == [(0, "0", ["c"], True), (1, 1, ["a", "b"], None)]   # 없는 경로는 NULL
    files = part_files(ch, db, "ev", "data.")
    assert "data.user%2Eid.Int64.bin" in files and "data.amount.Int64.bin" in files and "data.amount.String.bin" in files   # 경로 × 타입마다 파일
    assert "data.rare%2Edeep%2Eflag.Bool.bin" in files and "data.object_structure.bin" in files
    assert q1(ch, "SELECT data::String FROM ev WHERE id = 0").startswith('{"amount":"0","event":"click"')     # 키는 정렬돼 나온다


def test_reading_one_path_reads_only_that_file(ch, ev):
    one_path = read_bytes(ch, "SELECT sum(data.user.id::UInt32) FROM ev")
    whole_json = read_bytes(ch, "SELECT max(length(data::String)) FROM ev")
    raw_string = read_bytes(ch, "SELECT sum(JSONExtractUInt(raw, 'user', 'id')) FROM ev")
    assert one_path * 10 < raw_string and one_path * 10 < whole_json                                 # 3.4MB vs 40MB
    assert read_bytes(ch, "SELECT sum(simpleJSONExtractUInt(raw, 'id')) FROM ev") == raw_string       # String 은 어떤 함수를 써도 전체를 읽는다
    assert q(ch, "SELECT sum(data.amount.:Int64), sum(toInt64(data.amount.:String)), sum(data.amount::Int64) FROM ev") == [(5000000, 4900000, 9900000)]   # .:T 는 그 타입 값만, ::T 는 변환
    assert q(ch, "SELECT dynamicType(data.amount), count() FROM ev GROUP BY 1 ORDER BY 1") == [("Int64", 100000), ("String", 100000)]
    assert read_bytes(ch, "SELECT count() FROM ev WHERE data.rare.deep.flag = true") < read_bytes(ch, "SELECT count() FROM ev WHERE data.event = 'buy'")


def test_type_hints_skip_and_max_dynamic_paths(ch, db, ev):
    cmd(ch, "CREATE TABLE ev2 (id UInt64, data JSON(max_dynamic_paths = 2, amount Int64, SKIP pad)) ORDER BY id SETTINGS min_bytes_for_wide_part = 0")
    ch.insert("ev2", [(i, event(i)) for i in range(20000) if i % 2], column_names=["id", "data"], settings=S)   # amount 가 숫자인 행만
    assert q(ch, "SELECT toTypeName(data.amount), toTypeName(data.user.id), data.pad FROM ev2 LIMIT 1") == [("Int64", "Dynamic", None)]   # 힌트 경로는 고정 타입, SKIP 은 버린다
    assert q(ch, "SELECT JSONDynamicPaths(data), JSONSharedDataPaths(data) FROM ev2 LIMIT 1") == [(["user.id", "user.name"], ["event", "tags"])]   # 2개까지만 전용 컬럼, 나머지는 shared data
    files = part_files(ch, db, "ev2", "data.")
    assert "data.amount.bin" in files and "data.user%2Eid.Int64.bin" in files and not any(f.startswith("data.event") for f in files)
    assert any(f.startswith("data.object_shared_data.") for f in files)
    typed = read_bytes(ch, "SELECT sum(data.amount) FROM ev2")
    dynamic = read_bytes(ch, "SELECT sum(data.user.id::UInt32) FROM ev2")
    shared = read_bytes(ch, "SELECT count() FROM ev2 WHERE data.event = 'buy'")
    everything = read_bytes(ch, "SELECT count() FROM ev2 WHERE data = '{}'::JSON")
    assert typed < dynamic < shared < everything / 3                                                 # shared data 도 버킷 단위로 일부만 읽는다
    assert err_code(lambda: cmd(ch, 'INSERT INTO ev2 FORMAT JSONEachRow {"id": 1, "data": {"amount": "abc"}}')) == 117   # 힌트 타입에 안 맞으면 INSERT 실패


def test_json_functions_on_string_columns(ch, ev):
    assert q(ch, "SELECT JSONExtractUInt(raw, 'user', 'id'), JSONExtractString(raw, 'event'), JSONExtract(raw, 'tags', 'Array(String)'), JSONHas(raw, 'rare'), JSON_VALUE(raw, '$.user.name'), JSON_QUERY(raw, '$.tags') FROM ev WHERE id = 1") == [(1, "view", ["a", "b"], 0, "n1", '[["a","b"]]')]
    assert q1(ch, "SELECT JSONExtract(raw, 'Tuple(event String, amount Int64)') FROM ev WHERE id = 0") == {"event": "click", "amount": 0}
    assert q1(ch, "SELECT simpleJSONExtractString(raw, 'event') FROM ev WHERE id = 1") == ""          # simpleJSON* 은 콜론 뒤 공백(json.dumps 기본) 이 있으면 못 읽는다
    compact = "'" + json.dumps(json.loads(event(1)), separators=(",", ":")) + "'"
    assert q(ch, f"SELECT simpleJSONExtractString({compact}, 'event'), simpleJSONExtractString({compact}, 'name')") == [("view", "n1")]   # 중첩 깊이를 무시하고 첫 'name' 키


def test_json_column_restrictions(ch, ev):
    assert err_code(lambda: cmd(ch, "CREATE TABLE bad (d JSON) ORDER BY d.a")) == 549                 # JSON/Dynamic/Variant 는 키에 못 쓴다
    cmd(ch, "CREATE TABLE ok (d JSON, k String MATERIALIZED d.a::String) ORDER BY k")                  # 고정 타입 MATERIALIZED 열로
    assert err_code(lambda: q(ch, "SELECT id, tag FROM ev ARRAY JOIN data.tags AS tag WHERE id < 2")) == 53       # 서브컬럼은 Dynamic 이라 캐스팅이 필요
    assert q(ch, "SELECT id, tag FROM ev ARRAY JOIN data.tags::Array(String) AS tag WHERE id < 2 ORDER BY id, tag") == [(0, "c"), (1, "a"), (1, "b")]
    cmd(ch, 'ALTER TABLE ev UPDATE data = \'{"x": 1}\' WHERE id = 5', mutations_sync=1)                # 경로 하나가 아니라 열 전체를 바꾼다
    assert q1(ch, "SELECT data FROM ev WHERE id = 5") == {"x": 1}


def test_array_functions_and_array_join(ch):
    assert q(ch, "SELECT arrayMap(x -> x * 2, [1, 2, 3]), arrayFilter(x -> x % 2 = 0, [1, 2, 3, 4]), arraySum(x -> x, [1, 2]), arraySort([3, 1, 2]), arrayZip([1, 2], ['a', 'b']), arrayExists(x -> x > 2, [1, 2, 3]), arrayFirst(x -> x > 1, [1, 2, 3]), hasAny([1, 2], [2, 3])") == [([2, 4, 6], [2, 4], 3, [1, 2, 3], [(1, "a"), (2, "b")], 1, 2, 1)]
    assert q(ch, "SELECT a, b FROM (SELECT [1, 2] AS x, ['p', 'q'] AS y) ARRAY JOIN x AS a, y AS b") == [(1, "p"), (2, "q")]   # 여러 배열은 나란히(곱이 아님)
    assert q(ch, "SELECT id, a FROM (SELECT 1 AS id, []::Array(UInt8) AS arr) ARRAY JOIN arr AS a") == []
    assert q(ch, "SELECT id, a FROM (SELECT 1 AS id, []::Array(UInt8) AS arr) LEFT ARRAY JOIN arr AS a") == [(1, 0)]       # 빈 배열 행을 남긴다
    assert q(ch, "SELECT groupArray(x), groupUniqArray(x), arrayFlatten([[1], [2, 3]]) FROM (SELECT arrayJoin([1, 2, 2]) AS x)") == [([1, 2, 2], [1, 2], [1, 2, 3])]


def test_map_and_nested(ch, db):
    cmd(ch, "CREATE TABLE m (id UInt64, attrs Map(String, String)) ORDER BY id")
    cmd(ch, "INSERT INTO m SELECT number, map('k1', toString(number), 'k2', 'v') FROM numbers(100000)", **S)
    assert q(ch, "SELECT attrs['k1'], attrs['nope'], mapKeys(attrs), mapContains(attrs, 'k2'), attrs.keys FROM m WHERE id = 7") == [("7", "", ["k1", "k2"], 1, ["k1", "k2"])]   # 없는 키는 기본값
    assert read_bytes(ch, "SELECT count() FROM m WHERE has(attrs.keys, 'k2')") < read_bytes(ch, "SELECT count() FROM m WHERE attrs['k2'] = 'v'")   # Map 은 keys/values 두 배열 서브컬럼
    cmd(ch, "CREATE TABLE n (id UInt64, items Nested(sku String, qty UInt32)) ORDER BY id")
    assert q(ch, "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'n' ORDER BY name") == [("id", "UInt64"), ("items.qty", "Array(UInt32)"), ("items.sku", "Array(String)")]   # flatten_nested=1: 배열 열들로 펼쳐진다
    cmd(ch, "INSERT INTO n VALUES (1, ['a', 'b'], [1, 2])", **S)
    assert q(ch, "SELECT id, items.sku, items.qty FROM n ARRAY JOIN items") == [(1, "a", 1), (1, "b", 2)]
    assert err_code(lambda: cmd(ch, "INSERT INTO n VALUES (2, ['a'], [1, 2])", **S)) == 190           # 같은 Nested 의 배열 길이는 같아야 한다
    cmd(ch, "CREATE TABLE n2 (id UInt64, items Nested(sku String, qty UInt32)) ORDER BY id", flatten_nested=0)
    assert q1(ch, "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'n2' AND name = 'items'") == "Nested(sku String, qty UInt32)"


def test_variant_and_dynamic(ch, db):
    assert err_code(lambda: q(ch, "SELECT [1, 'a']")) == 386                                         # 리터럴 배열은 파서가 공통 타입을 찾다 실패
    assert q1(ch, "SELECT toTypeName(array(1, 'a'))") == "Array(Variant(String, UInt8))"            # 함수 호출은 use_variant_as_common_type=1 로 Variant
    assert q(ch, "SELECT if(number % 2 = 0, number, 'odd') AS v, toTypeName(v) FROM numbers(2)") == [(0, "Variant(String, UInt64)"), ("odd", "Variant(String, UInt64)")]
    cmd(ch, "CREATE TABLE var (id UInt64, v Variant(Int64, String, Array(Int64))) ORDER BY id")
    cmd(ch, "INSERT INTO var VALUES (1, 1), (2, 'a'), (3, [1, 2]), (4, NULL), (5, 1.5)", **S)
    assert q(ch, "SELECT id, v, variantType(v), v.Int64, v.String FROM var ORDER BY id") == [(1, 1, "Int64", 1, None), (2, "a", "String", None, "a"), (3, [1, 2], "Array(Int64)", None, None), (4, None, "None", None, None), (5, "1.5", "String", None, "1.5")]   # 맞는 변형이 없으면 String 으로
    cmd(ch, "CREATE TABLE dyn (id UInt64, d Dynamic(max_types = 2)) ORDER BY id SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, "INSERT INTO dyn SELECT number, multiIf(number % 4 = 0, number::Dynamic, number % 4 = 1, toString(number)::Dynamic, number % 4 = 2, [number]::Dynamic, toDate('2024-01-01')::Dynamic) FROM numbers(1000)", **S)
    assert q(ch, "SELECT dynamicType(d), count(), isDynamicElementInSharedData(d) FROM dyn GROUP BY ALL ORDER BY ALL") == [("Array(UInt64)", 250, True), ("Date", 250, True), ("Int64", 250, False), ("UInt64", 250, False)]   # max_types 를 넘는 타입은 shared data
    files = part_files(ch, db, "dyn", "d.")
    assert "d.Int64.bin" in files and "d.UInt64.bin" in files and "d.SharedVariant.bin" in files and not any("Date" in f for f in files)
    assert err_code(lambda: q(ch, "SELECT d FROM dyn WHERE d = 1")) == 43                             # 타입이 섞인 열은 바로 비교 못 한다
    assert q(ch, "SELECT d FROM dyn WHERE d.UInt64 = 4") == [(4,)]
    assert err_code(lambda: q(ch, "SELECT d FROM dyn ORDER BY d LIMIT 1")) == 44                     # ORDER BY 도 금지
