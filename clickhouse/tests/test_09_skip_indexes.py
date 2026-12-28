"""notes/09-skip-indexes.md 의 증거. 데이터 스키핑 인덱스 종류별로 어떤 데이터/조건에서 granule 을 건너뛰는지, 그리고 측정을 왜곡하는 query condition cache 를 본다."""
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, parts, q, q1, rows, run

S = {"async_insert": 0}
NC = {"use_query_condition_cache": 0}


def read_rows(ch, sql, **settings):
    return int(run(ch, sql, **{**NC, **settings}).summary["read_rows"])


def skip_granules(ch, sql, index):
    """EXPLAIN indexes=1 에서 해당 Skip 인덱스가 남긴 'Granules: a/b' 문자열."""
    lines = [r[0].strip() for r in q(ch, "EXPLAIN indexes = 1 " + sql)]
    i = lines.index(f"Name: {index}")
    return next(l for l in lines[i:] if l.startswith("Granules:"))


QUERIES = {
    "ts": "SELECT count() FROM e WHERE ts BETWEEN '2024-01-05' AND '2024-01-06'",      # 정렬 키와 같이 증가 (국소적)
    "rnd": "SELECT count() FROM e WHERE rnd = 777",                                       # 무작위 (모든 granule 에 흩어짐)
    "status": "SELECT count() FROM e WHERE status = 'fatal'",                              # 드문 값
    "email": "SELECT count() FROM e WHERE email = 'user123@example.com'",                 # 고카디널리티 문자열 동등
    "like": "SELECT count() FROM e WHERE msg LIKE '%timeout%'",                            # 부분 문자열
}


@pytest.fixture(scope="module")
def e(ch):
    cmd(ch, "CREATE TABLE e (k UInt64, ts DateTime, rnd UInt32, status LowCardinality(String), email String, msg String) ORDER BY k SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, """INSERT INTO e SELECT number, toDateTime('2024-01-01') + number, cityHash64(number) % 1000000,
                 ['ok', 'warn', 'error', 'fatal'][1 + (number % 1000 = 0) + (number % 97 = 0) + (number % 10 = 0)],
                 concat('user', toString(number % 50000), '@example.com'),
                 concat('request ', toString(number), if(number % 5000 = 0, ' timeout while connecting', ' served fine'))
               FROM numbers(2000000)""", max_insert_threads=1, **S)
    cmd(ch, "OPTIMIZE TABLE e FINAL")
    return "e"


def test_query_condition_cache_skews_read_rows(ch, e):
    sql = "SELECT count() FROM e WHERE rnd = 777"
    assert q1(ch, "SELECT value FROM system.settings WHERE name = 'use_query_condition_cache'") == "1"
    first, second = int(run(ch, sql).summary["read_rows"]), int(run(ch, sql).summary["read_rows"])
    assert first == 2000000 and second == 16 * 8192                                          # 두 번째 실행은 인덱스 없이도 조건에 맞는 granule 만 읽는다
    assert read_rows(ch, sql) == 2000000                                                      # 캐시를 끄면 다시 전체
    assert q1(ch, "SELECT count() FROM system.query_condition_cache") >= 1


def test_add_index_defines_only_materialize_fills_existing_parts(ch, db, e):
    assert {k: read_rows(ch, v) for k, v in QUERIES.items()} == {k: 2000000 for k in QUERIES}
    cmd(ch, "ALTER TABLE e ADD INDEX ts_mm ts TYPE minmax GRANULARITY 1")
    cmd(ch, "ALTER TABLE e ADD INDEX rnd_mm rnd TYPE minmax GRANULARITY 1")
    cmd(ch, "ALTER TABLE e ADD INDEX status_set status TYPE set(10) GRANULARITY 4")
    cmd(ch, "ALTER TABLE e ADD INDEX email_bf email TYPE bloom_filter(0.01) GRANULARITY 1")
    cmd(ch, "ALTER TABLE e ADD INDEX msg_tok msg TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 1")
    assert {k: read_rows(ch, v) for k, v in QUERIES.items()} == {k: 2000000 for k in QUERIES}   # 정의만 있고 기존 파트엔 데이터가 없다
    assert q1(ch, "SELECT secondary_indices_compressed_bytes FROM system.parts WHERE database = {db:String} AND table = 'e' AND active", {"db": db}) == 0
    for name in ["ts_mm", "rnd_mm", "status_set", "email_bf", "msg_tok"]:
        cmd(ch, f"ALTER TABLE e MATERIALIZE INDEX {name}", mutations_sync=1)                  # mutation
    assert q1(ch, "SELECT secondary_indices_compressed_bytes FROM system.parts WHERE database = {db:String} AND table = 'e' AND active", {"db": db}) > 0
    files = docker_exec("ls", parts(ch, db, "e")[0]["path"]).stdout.split()
    assert "skp_idx.packed" in files and "skp_idx_email_bf.idx" in files and "skp_idx_msg_tok.idx" in files   # 작은 인덱스는 packed 파일 하나에, 큰 것은 따로


def test_minmax_works_only_for_locally_ordered_data(ch, e):
    assert read_rows(ch, QUERIES["ts"]) == 11 * 8192 and skip_granules(ch, QUERIES["ts"], "ts_mm") == "Granules: 11/245"      # ts 는 k 와 같이 증가 → 하루치 granule 만
    assert read_rows(ch, QUERIES["rnd"]) == 242 * 8192 and skip_granules(ch, QUERIES["rnd"], "rnd_mm") == "Granules: 242/245"  # 무작위 열의 min/max 는 거의 전 범위 → 쓸모없음
    assert read_rows(ch, QUERIES["ts"], use_skip_indexes=0) == 2000000
    with pytest.raises(DatabaseError) as err:
        q(ch, "SELECT count() FROM e WHERE k = 5", force_data_skipping_indices="rnd_mm")
    assert "Code: 277" in str(err.value)                                                       # 인덱스가 못 쓰이면 오류로 알려 준다


def test_set_and_bloom_filter(ch, e):
    assert read_rows(ch, QUERIES["status"]) == 84 * 8192 and skip_granules(ch, QUERIES["status"], "status_set") == "Granules: 84/245"   # set: 블록(4 granule) 안의 값 집합
    assert read_rows(ch, QUERIES["email"]) == 40 * 8192 and skip_granules(ch, QUERIES["email"], "email_bf") == "Granules: 40/245"        # bloom: 동등/IN
    assert read_rows(ch, "SELECT count() FROM e WHERE email IN ('user123@example.com', 'user9@example.com')") == 40 * 8192
    assert read_rows(ch, "SELECT count() FROM e WHERE email LIKE 'user123@%'") == 2000000      # bloom_filter 는 LIKE 를 못 쓴다
    sizes = dict(q(ch, "SELECT name, data_compressed_bytes FROM system.data_skipping_indices WHERE database = currentDatabase() AND name IN ('status_set', 'email_bf', 'ts_mm')"))
    assert sizes["ts_mm"] < 3000 and sizes["status_set"] < 1000 and sizes["email_bf"] > 2000000   # bloom 은 granule 마다 비트맵이라 크다


def test_token_bloom_filter_needs_whole_tokens_and_locality(ch, e):
    assert read_rows(ch, QUERIES["like"]) == 2000000 and skip_granules(ch, QUERIES["like"], "msg_tok") == "Granules: 245/245"   # '%timeout%' 은 토큰 경계가 없어 못 쓴다
    assert read_rows(ch, "SELECT count() FROM e WHERE msg LIKE 'request 5000 %'") == 8192            # 완전한 토큰이 있으면 쓴다
    assert read_rows(ch, "SELECT count() FROM e WHERE hasToken(msg, 'timeout')") == 244 * 8192       # 쓰긴 하지만 'timeout' 이 5000행마다 있어 모든 granule 에 존재 → 효과 없음
    assert q1(ch, "SELECT count() FROM e WHERE hasToken(msg, 'timeout')") == 400


def test_text_index_counts_without_reading_rows(ch, db, e):
    cmd(ch, "ALTER TABLE e ADD INDEX msg_text msg TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1")
    cmd(ch, "ALTER TABLE e MATERIALIZE INDEX msg_text", mutations_sync=1)
    assert q1(ch, "SELECT count() FROM e WHERE hasAnyTokens(msg, ['timeout'])") == 400
    assert q1(ch, "SELECT count() FROM e WHERE hasAllTokens(msg, ['timeout', 'connecting'])") == 400
    plan = "\n".join(r[0] for r in q(ch, "EXPLAIN indexes = 1 SELECT count() FROM e WHERE hasAnyTokens(msg, ['timeout'])"))
    assert "ReadFromTextIndexCount" in plan and "Trivial count from text index" in plan             # 역색인의 posting list 로 세고 데이터는 안 읽는다
    assert skip_granules(ch, "SELECT k FROM e WHERE hasAnyTokens(msg, ['timeout'])", "msg_text") == "Granules: 244/245"   # 행을 꺼내야 하면 여전히 granule 단위
    sizes = dict(q(ch, "SELECT name, data_compressed_bytes FROM system.data_skipping_indices WHERE database = currentDatabase() AND name IN ('msg_text', 'msg_tok')"))
    assert sizes["msg_text"] > sizes["msg_tok"] > 5000000


def test_new_parts_get_indexes_and_drop_index(ch, db, e):
    cmd(ch, "INSERT INTO e VALUES (9000000, '2030-01-01 00:00:00', 777, 'fatal', 'new@example.com', 'brand new timeout')", **S)
    new = [p for p in rows(ch, "SELECT name, secondary_indices_compressed_bytes AS b FROM system.parts WHERE database = {db:String} AND table = 'e' AND active ORDER BY name", {"db": db}) if p["name"].startswith("all_9")]
    assert new and new[0]["b"] > 0                                                              # INSERT 때 같이 만들어진다 (materialize_skip_indexes_on_insert = 1)
    cmd(ch, "ALTER TABLE e DROP INDEX rnd_mm")
    assert read_rows(ch, QUERIES["rnd"]) == 2000001
