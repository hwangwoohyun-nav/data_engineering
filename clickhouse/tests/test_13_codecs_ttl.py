"""notes/13-codecs-ttl.md 의 증거. 압축 코덱(크기 기반 기본값, 특수 코덱은 맞는 데이터에서만, MODIFY 는 새 파트부터, 정렬 순서가 압축을 바꾼다) 과 TTL(머지가 지운다, INSERT 는 안 거른다, 열/그룹/WHERE/RECOMPRESS, TO DISK 는 정책 필요)."""
import time

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, docker_exec, flush_logs, parts, q, q1, wait_for

S = {"async_insert": 0}


def err_code(fn):
    with pytest.raises(DatabaseError) as err:
        fn()
    return int(str(err.value).split("Code: ")[1].split(".")[0])


def col_sizes(ch, table):
    return {r[0]: (r[1], r[2]) for r in q(ch, "SELECT name, data_compressed_bytes, data_uncompressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = {t:String}", {"t": table})}


def part_col_bytes(ch, table, column):
    return dict(q(ch, "SELECT name, column_data_compressed_bytes FROM system.parts_columns WHERE database = currentDatabase() AND table = {t:String} AND column = {c:String} AND active ORDER BY name", {"t": table, "c": column}))


def merge_reasons(ch, table):
    flush_logs(ch)
    return q(ch, "SELECT part_name, merge_reason, rows FROM system.part_log WHERE database = currentDatabase() AND table = {t:String} AND event_type = 'MergeParts' ORDER BY event_time_microseconds", {"t": table})


def test_default_codec_depends_on_part_size(ch, db):
    cmd(ch, "CREATE TABLE small (x UInt64) ORDER BY tuple()")
    cmd(ch, "CREATE TABLE big (x UInt64) ORDER BY tuple()")
    cmd(ch, "INSERT INTO small SELECT cityHash64(number) FROM numbers(1000000)", **S)                  # 8MB
    cmd(ch, "INSERT INTO big SELECT cityHash64(number) FROM numbers(14000000)", max_insert_threads=1, **S)   # 112MB
    cmd(ch, "OPTIMIZE TABLE big FINAL")
    assert q(ch, "SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 'small'") == [("",)]   # 열에 명시가 없으면 비어 있다
    assert q1(ch, "SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 'small' AND active") == "LZ4"
    assert q1(ch, "SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 'big' AND active") == "ZSTD(3)"   # 26.x: 100MB 이상 파트는 ZSTD(3)
    assert docker_exec("cat", parts(ch, db, "big")[0]["path"] + "default_compression_codec.txt").stdout.strip() == "CODEC(ZSTD(3))"


@pytest.fixture(scope="module")
def cx(ch):
    cmd(ch, """CREATE TABLE cx (
        ts DateTime CODEC(LZ4), ts_dd DateTime CODEC(DoubleDelta, LZ4), ts_d DateTime CODEC(Delta, LZ4), ts_t64 DateTime CODEC(T64, LZ4), ts_zstd DateTime CODEC(ZSTD(3)),
        seq UInt64 CODEC(LZ4), seq_dd UInt64 CODEC(DoubleDelta, LZ4),
        gauge Float64 CODEC(LZ4), gauge_g Float64 CODEC(Gorilla, LZ4), gauge_fpc Float64 CODEC(FPC),
        rnd UInt32 CODEC(LZ4), rnd_zstd UInt32 CODEC(ZSTD), rnd_none UInt32 CODEC(NONE),
        s String CODEC(LZ4), s_zstd String CODEC(ZSTD(3)), s_lc LowCardinality(String) CODEC(LZ4)
    ) ORDER BY ts SETTINGS min_bytes_for_wide_part = 0""")
    cmd(ch, """INSERT INTO cx SELECT t, t, t, t, t, number, number, g, g, g, r, r, r, st, st, st
               FROM (SELECT toDateTime('2024-01-01') + number AS t, number, 100 + sin(number / 100) * 10 + (cityHash64(number) % 100) / 1000 AS g,
                            cityHash64(number) % 100000000 AS r, ['ok', 'warn', 'error'][1 + number % 3] AS st FROM numbers(2000000))""", max_insert_threads=1, **S)
    cmd(ch, "OPTIMIZE TABLE cx FINAL")
    return col_sizes(ch, "cx")


def test_specialized_codecs_only_help_matching_data(ch, cx):
    c = {k: v[0] for k, v in cx.items()}
    assert c["ts"] > 8_000_000 and c["ts_zstd"] > 5_000_000                                            # 1초씩 증가하는 타임스탬프: 범용 압축은 거의 못 줄인다
    assert c["ts_dd"] < 10_000 < c["ts_d"] < 50_000 < c["ts_t64"] < 500_000                           # DoubleDelta(등차) < Delta < T64
    assert c["seq_dd"] < 20_000 and c["seq"] > 8_000_000
    assert 0.7 < c["gauge_g"] / c["gauge"] < 0.9 and 0.7 < c["gauge_fpc"] / c["gauge"] < 0.9          # 잡음 섞인 실수는 Gorilla/FPC 도 20% 남짓
    assert c["rnd_none"] <= c["rnd"] <= c["rnd_zstd"] * 1.1 and c["rnd_zstd"] > 7_000_000              # 무작위 값은 아무 코덱도 소용없다
    assert c["s_zstd"] * 5 < c["s"]                                                                    # 반복 문자열은 ZSTD 가 LZ4 보다 5배+
    assert cx["s_lc"][1] < cx["s"][1] / 10                                                             # LowCardinality 는 압축 전 크기부터 1/10
    assert q(ch, "SELECT name, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 'cx' AND name IN ('ts_dd', 'rnd_none')") == [("ts_dd", "CODEC(DoubleDelta, LZ4)"), ("rnd_none", "CODEC(NONE)")]
    assert err_code(lambda: cmd(ch, "CREATE TABLE bad (x UInt64 CODEC(Delta)) ORDER BY tuple()")) == 36          # Delta 혼자는 압축이 아니다
    assert err_code(lambda: cmd(ch, "CREATE TABLE bad (s String CODEC(Delta, LZ4)) ORDER BY tuple()")) == 36     # 고정 길이 타입에만
    assert err_code(lambda: cmd(ch, "CREATE TABLE bad (f Float64 CODEC(T64, LZ4)) ORDER BY tuple()")) == 431


def test_modify_codec_applies_to_new_parts_until_merge(ch, cx):
    before = part_col_bytes(ch, "cx", "s")
    cmd(ch, "ALTER TABLE cx MODIFY COLUMN s String CODEC(ZSTD(3))")
    assert part_col_bytes(ch, "cx", "s") == before                                                     # 메타데이터만 바뀐다
    cmd(ch, "INSERT INTO cx SELECT * REPLACE (ts + 2000000 AS ts) FROM cx", max_insert_threads=1, **S)   # 같은 내용을 뒤에 이어 붙인다
    sizes = part_col_bytes(ch, "cx", "s")
    old_part = min(sizes)
    old, new = sizes[old_part], sum(v for k, v in sizes.items() if k != old_part)
    assert new * 3 < old                                                                               # 같은 행 수인데 새 파트(들)만 ZSTD
    cmd(ch, "OPTIMIZE TABLE cx FINAL")
    assert list(part_col_bytes(ch, "cx", "s").values())[0] < old                                       # 머지가 옛 파트도 새 코덱으로 다시 쓴다 (행은 2배인데 더 작다)


def test_sort_order_changes_what_compresses(ch):
    src = "SELECT cityHash64(number) % 10000 AS uid, toDateTime('2024-01-01') + number AS ts, ['a', 'b', 'c'][1 + number % 3] AS status, uid * 7 % 1000 AS val FROM numbers(2000000)"
    cmd(ch, "CREATE TABLE by_uid (uid UInt32, ts DateTime, status LowCardinality(String), val UInt32) ORDER BY (uid, ts) SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, "CREATE TABLE by_ts (uid UInt32, ts DateTime, status LowCardinality(String), val UInt32) ORDER BY ts SETTINGS min_bytes_for_wide_part = 0")
    for t in ["by_uid", "by_ts"]:
        cmd(ch, f"INSERT INTO {t} {src}", max_insert_threads=1, **S)
        cmd(ch, f"OPTIMIZE TABLE {t} FINAL")
    u, s = ({k: v[0] for k, v in col_sizes(ch, t).items()} for t in ["by_uid", "by_ts"])
    assert u["uid"] * 10 < s["uid"] and u["val"] * 10 < s["val"]                                       # 정렬 키(와 그에 종속된 열) 는 작아지고
    assert s["ts"] * 10 < u["ts"] and s["status"] * 10 < u["status"]                                   # 삽입 순서대로 규칙적이던 열은 뒤섞여 커진다
    total_u, total_s = (q1(ch, "SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = {t:String} AND active", {"t": t}) for t in ["by_uid", "by_ts"])
    assert 0.8 < total_u / total_s < 1.25                                                              # 이 데이터에선 합계는 비슷하다


def test_ttl_rows_are_removed_by_merges_not_on_insert(ch, db):
    cmd(ch, "CREATE TABLE tt (p UInt8, ts DateTime, k UInt32, v String) ORDER BY k PARTITION BY p TTL ts + INTERVAL 1 HOUR")
    cmd(ch, "SYSTEM STOP TTL MERGES tt")
    cmd(ch, "INSERT INTO tt SELECT 1, now() - INTERVAL 2 HOUR, number, 'old' FROM numbers(1000)", **S)                              # 파트 전체가 만료
    cmd(ch, "INSERT INTO tt SELECT 2, if(number % 2 = 0, now() - INTERVAL 2 HOUR, now()), number, if(number % 2 = 0, 'old', 'new') FROM numbers(1000)", **S)   # 반만 만료
    assert q(ch, "SELECT v, count() FROM tt GROUP BY v ORDER BY v") == [("new", 500), ("old", 1500)]   # INSERT 는 만료 행을 거르지 않는다
    assert q(ch, "SELECT name, rows, delete_ttl_info_min < now() FROM system.parts WHERE database = currentDatabase() AND table = 'tt' AND active ORDER BY name") == [("1_1_1_0", 1000, 1), ("2_2_2_0", 1000, 1)]
    cmd(ch, "OPTIMIZE TABLE tt FINAL")
    assert q1(ch, "SELECT countIf(v = 'old') FROM tt") == 1500                                        # TTL 머지가 멈춰 있으면 OPTIMIZE FINAL 도 안 지운다
    cmd(ch, "SYSTEM START TTL MERGES tt")
    wait_for(lambda: q1(ch, "SELECT countIf(v = 'old') FROM tt") == 0, timeout=60)
    assert q(ch, "SELECT v, count() FROM tt GROUP BY v ORDER BY v") == [("new", 500)]
    reasons = {r[1] for r in merge_reasons(ch, "tt")}
    assert "TTLDropMerge" in reasons and "TTLDeleteMerge" in reasons                                   # 통째로 만료된 파트는 drop, 섞인 파트는 다시 쓰기


def test_materialize_ttl_is_a_mutation(ch):
    cmd(ch, "SYSTEM STOP TTL MERGES tt")
    cmd(ch, "INSERT INTO tt SELECT 3, now() - INTERVAL 2 HOUR, number, 'old2' FROM numbers(1000)", **S)
    time.sleep(1)
    assert q1(ch, "SELECT countIf(v = 'old2') FROM tt") == 1000
    cmd(ch, "ALTER TABLE tt MATERIALIZE TTL", mutations_sync=1)
    assert q1(ch, "SELECT countIf(v = 'old2') FROM tt") == 0                                          # 머지와 별개로 mutation 이 TTL 을 적용한다
    cmd(ch, "SYSTEM START TTL MERGES tt")
    cmd(ch, "ALTER TABLE tt MODIFY TTL ts + INTERVAL 1 DAY")
    assert "TTL ts + toIntervalDay(1)" in q1(ch, "SHOW CREATE TABLE tt")
    cmd(ch, "ALTER TABLE tt REMOVE TTL")
    assert "TTL" not in q1(ch, "SHOW CREATE TABLE tt")


def test_column_group_where_and_recompress_ttl(ch):
    cmd(ch, "CREATE TABLE ct (ts DateTime, k UInt32, detail String TTL ts + INTERVAL 1 HOUR, v UInt32) ORDER BY k")
    cmd(ch, "INSERT INTO ct SELECT now() - INTERVAL 2 HOUR, number, 'detail', number FROM numbers(10)", **S)
    cmd(ch, "OPTIMIZE TABLE ct FINAL")
    assert q(ch, "SELECT detail, count(), sum(v) FROM ct GROUP BY detail") == [("", 10, 45)]           # 열 TTL: 행은 남고 값만 기본값으로
    cmd(ch, """CREATE TABLE gt (ts DateTime, site LowCardinality(String), hits UInt64, maxv UInt32) ORDER BY (site, ts)
               TTL ts + INTERVAL 1 HOUR GROUP BY site SET hits = sum(hits), maxv = max(maxv), ts = min(ts)""")
    cmd(ch, "INSERT INTO gt SELECT now() - INTERVAL 2 HOUR + number, ['a', 'b'][1 + number % 2], 1, number FROM numbers(100)", **S)
    cmd(ch, "INSERT INTO gt SELECT now(), 'a', 1, 0 FROM numbers(5)", **S)
    cmd(ch, "OPTIMIZE TABLE gt FINAL")
    assert q(ch, "SELECT site, hits, maxv FROM gt WHERE ts < now() - INTERVAL 1 HOUR ORDER BY site") == [("a", 50, 98), ("b", 50, 99)]   # 만료 행은 그룹당 한 행으로 집계
    assert q1(ch, "SELECT count() FROM gt WHERE ts >= now() - INTERVAL 1 HOUR") == 5
    cmd(ch, "CREATE TABLE wt (ts DateTime, k UInt32, lvl String) ORDER BY k TTL ts + INTERVAL 1 HOUR DELETE WHERE lvl = 'debug', ts + INTERVAL 1 DAY")
    cmd(ch, "INSERT INTO wt SELECT now() - INTERVAL 2 HOUR, number, ['debug', 'info'][1 + number % 2] FROM numbers(10)", **S)
    cmd(ch, "OPTIMIZE TABLE wt FINAL")
    assert q(ch, "SELECT lvl, count() FROM wt GROUP BY lvl") == [("info", 5)]                           # 조건부 TTL
    cmd(ch, "CREATE TABLE rt (ts DateTime, k UInt32, s String) ORDER BY k TTL ts + INTERVAL 1 HOUR RECOMPRESS CODEC(ZSTD(9)) SETTINGS min_bytes_for_wide_part = 0")
    cmd(ch, "INSERT INTO rt SELECT now() - INTERVAL 2 HOUR, number, concat('x', toString(number % 1000)) FROM numbers(100000)", **S)
    wait_for(lambda: q1(ch, "SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 'rt' AND active") == "ZSTD(9)", timeout=60)
    assert "TTLRecompressMerge" in {r[1] for r in merge_reasons(ch, "rt")}                             # 오래된 파트를 더 센 코덱으로 다시 압축


def test_ttl_to_disk_needs_a_storage_policy(ch):
    assert q(ch, "SELECT policy_name, volume_name, disks FROM system.storage_policies") == [("default", "default", ["default"])]
    assert err_code(lambda: cmd(ch, "CREATE TABLE tv (ts DateTime, k UInt32) ORDER BY k TTL ts + INTERVAL 1 HOUR TO VOLUME 'cold'")) == 450     # BAD_TTL_EXPRESSION
    assert err_code(lambda: cmd(ch, "CREATE TABLE tv (ts DateTime, k UInt32) ORDER BY k TTL ts + INTERVAL 1 HOUR TO DISK 'backups'")) == 450    # backups 디스크는 있지만 정책에 없다
