"""notes/06-mergetree-family.md 의 증거. Replacing/Summing/Aggregating/Collapsing 이 "머지 때" 무엇을 하는지, FINAL 이 무엇을 대신하는지 본다."""
import datetime as dt

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from conftest import cmd, q, q1, run

S = {"async_insert": 0}   # 블록 경계를 통제하려고 동기 INSERT


def ins(ch, table, rows_):
    ch.insert(table, rows_, settings=S)


def test_replacing_dedups_only_on_merge(ch):
    cmd(ch, "CREATE TABLE r (k UInt32, v String, ver UInt32) ENGINE = ReplacingMergeTree(ver) ORDER BY k")
    cmd(ch, "SYSTEM STOP MERGES r")
    ins(ch, "r", [(1, "a", 1), (2, "b", 1)])
    ins(ch, "r", [(1, "a2", 2), (2, "b0", 0)])
    assert q1(ch, "SELECT count() FROM r") == 4                                                            # 머지 전엔 중복이 그대로 보인다
    assert q(ch, "SELECT k, v FROM r FINAL ORDER BY k") == [(1, "a2"), (2, "b")]                           # FINAL 이 읽으면서 합친다: ver 큰 것이 남고, 작은 ver 는 나중에 와도 진다
    assert q(ch, "SELECT k, v FROM r ORDER BY k", final=1) == [(1, "a2"), (2, "b")]                        # 세션 설정 final=1 로도
    assert q(ch, "SELECT k, argMax(v, ver) FROM r GROUP BY k ORDER BY k") == [(1, "a2"), (2, "b")]         # FINAL 없이 쓰는 고전 패턴
    cmd(ch, "SYSTEM START MERGES r")
    cmd(ch, "OPTIMIZE TABLE r FINAL")
    assert q(ch, "SELECT k, v, ver FROM r ORDER BY k") == [(1, "a2", 2), (2, "b", 1)]
    cmd(ch, "CREATE TABLE r0 (k UInt32, v String) ENGINE = ReplacingMergeTree ORDER BY k")
    ins(ch, "r0", [(1, "first")])
    ins(ch, "r0", [(1, "second")])
    cmd(ch, "OPTIMIZE TABLE r0 FINAL")
    assert q1(ch, "SELECT v FROM r0") == "second"                                                          # ver 없으면(또는 같으면) 나중에 넣은 것


def test_replacing_is_deleted_rows_stay_until_cleanup(ch):
    cmd(ch, "CREATE TABLE rd (k UInt32, v String, ver UInt32, del UInt8) ENGINE = ReplacingMergeTree(ver, del) ORDER BY k SETTINGS allow_experimental_replacing_merge_with_cleanup = 1")
    ins(ch, "rd", [(1, "a", 1, 0), (2, "b", 1, 0)])
    ins(ch, "rd", [(1, "a", 2, 1)])                                                                        # 삭제 표시 행
    assert q(ch, "SELECT k FROM rd FINAL") == [(2,)]                                                       # FINAL 은 숨긴다
    cmd(ch, "OPTIMIZE TABLE rd FINAL")
    assert q(ch, "SELECT k, del FROM rd ORDER BY k") == [(1, 1), (2, 0)]                                   # 보통 머지는 삭제 행을 남긴다 (뒤늦게 오는 옛 버전을 막으려고)
    cmd(ch, "OPTIMIZE TABLE rd FINAL CLEANUP")
    assert q(ch, "SELECT k FROM rd") == [(2,)]                                                             # CLEANUP 머지가 실제로 지운다


def test_replacing_never_merges_across_partitions(ch):
    cmd(ch, "CREATE TABLE rp (k UInt32, d Date, v String) ENGINE = ReplacingMergeTree ORDER BY k PARTITION BY toYYYYMM(d)")
    ins(ch, "rp", [(1, dt.date(2024, 1, 1), "jan")])
    ins(ch, "rp", [(1, dt.date(2024, 2, 1), "feb")])
    cmd(ch, "OPTIMIZE TABLE rp FINAL")
    assert q(ch, "SELECT v FROM rp ORDER BY v") == [("feb",), ("jan",)]                                    # 파티션이 다르면 같은 키라도 영원히 중복
    assert q(ch, "SELECT v FROM rp FINAL") == [("feb",)]                                                   # FINAL 은 파티션을 넘어 합쳐 준다 (기본 do_not_merge_across_partitions_select_final = 0)


def test_summing_adds_numeric_columns_and_drops_all_zero_rows(ch):
    cmd(ch, "CREATE TABLE s (k UInt32, d Date, cnt UInt64, amt Float64, note String) ENGINE = SummingMergeTree ORDER BY (k, d)")
    cmd(ch, "SYSTEM STOP MERGES s")
    D = dt.date(2024, 1, 1)
    ins(ch, "s", [(1, D, 1, 10.0, "x"), (1, D, 2, 5.5, "y"), (2, D, 1, 1.0, "z")])
    assert q(ch, "SELECT k, cnt, amt, note FROM s ORDER BY k") == [(1, 3, 15.5, "x"), (2, 1, 1.0, "z")]   # 한 INSERT 블록 안의 같은 키는 넣을 때 이미 합쳐진다. 숫자 아닌 열은 첫 값
    ins(ch, "s", [(1, D, 4, 0.5, "late")])
    assert q(ch, "SELECT k, cnt FROM s ORDER BY k, cnt") == [(1, 3), (1, 4), (2, 1)]                       # 다른 블록은 머지 전까지 따로
    assert q(ch, "SELECT k, sum(cnt), sum(amt) FROM s GROUP BY k ORDER BY k") == [(1, 7, 16.0), (2, 1, 1.0)]   # 그래서 조회는 항상 GROUP BY sum() 으로
    cmd(ch, "SYSTEM START MERGES s")
    cmd(ch, "OPTIMIZE TABLE s FINAL")
    assert q(ch, "SELECT k, cnt, amt, note FROM s ORDER BY k") == [(1, 7, 16.0, "x"), (2, 1, 1.0, "z")]
    cmd(ch, "CREATE TABLE s0 (k UInt32, cnt UInt64) ENGINE = SummingMergeTree ORDER BY k")
    ins(ch, "s0", [(1, 0)])
    ins(ch, "s0", [(2, 0)])
    cmd(ch, "OPTIMIZE TABLE s0 FINAL")
    assert q(ch, "SELECT k FROM s0") == []                                                                 # 합계 열이 전부 0 인 행은 머지 때 사라진다


def test_aggregating_stores_states_and_merges_them(ch):
    cmd(ch, """CREATE TABLE ag (k UInt32, uniq_s AggregateFunction(uniq, UInt32), mx SimpleAggregateFunction(max, UInt32), avg_s AggregateFunction(avg, Float64))
               ENGINE = AggregatingMergeTree ORDER BY k""")
    cmd(ch, "SYSTEM STOP MERGES ag")
    cmd(ch, "INSERT INTO ag SELECT 1, uniqState(toUInt32(number % 10)), max(toUInt32(number)), avgState(toFloat64(number)) FROM numbers(100)", **S)
    cmd(ch, "INSERT INTO ag SELECT 1, uniqState(toUInt32(number % 20)), max(toUInt32(number)), avgState(toFloat64(number)) FROM numbers(1000)", **S)
    assert q1(ch, "SELECT count() FROM ag") == 2                                                           # 머지 전엔 상태가 두 행
    assert q(ch, "SELECT k, uniqMerge(uniq_s), max(mx), round(avgMerge(avg_s), 2) FROM ag GROUP BY k") == [(1, 20, 999, 458.59)]   # -Merge 가 상태를 합친다 (uniq 는 합집합, avg 는 가중 평균)
    assert q1(ch, "SELECT toTypeName(uniq_s) FROM ag LIMIT 1") == "AggregateFunction(1, uniq, UInt32)"            # uniq 상태는 버전 번호(1) 가 붙은 이름으로 보인다
    with pytest.raises(DatabaseError) as e:
        cmd(ch, "INSERT INTO ag (k, uniq_s) VALUES (1, 5)")                                               # 상태 열엔 -State 결과만 넣을 수 있다
    assert "Code: 53" in str(e.value)
    cmd(ch, "SYSTEM START MERGES ag")
    cmd(ch, "OPTIMIZE TABLE ag FINAL")
    assert q(ch, "SELECT count(), uniqMerge(uniq_s), max(mx) FROM ag") == [(1, 20, 999)]                  # 머지가 같은 -Merge 를 수행해 한 행으로


def test_collapsing_rules(ch):
    cases = {
        "balanced":        ([[(1, 1, 1)], [(1, 1, -1)]], []),                                             # +1 뒤 -1: 사라진다
        "state_then_new":  ([[(1, 1, 1)], [(1, 1, -1), (1, 2, 1)]], [(2, 1)]),                             # 옛 상태 취소 + 새 상태
        "more_positive":   ([[(1, 1, 1)], [(1, 2, 1)]], [(2, 1)]),                                        # 취소 없이 두 번 → 마지막 상태만
        "more_negative":   ([[(1, 5, 1)], [(1, 5, -1)], [(1, 5, -1)]], [(5, -1)]),                         # 취소가 더 많으면 첫 취소 행이 남는다
        "cancel_first":    ([[(1, 1, -1)], [(1, 1, 1)]], [(1, -1), (1, 1)]),                               # 취소가 먼저 오면 못 접는다
    }
    for name, (blocks, expected) in cases.items():
        cmd(ch, f"CREATE TABLE c_{name} (k UInt32, v UInt32, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k")
        for b in blocks:
            ins(ch, f"c_{name}", b)
        cmd(ch, f"OPTIMIZE TABLE c_{name} FINAL")
        assert q(ch, f"SELECT v, sign FROM c_{name} ORDER BY sign, v") == expected, name
    cmd(ch, "CREATE TABLE c_oneblock (k UInt32, v UInt32, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k")
    ins(ch, "c_oneblock", [(1, 1, 1), (1, 1, -1)])
    assert q(ch, "SELECT count() FROM c_oneblock") == [(0,)]                                               # 한 블록 안에서는 INSERT 때 바로 접힌다
    cmd(ch, "CREATE TABLE c_q (k UInt32, v UInt32, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k")
    cmd(ch, "SYSTEM STOP MERGES c_q")
    ins(ch, "c_q", [(1, 10, 1)])
    ins(ch, "c_q", [(1, 10, -1), (1, 20, 1)])
    assert q(ch, "SELECT k, sum(v * sign), sum(sign) FROM c_q GROUP BY k HAVING sum(sign) > 0") == [(1, 20, 1)]   # 머지 전 조회는 sign 을 곱해 더한다
    assert q(ch, "SELECT v FROM c_q FINAL") == [(20,)]
    cmd(ch, "SYSTEM START MERGES c_q")
    cmd(ch, "CREATE TABLE vc (k UInt32, v UInt32, sign Int8, ver UInt8) ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY k")
    ins(ch, "vc", [(1, 1, -1, 1)])
    ins(ch, "vc", [(1, 1, 1, 1)])
    cmd(ch, "OPTIMIZE TABLE vc FINAL")
    assert q(ch, "SELECT count() FROM vc") == [(0,)]                                                       # Versioned 는 순서가 바뀌어도 같은 ver 끼리 접는다


def test_final_cost(ch):
    cmd(ch, "CREATE TABLE rb (k UInt32, v UInt32) ENGINE = ReplacingMergeTree ORDER BY k")
    cmd(ch, "INSERT INTO rb SELECT number, 1 FROM numbers(2000000)", max_insert_threads=1, **S)
    cmd(ch, "INSERT INTO rb SELECT number, 2 FROM numbers(1000)", **S)
    plain, final = run(ch, "SELECT sum(v) FROM rb"), run(ch, "SELECT sum(v) FROM rb FINAL")
    assert plain.result_rows == [(2002000,)] and int(plain.summary["read_rows"]) == 1                     # FINAL 없으면 중복 포함 + 암묵 프로젝션
    assert final.result_rows == [(2001000,)] and int(final.summary["read_rows"]) == 2001000               # FINAL 은 모든 파트를 읽어 키 순으로 병합한다
    assert int(run(ch, "SELECT count() FROM rb FINAL").summary["read_rows"]) == 2001000                   # count 지름길도 못 쓴다
    assert int(run(ch, "SELECT count() FROM rb FINAL WHERE k < 1000").summary["read_rows"]) == 9192       # 인덱스는 탄다 (두 파트의 겹치는 범위)
    assert "FINAL: 1" in "\n".join(r[0] for r in q(ch, "EXPLAIN SELECT sum(v) FROM rb FINAL"))
