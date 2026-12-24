"""notes/08-snapshots.md 의 증거. 같은 원본을 timestamp/check 전략과 hard_deletes 설정별로 찍어 비교한다."""
import pytest

S = "main_snapshots"     # config.schema: snapshots → <target.schema>_snapshots


def rows(dbt, snap, id_):
    return dbt.query(f"""select email, tier, dbt_valid_from, dbt_valid_to from {S}.{snap}
                         where id = {id_} order by dbt_valid_from, dbt_valid_to nulls last""")


@pytest.fixture(scope="module", autouse=True)
def raw_profiles(dbt):
    dbt.exec("create schema if not exists raw")
    dbt.exec("""create table raw.customer_profiles as select * from (values
        (1, 'kim@a.com',  'silver', timestamp '2024-01-01 00:00:00'),
        (2, 'lee@a.com',  'gold',   timestamp '2024-01-01 00:00:00'),
        (3, 'park@a.com', 'bronze', timestamp '2024-01-01 00:00:00')) t(id, email, tier, updated_at)""")


def test_first_snapshot_copies_the_source_and_adds_scd_columns(dbt):
    res = dbt.run("snapshot")
    assert sorted(r.node.name for r in res.result.results) == ["profiles_check", "profiles_ignore", "profiles_ts"]
    cols = [r[0] for r in dbt.query(f"select column_name from information_schema.columns where table_schema='{S}' and table_name='profiles_ts' order by ordinal_position")]
    assert cols == ["id", "email", "tier", "updated_at", "dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "dbt_is_deleted"]
    assert dbt.query(f"select count(*), count(dbt_valid_to) from {S}.profiles_ts") == [(3, 0)]           # 전부 열린 행
    (vf,) = dbt.query(f"select distinct dbt_valid_from from {S}.profiles_ts")[0]
    assert str(vf) == "2024-01-01 00:00:00"                                                              # timestamp: valid_from = updated_at
    (vf_check,) = dbt.query(f"select distinct dbt_valid_from from {S}.profiles_check")[0]
    assert vf_check.year >= 2026                                                                          # check: valid_from = 찍은 시각


def test_a_change_closes_the_old_row_and_opens_a_new_one(dbt):
    dbt.exec("update raw.customer_profiles set tier = 'gold', updated_at = timestamp '2024-02-01 00:00:00' where id = 1")
    dbt.run("snapshot")
    ts = rows(dbt, "profiles_ts", 1)
    assert [(r[1], str(r[2]), str(r[3])) for r in ts] == [
        ("silver", "2024-01-01 00:00:00", "2024-02-01 00:00:00"),                                        # 닫힘: valid_to = 새 updated_at
        ("gold", "2024-02-01 00:00:00", "None"),
    ]
    assert len(rows(dbt, "profiles_check", 1)) == 2
    assert len(rows(dbt, "profiles_ts", 2)) == 1                                                          # 안 바뀐 행은 그대로


def test_timestamp_strategy_misses_a_change_that_did_not_bump_updated_at(dbt):
    dbt.exec("update raw.customer_profiles set email = 'lee@b.com' where id = 2")                        # updated_at 그대로
    dbt.run("snapshot")
    assert [r[0] for r in rows(dbt, "profiles_ts", 2)] == ["lee@a.com"]                                  # 못 봄
    assert [r[0] for r in rows(dbt, "profiles_check", 2)] == ["lee@a.com", "lee@b.com"]                  # check_cols 에 email 있음
    assert [r[0] for r in rows(dbt, "profiles_ignore", 2)] == ["lee@a.com", "lee@b.com"]                 # check_cols: all


def test_hard_deletes_ignore_vs_invalidate_vs_new_record(dbt):
    dbt.exec("delete from raw.customer_profiles where id = 3")
    dbt.run("snapshot")
    ignore = rows(dbt, "profiles_ignore", 3)
    assert len(ignore) == 1 and ignore[0][3] is None                                                      # ignore: 여전히 열려 있음
    inval = rows(dbt, "profiles_check", 3)
    assert len(inval) == 1 and inval[0][3] is not None                                                    # invalidate: 닫힘
    nr = dbt.query(f"select email, dbt_valid_to is null, dbt_is_deleted from {S}.profiles_ts where id = 3 order by dbt_valid_from")
    assert nr == [("park@a.com", False, "False"), ("park@a.com", True, "True")]                           # new_record: 닫고 '삭제됨' 행 추가


def test_snapshot_is_idempotent_when_nothing_changed(dbt):
    before = dbt.query(f"select count(*) from {S}.profiles_ts")
    dbt.run("snapshot")
    assert dbt.query(f"select count(*) from {S}.profiles_ts") == before
    assert dbt.query(f"select count(*) from {S}.profiles_ts where dbt_valid_to is null") == [(3,)]        # 1, 2, 3(삭제 표시) 각 1행
