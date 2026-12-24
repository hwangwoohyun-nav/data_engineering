"""12. 보안 — 비밀번호 파일 인증(HTTPS) 과 파일 기반 접근 제어.

`docker compose --profile secure` 클러스터(18092, HTTPS) 에서 인증 실패/성공, 헤더 user 와 principal 의 관계,
catalog/schema 규칙, 그리고 password.db / rules.json 의 1초 refresh 를 확인한다.
"""

import hashlib
import json
import secrets
import time

import pytest
import requests

from conftest import HOST, SECURE_DIR, SECURE_PORT, run, secure_connect, wait_for

CRT = str(SECURE_DIR / "presto.crt")


def denied(conn, sql):
    """실패하면 오류 메시지, 성공하면 빈 문자열 (wait_for 안에서도 쓴다)."""
    try:
        run(conn, sql)
    except Exception as e:  # noqa: BLE001
        return str(getattr(e, "message", e))
    return ""


def test_https_and_password_are_required(secure_env):
    alice_pw, _ = secure_env
    assert requests.get(f"https://{HOST}:{SECURE_PORT}/v1/info", verify=CRT).status_code == 401
    assert requests.get(f"https://{HOST}:{SECURE_PORT}/v1/info", verify=CRT, auth=("alice", alice_pw)).status_code == 200
    with pytest.raises(requests.exceptions.SSLError):
        requests.get(f"https://{HOST}:{SECURE_PORT}/v1/info")  # 자체 서명 인증서라 시스템 CA 로는 검증 실패

    assert run(secure_connect("alice", alice_pw), "SELECT current_user") == [["alice"]]
    assert "401" in denied(secure_connect("alice", "wrong-" + alice_pw), "SELECT 1")
    assert denied(secure_connect("alice", alice_pw), "SELECT 1") == ""
    assert "Invalid credentials" in denied(secure_connect("carol", "anything"), "SELECT 1")


def test_principal_may_become_another_user_unless_principal_rules_say_no(secure_env):
    alice_pw, _ = secure_env
    spoof = secure_connect("bob", alice_pw, principal="alice")  # X-Presto-User: bob, Basic auth: alice
    assert run(spoof, "SELECT current_user") == [["bob"]]

    rules_path = SECURE_DIR / "rules.json"
    original = rules_path.read_text()
    rules = json.loads(original)
    rules["principals"] = [{"principal": "(.*)", "principal_to_user": "$1", "allow": True}]
    rules_path.write_text(json.dumps(rules, indent=2))
    try:
        wait_for(lambda: "Access Denied" in denied(spoof, "SELECT current_user"), 15, 1, "principal rule refresh")
        assert "Principal alice cannot become user bob" in denied(spoof, "SELECT current_user")
        assert run(secure_connect("alice", alice_pw), "SELECT current_user") == [["alice"]]
    finally:
        rules_path.write_text(original)
    wait_for(lambda: denied(spoof, "SELECT current_user") == "", 15, 1, "principal rule restore")
    assert run(spoof, "SELECT current_user") == [["bob"]]


def test_catalog_and_schema_rules(secure_env):
    alice_pw, bob_pw = secure_env
    alice, bob = secure_connect("alice", alice_pw), secure_connect("bob", bob_pw)
    assert run(alice, "SHOW CATALOGS") == [["jmx"], ["memory"], ["system"], ["tpch"]]
    assert run(bob, "SHOW CATALOGS") == [["memory"], ["system"], ["tpch"]]
    assert "Cannot access catalog jmx" in denied(bob, 'SELECT * FROM jmx.current."java.lang:type=Runtime"')
    assert run(bob, "SELECT count(*) FROM tpch.tiny.nation") == [[25]]

    run(alice, "CREATE SCHEMA memory.s1")
    try:
        run(alice, "CREATE TABLE memory.s1.t AS SELECT 1 AS x")
        assert run(bob, "SELECT * FROM memory.s1.t") == [[1]]
        assert "Cannot create table memory.s1.t2" in denied(bob, "CREATE TABLE memory.s1.t2 AS SELECT 1 AS x")
        assert "Cannot insert into table memory.s1.t" in denied(bob, "INSERT INTO memory.s1.t VALUES (2)")
        assert "Cannot create schema memory.s2" in denied(bob, "CREATE SCHEMA memory.s2")
        assert "Cannot drop schema memory.s1" in denied(bob, "DROP SCHEMA memory.s1")
        assert run(bob, "SELECT user FROM system.runtime.queries WHERE query = 'CREATE SCHEMA memory.s1' ORDER BY created DESC LIMIT 1") == [["alice"]]
    finally:
        run(alice, "DROP TABLE memory.s1.t")
        run(alice, "DROP SCHEMA memory.s1")


def test_rules_and_password_file_refresh_without_restart(secure_env):
    alice_pw, bob_pw = secure_env
    alice, bob = secure_connect("alice", alice_pw), secure_connect("bob", bob_pw)
    run(alice, "CREATE SCHEMA memory.r1")
    rules_path, pw_path = SECURE_DIR / "rules.json", SECURE_DIR / "password.db"
    rules_orig, pw_orig = rules_path.read_text(), pw_path.read_text()
    try:
        assert "Cannot create table" in denied(bob, "CREATE TABLE memory.r1.t AS SELECT 1 AS x")
        rules = json.loads(rules_orig)
        rules["catalogs"].insert(0, {"user": "bob", "catalog": "memory", "allow": "all"})
        rules_path.write_text(json.dumps(rules, indent=2))

        def bob_can_create():
            try:
                return run(bob, "CREATE TABLE memory.r1.t AS SELECT 1 AS x") == [[1]]
            except Exception:  # noqa: BLE001
                return False
        wait_for(bob_can_create, 15, 1, "rules.json refresh")

        salt = secrets.token_bytes(16)
        digest = hashlib.pbkdf2_hmac("sha256", b"carol-pw", salt, 10000, dklen=32)
        pw_path.write_text(pw_orig + f"carol:10000:{salt.hex()}:{digest.hex()}\n")
        carol = secure_connect("carol", "carol-pw")

        def carol_can_login():
            try:
                return run(carol, "SELECT current_user") == [["carol"]]
            except Exception:  # noqa: BLE001
                return False
        wait_for(carol_can_login, 15, 1, "password.db refresh")
    finally:
        rules_path.write_text(rules_orig)
        pw_path.write_text(pw_orig)
        run(alice, "DROP TABLE IF EXISTS memory.r1.t")
        run(alice, "DROP SCHEMA memory.r1")
    wait_for(lambda: "Invalid credentials" in denied(secure_connect("carol", "carol-pw"), "SELECT 1"), 15, 1, "carol removed")
