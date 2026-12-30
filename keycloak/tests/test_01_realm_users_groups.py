"""01. Realm, 사용자, 그룹, 사용자 프로필.

- realm 설정은 하나의 큰 representation(수명/로그인 옵션/brute force/정책) 이고 일부는 서로 묶여 있다(duplicateEmails ↔ loginWithEmail).
- 사용자 속성은 User Profile 이 선언한 것만 저장된다(선언 안 한 키는 오류 없이 버려진다). username 은 기본 검증 3~255자.
- 임시 비밀번호/VERIFY_EMAIL 같은 required action 이 남아 있으면 direct grant 는 `Account is not fully set up`.
- brute force 는 사용자 `enabled` 를 건드리지 않고 attack-detection 상태로 잠근다. 1초 안의 연속 실패는 quick-login 잠금.
- `kc.sh export` 는 서버가 떠 있는 컨테이너에서 포트를 바꿔 주면 돌고 사용자(해시 포함)·개인키까지 담는다. 같은 서버에 복제 import 하려면 id 를 떼야 한다.
"""
import json
import subprocess
import time

import pytest
import requests
from keycloak.exceptions import KeycloakError, KeycloakPostError, KeycloakPutError

from conftest import CONTAINER, create_user, token_url, unique, wait_for, well_known


@pytest.fixture(scope="module", autouse=True)
def events_on(admin, realm):
    admin.update_realm(realm, {"eventsEnabled": True, "enabledEventTypes": []})  # [] = 모든 로그인 이벤트 저장


def login(realm, username, password):
    r = requests.post(token_url(realm), data={"grant_type": "password", "client_id": "admin-cli", "username": username, "password": password}, timeout=10)
    return r.status_code, r.json().get("error_description")


def last_event(kc, username):
    return wait_for(lambda: next((e for e in kc.get_events({"max": 20}) if (e.get("details") or {}).get("username") == username), None), what="event")


def test_realm_settings_model(admin, realm):
    rep = admin.get_realm(realm)
    assert rep["id"] != rep["realm"]  # id 는 UUID, realm 은 이름 (토큰 iss/URL 에는 이름)
    assert {k: rep[k] for k in ["registrationAllowed", "loginWithEmailAllowed", "duplicateEmailsAllowed", "resetPasswordAllowed", "rememberMe",
                                "verifyEmail", "editUsernameAllowed", "bruteForceProtected"]} == \
        {"registrationAllowed": False, "loginWithEmailAllowed": True, "duplicateEmailsAllowed": False, "resetPasswordAllowed": False,
         "rememberMe": False, "verifyEmail": False, "editUsernameAllowed": False, "bruteForceProtected": False}
    assert (rep["accessTokenLifespan"], rep["ssoSessionIdleTimeout"], rep["ssoSessionMaxLifespan"], rep["offlineSessionIdleTimeout"]) == (300, 1800, 36000, 2592000)
    assert rep["defaultSignatureAlgorithm"] == "RS256" and rep["defaultRole"]["name"] == f"default-roles-{realm}"
    admin.update_realm(realm, {"duplicateEmailsAllowed": True})
    rep = admin.get_realm(realm)
    assert rep["duplicateEmailsAllowed"] is True and rep["loginWithEmailAllowed"] is False  # 이메일 중복 허용이 이메일 로그인을 조용히 끈다
    admin.update_realm(realm, {"duplicateEmailsAllowed": False, "loginWithEmailAllowed": True})
    assert {a["alias"] for a in admin.get_required_actions() if a["enabled"]} >= {"UPDATE_PASSWORD", "VERIFY_EMAIL", "CONFIGURE_TOTP", "UPDATE_PROFILE"}
    assert not next(a for a in admin.get_required_actions() if a["alias"] == "TERMS_AND_CONDITIONS")["enabled"]


def test_user_profile_default_drops_undeclared_attributes(kc, realm):
    with pytest.raises(KeycloakPostError) as e:
        kc.create_user({"username": "ab", "enabled": True})
    assert json.loads(e.value.response_body) == {"field": "username", "errorMessage": "error-invalid-length", "params": ["username", 3, 255]}
    up = kc.connection.raw_get(f"admin/realms/{realm}/users/profile").json()
    assert [a["name"] for a in up["attributes"]] == ["username", "email", "firstName", "lastName"] and "unmanagedAttributePolicy" not in up
    uid = kc.create_user({"username": "user1", "enabled": True, "attributes": {"dept": ["data"]}})
    assert kc.get_user(uid).get("attributes") is None  # 선언되지 않은 속성은 오류 없이 사라진다
    assert kc.get_users({"q": "dept:data"}) == []


def test_user_profile_declared_attributes_are_validated(kc, realm):
    up = kc.connection.raw_get(f"admin/realms/{realm}/users/profile").json()
    up["attributes"] += [
        {"name": "dept", "displayName": "Department", "validations": {"options": {"options": ["data", "infra"]}},
         "permissions": {"view": ["admin", "user"], "edit": ["admin"]}},
        {"name": "employee_id", "validations": {"pattern": {"pattern": "^E[0-9]{4}$", "error-message": "E + 4 digits"}},
         "permissions": {"view": ["admin", "user"], "edit": ["admin"]}, "required": {"roles": ["admin"]}},
    ]
    assert kc.connection.raw_put(f"admin/realms/{realm}/users/profile", data=json.dumps(up)).status_code == 200
    base = {"username": "dave1", "enabled": True}
    for attrs, field, msg in [({"dept": ["sales"], "employee_id": ["E0001"]}, "dept", "error-invalid-value"),
                              ({"dept": ["data"], "employee_id": ["X1"]}, "employee_id", "E + 4 digits"),
                              ({"dept": ["data"]}, "employee_id", "error-user-attribute-required")]:
        with pytest.raises(KeycloakPostError) as e:
            kc.create_user(base | {"attributes": attrs})
        body = json.loads(e.value.response_body)
        assert (body["field"], body["errorMessage"]) == (field, msg)
    uid = kc.create_user(base | {"attributes": {"dept": ["data"], "employee_id": ["E0001"], "stray": ["x"]}})
    assert kc.get_user(uid)["attributes"] == {"dept": ["data"], "employee_id": ["E0001"]}
    assert [u["username"] for u in kc.get_users({"q": "dept:data"})] == ["dave1"]  # 선언된 속성은 검색된다
    assert [a["name"] for a in kc.get_user(uid, user_profile_metadata=True)["userProfileMetadata"]["attributes"]] == \
        ["username", "email", "firstName", "lastName", "dept", "employee_id"]
    up["unmanagedAttributePolicy"] = "ENABLED"
    kc.connection.raw_put(f"admin/realms/{realm}/users/profile", data=json.dumps(up))
    kc.update_user(uid, {"attributes": {"dept": ["data"], "employee_id": ["E0001"], "stray": ["x"]}})
    assert kc.get_user(uid)["attributes"]["stray"] == ["x"]  # unmanaged 허용 뒤엔 임의 키도 저장
    # user1 은 employee_id 가 없는데 required 는 "앞으로의 쓰기" 에만 걸린다
    user1 = kc.get_user_id("user1")
    assert kc.get_user(user1).get("attributes") is None
    with pytest.raises(KeycloakPutError):
        kc.update_user(user1, {"firstName": "Changed"})
    up["attributes"][-1].pop("required")  # 뒤 테스트의 사용자 생성이 막히지 않도록 required 를 푼다
    kc.connection.raw_put(f"admin/realms/{realm}/users/profile", data=json.dumps(up))
    kc.update_user(user1, {"firstName": "Changed"})


def test_put_with_attributes_replaces_profile_fields(kc, realm):
    uid = create_user(kc, "put1", password="goodpass1")
    assert login(realm, "put1", "goodpass1") == (200, None)
    kc.update_user(uid, {"attributes": {"employee_id": ["E0009"]}})  # attributes 가 있는 PUT 은 email/firstName/lastName 도 "속성" 으로 통째 교체
    u = kc.get_user(uid)
    assert (u.get("email"), u.get("firstName"), u.get("lastName"), u["attributes"]) == (None, None, None, {"employee_id": ["E0009"]})
    assert login(realm, "put1", "goodpass1") == (400, "Account is not fully set up")  # 프로필이 비어 VERIFY_PROFILE
    kc.update_user(uid, {"firstName": "Put"})  # attributes 가 없는 PUT 은 준 필드만 바꾼다
    u = kc.get_user(uid)
    assert (u["firstName"], u.get("email"), u["attributes"]) == ("Put", None, {"employee_id": ["E0009"]})


def test_temporary_password_and_required_actions(kc, realm):
    uid = kc.create_user({"username": "user2", "enabled": True})
    assert login(realm, "user2", "anything") == (400, "Invalid user credentials")  # 비밀번호 없음
    kc.set_user_password(uid, "temp-pw", temporary=True)
    assert kc.get_user(uid)["requiredActions"] == ["UPDATE_PASSWORD"]
    (cred,) = kc.get_credentials(uid)
    data = json.loads(cred["credentialData"])
    assert cred["type"] == "password" and data["algorithm"] == "argon2" and data["hashIterations"] == 5
    assert data["additionalParameters"] == {"hashLength": ["32"], "memory": ["7168"], "type": ["id"], "version": ["1.3"], "parallelism": ["1"]}
    assert login(realm, "user2", "temp-pw") == (400, "Account is not fully set up")
    ev = last_event(kc, "user2")
    assert (ev["type"], ev["error"]) == ("LOGIN_ERROR", "resolve_required_actions")
    kc.set_user_password(uid, "perm-pw", temporary=False)
    assert kc.get_user(uid)["requiredActions"] == []
    assert login(realm, "user2", "perm-pw") == (400, "Account is not fully set up")  # 아직도! User Profile 이 user 역할에 email/firstName/lastName 을 요구해 VERIFY_PROFILE
    assert last_event(kc, "user2")["error"] == "resolve_required_actions"
    kc.update_user(uid, {"email": "user2@example.com"})
    assert login(realm, "user2", "perm-pw") == (400, "Account is not fully set up")
    kc.update_user(uid, {"firstName": "User", "lastName": "Two"})
    assert login(realm, "user2", "perm-pw") == (200, None)
    kc.update_user(uid, {"requiredActions": ["VERIFY_EMAIL"]})
    assert login(realm, "user2", "perm-pw") == (400, "Account is not fully set up")
    kc.update_user(uid, {"requiredActions": [], "enabled": False})
    assert login(realm, "user2", "perm-pw") == (400, "Account disabled")
    assert last_event(kc, "user2")["error"] == "user_disabled"
    assert login(realm, "nobody", "x") == (400, "Invalid user credentials")  # 사용자 존재 여부는 응답으론 구분 불가
    assert last_event(kc, "nobody")["error"] == "user_not_found"  # 이벤트에는 남는다


def test_password_policy(admin, kc, realm):
    assert {"length", "digits", "upperCase", "specialChars", "notUsername", "notEmail", "passwordHistory", "hashIterations",
            "hashAlgorithm", "regexPattern", "forceExpiredPasswordChange", "maxLength"} <= {p["id"] for p in admin.get_server_info()["passwordPolicies"]}
    admin.update_realm(realm, {"passwordPolicy": "length(8) and digits(1) and notUsername()"})
    uid = create_user(kc, "user3", password=None)
    for pw, msg in [("ab1", "invalidPasswordMinLengthMessage"), ("abcdefgh", "invalidPasswordMinDigitsMessage")]:
        with pytest.raises(KeycloakPutError) as e:
            kc.set_user_password(uid, pw, temporary=False)
        assert json.loads(e.value.response_body)["error"] == msg
    kc.set_user_password(uid, "abcdefg1", temporary=False)
    assert login(realm, "user3", "abcdefg1")[0] == 200
    admin.update_realm(realm, {"passwordPolicy": ""})


def test_username_is_read_only_unless_edit_allowed(admin, kc, realm):
    uid = kc.get_user_id("user1")
    with pytest.raises(KeycloakPutError) as e:
        kc.update_user(uid, {"username": "user1-renamed", "attributes": {"employee_id": ["E0002"]}})
    assert json.loads(e.value.response_body)["errorMessage"] == "error-user-attribute-read-only"
    admin.update_realm(realm, {"editUsernameAllowed": True})
    kc.update_user(uid, {"username": "user1-renamed", "attributes": {"employee_id": ["E0002"]}})
    assert kc.get_user(uid)["username"] == "user1-renamed"
    admin.update_realm(realm, {"editUsernameAllowed": False})


def test_group_hierarchy_attributes_membership(kc):
    eng = kc.create_group({"name": "eng", "attributes": {"cost_center": ["cc-1"]}})
    data = kc.create_group({"name": "data"}, parent=eng)
    assert kc.get_group(data)["path"] == "/eng/data" and kc.get_group(eng)["subGroupCount"] == 1
    assert kc.get_group(eng)["attributes"] == {"cost_center": ["cc-1"]} and kc.get_group(data).get("attributes", {}) == {}  # 속성은 상속되지 않는다
    with pytest.raises(KeycloakError) as e:
        kc.create_group({"name": "eng"})
    assert e.value.response_code == 409
    other_eng = kc.create_group({"name": "eng"}, parent=eng)  # 다른 부모 아래 같은 이름은 된다
    assert kc.get_group(other_eng)["path"] == "/eng/eng"
    uid = kc.get_user_id("user1-renamed")
    kc.group_user_add(uid, data)
    assert [g["path"] for g in kc.get_user_groups(uid)] == ["/eng/data"]
    assert [m["username"] for m in kc.get_group_members(data)] == ["user1-renamed"]
    assert kc.get_group_members(eng) == []  # 상위 그룹 멤버 목록에 하위 멤버는 안 보인다 (역할/속성 상속과 별개)
    assert kc.get_group_by_path("/eng/data")["id"] == data


def test_search_and_pagination(kc):
    for i in range(3):
        kc.create_user({"username": f"zzz-{i}", "enabled": True, "firstName": "Zed", "lastName": "Last", "email": f"zzz{i}@example.com",
                        "attributes": {"employee_id": [f"E100{i}"]}})
    assert len(kc.get_users({"search": "zz"})) == 3        # search 는 username/email/이름의 prefix
    assert len(kc.get_users({"search": "Zed"})) == 3 and len(kc.get_users({"search": "ed"})) == 0
    assert len(kc.get_users({"search": "*Zed*"})) == 3     # infix 는 와일드카드로
    assert len(kc.get_users({"username": "zzz"})) == 3 and kc.get_users({"username": "zzz", "exact": True}) == []
    assert [u["username"] for u in kc.get_users({"username": "zzz-1", "exact": True})] == ["zzz-1"]
    assert [u["username"] for u in kc.get_users({"email": "zzz1@"})] == ["zzz-1"]
    assert [u["username"] for u in kc.get_users({"q": "employee_id:E1002"})] == ["zzz-2"]
    assert kc.users_count({"search": "zzz"}) == 3 and kc.users_count() >= 6
    page = [u["username"] for u in kc.get_users({"search": "zzz", "first": 1, "max": 1})]
    assert page == ["zzz-1"]
    assert kc.get_user_id("zzz-0") and kc.get_user_id("zzz") is None


def test_brute_force_lockout_and_quick_login(admin, kc, realm):
    admin.update_realm(realm, {"bruteForceProtected": True, "failureFactor": 3, "waitIncrementSeconds": 60, "permanentLockout": False})
    rep = admin.get_realm(realm)
    assert (rep["bruteForceStrategy"], rep["quickLoginCheckMilliSeconds"], rep["minimumQuickLoginWaitSeconds"], rep["maxFailureWaitSeconds"]) == ("MULTIPLE", 1000, 60, 900)
    uid = create_user(kc, "bob", password="goodpass1")
    status = lambda: kc.connection.raw_get(f"admin/realms/{realm}/attack-detection/brute-force/users/{uid}").json()  # noqa: E731
    for i in range(3):
        time.sleep(1.2)  # quick-login 검사(1초) 를 피한다
        assert login(realm, "bob", "bad") == (400, "Invalid user credentials")
        assert status()["numFailures"] == i + 1 and status()["disabled"] is (i == 2)
    time.sleep(1.2)
    assert login(realm, "bob", "goodpass1") == (400, "Invalid user credentials")  # 잠긴 동안은 맞는 비밀번호도 같은 메시지
    assert last_event(kc, "bob")["error"] == "user_temporarily_disabled"
    assert kc.get_user(uid)["enabled"] is True  # enabled 플래그는 그대로
    st = status()
    assert st["disabled"] and st["numTemporaryLockouts"] == 1 and st["failedLoginNotBefore"] > time.time()
    kc.connection.raw_delete(f"admin/realms/{realm}/attack-detection/brute-force/users/{uid}")
    assert status()["disabled"] is False and status()["numFailures"] == 0
    time.sleep(1.2)
    assert login(realm, "bob", "goodpass1")[0] == 200
    carl = create_user(kc, "carl", password="goodpass1")
    time.sleep(1.2)
    login(realm, "carl", "bad"), login(realm, "carl", "bad")  # 1초 안에 2번 → failureFactor 전에 잠긴다
    st = kc.connection.raw_get(f"admin/realms/{realm}/attack-detection/brute-force/users/{carl}").json()
    assert st["disabled"] and st["numFailures"] == 2
    admin.update_realm(realm, {"bruteForceProtected": False})


def _strip_ids(o):
    if isinstance(o, dict):
        return {k: _strip_ids(v) for k, v in o.items() if k != "id"}
    if isinstance(o, list):
        return [_strip_ids(x) for x in o]
    return o


def test_export_and_import(admin, kc, realm):
    pe = kc.connection.raw_post(f"admin/realms/{realm}/partial-export?exportClients=true&exportGroupsAndRoles=true", data={}).json()
    assert "users" not in pe and {"clients", "groups", "roles", "components"} <= set(pe)
    assert "privateKey" not in json.dumps(pe)  # Admin API 의 partial export 엔 사용자도 개인키도 없다
    subprocess.run(["docker", "exec", CONTAINER, "rm", "-f", "/tmp/learn-export.json"], check=True)
    r = subprocess.run(["docker", "exec", CONTAINER, "/opt/keycloak/bin/kc.sh", "export", "--realm", realm, "--file", "/tmp/learn-export.json",
                        "--users", "same_file", "--http-port=8081", "--http-management-port=9001"],  # 서버가 쥔 포트를 피해야 Address already in use 가 안 난다
                       capture_output=True, text=True, timeout=180)
    assert r.returncode == 0 and "Export finished successfully" in r.stdout, r.stderr[-500:] + r.stdout[-500:]
    out = json.loads(subprocess.run(["docker", "exec", CONTAINER, "cat", "/tmp/learn-export.json"], capture_output=True, text=True, check=True).stdout)
    bob = next(u for u in out["users"] if u["username"] == "bob")
    assert bob["credentials"][0]["type"] == "password" and "value" in json.loads(bob["credentials"][0]["secretData"])  # 해시+salt
    assert "privateKey" in json.dumps(out) and [g["path"] for g in out["groups"]] == ["/eng"]
    imp = _strip_ids(out) | {"realm": f"{realm}-copy"}
    with pytest.raises(KeycloakPostError) as e:
        admin.create_realm(out | {"realm": f"{realm}-copy", "id": f"{realm}-copy"})
    assert json.loads(e.value.response_body)["errorMessage"] == "Duplicate resource error"  # 역할/클라이언트 id 가 원본과 겹친다
    admin.create_realm(imp)
    try:
        assert login(f"{realm}-copy", "bob", "goodpass1") == (200, None)  # 해시 그대로 옮겨져 같은 비밀번호로 로그인
        kids = lambda r: {k["kid"] for k in requests.get(well_known(r)["jwks_uri"], timeout=10).json()["keys"]}  # noqa: E731
        assert kids(f"{realm}-copy") == kids(realm)  # 개인키까지 복제됐다 (운영 복제 때는 키를 빼거나 새로 만든다)
    finally:
        admin.delete_realm(f"{realm}-copy")
    pi = {"ifResourceExists": "SKIP", "users": [{"username": "frank1", "enabled": True, "email": "frank1@example.com", "firstName": "F", "lastName": "One",
                     "credentials": [{"type": "password", "value": "goodpass1"}]}],
          "groups": [{"name": "ops", "path": "/ops"}]}  # 그룹엔 path 가 필요하다 (없으면 500 NPE)
    res = kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps(pi)).json()
    assert (res["added"], res["skipped"]) == (2, 0)
    res = kc.connection.raw_post(f"admin/realms/{realm}/partialImport", data=json.dumps(pi)).json()
    assert (res["added"], res["skipped"]) == (0, 2)
    assert login(realm, "frank1", "goodpass1") == (200, None)
