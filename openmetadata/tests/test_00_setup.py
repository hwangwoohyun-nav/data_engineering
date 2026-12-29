"""notes/00-setup.md 의 증거: 구성 요소, 로그인/JWT, SDK 연결, 서버가 부트스트랩해 두는 것."""
import base64
import json

import jwt
import pytest
import requests

from conftest import (ADMIN_EMAIL, ADMIN_PASSWORD, API, ES_URL, OM_URL, Api, OMError, bot_token, login,
                      personal_access_token, sdk_client, unique)

ADMIN_URL = OM_URL.replace("18585", "18586")


def jwt_payload(token):
    """서명 검증 없이 payload 만 본다 (검증은 test_login_token_is_verifiable_with_jwks)."""
    return jwt.decode(token, options={"verify_signature": False})


def test_server_version_and_healthcheck(api, om):
    v = api.get("/system/version")
    assert v["version"] == "2.1.2" and len(v["revision"]) == 40
    # SDK 는 서버 버전과 자기 버전(openmetadata-ingestion) 을 둘 다 안다
    assert om.get_server_version() == "2.1.2"
    assert om.client_version == "2.1.2.0"  # property. 서버 2.1.2 ↔ 패키지 2.1.2.x 를 맞춘다
    assert om.health_check() is True
    # admin 포트(8586) 의 healthcheck 는 서버 + 메타데이터 DB + deadlock 세 항목
    health = requests.get(f"{ADMIN_URL}/healthcheck", timeout=10).json()
    assert set(health) == {"OpenMetadataServerHealthCheck", "database", "deadlocks"}
    assert all(h["healthy"] for h in health.values())


def test_requests_without_token_are_401():
    r = requests.get(f"{API}/users", timeout=10)
    assert r.status_code == 401 and r.json() == {"code": 401, "message": "Not Authorized! Token not present"}
    r = requests.get(f"{API}/users", headers={"Authorization": "Bearer not-a-jwt"}, timeout=10)
    assert r.status_code == 401 and "Invalid token" in r.json()["message"]
    # 버전/health 는 인증 없이 열려 있다 (로드밸런서/모니터링 용)
    assert requests.get(f"{API}/system/version", timeout=10).status_code == 200
    with pytest.raises(OMError) as e:
        Api().get("/tables")
    assert e.value.status == 401


def test_login_returns_short_lived_jwt_with_claims():
    # basic 인증은 비밀번호를 base64 로 보낸다 (암호화가 아니라 인코딩; 운영은 HTTPS 전제)
    r = requests.post(f"{API}/users/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}, timeout=10)
    assert r.status_code in (400, 401)  # base64 가 아니면 거부
    token = login()
    p = jwt_payload(token)
    assert p["sub"] == "admin" and p["email"] == ADMIN_EMAIL and p["roles"] == ["Admin"]
    assert p["isBot"] is False and p["tokenType"] == "OM_USER" and p["iss"] == "open-metadata.org"
    assert p["exp"] - p["iat"] == 3600  # 로그인 access token 은 1시간
    # 토큰으로 내 정보 조회
    me = Api(token).get("/users/loggedInUser")
    assert me["name"] == "admin" and me["isAdmin"] is True


def test_login_token_is_verifiable_with_jwks():
    # 서버가 RSA 개인키로 서명하고 공개키를 /system/config/jwks 로 공개한다 (ingestion/다른 서비스가 검증)
    jwks = requests.get(f"{API}/system/config/jwks", timeout=10).json()
    token = login()
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    key = next(k for k in jwks["keys"] if k["kid"] == header["kid"])
    public_key = jwt.algorithms.RSAAlgorithm.from_jwk(json.dumps(key))
    claims = jwt.decode(token, public_key, algorithms=["RS256"], issuer="open-metadata.org")
    assert claims["sub"] == "admin"
    auth = requests.get(f"{API}/system/config/auth", timeout=10).json()
    assert auth["provider"] == "basic" and auth["tokenValidationAlgorithm"] == "RS256"
    assert auth["publicKeyUrls"] == ["http://localhost:8585/api/v1/system/config/jwks"]


def test_bot_token_has_no_expiry(api):
    token = bot_token(api, "ingestion-bot")
    p = jwt_payload(token)
    assert p["sub"] == "ingestion-bot" and p["isBot"] is True and p["tokenType"] == "BOT"
    assert p["roles"] == ["IngestionBotRole"] and p["exp"] is None
    bot_api = Api(token)
    assert bot_api.get("/users/loggedInUser")["isBot"] is True
    # 부트스트랩된 bots: ingestion-bot 외에 앱/거버넌스/리니지 등 기능별 bot 이 따로 있다
    bots = {b["name"] for b in api.get("/bots", limit=50)["data"]}
    assert {"ingestion-bot", "lineage-bot", "governance-bot", "autoClassification-bot"} <= bots


def test_personal_access_token_outlives_login_token(api):
    pat = personal_access_token(login(), unique("pat"), expiry="1")
    p = jwt_payload(pat["jwtToken"])
    assert p["sub"] == "admin" and p["tokenType"] == "PERSONAL_ACCESS" and 86000 < p["exp"] - p["iat"] <= 86400
    assert Api(pat["jwtToken"]).get("/users/loggedInUser")["name"] == "admin"
    tokens = api.get("/users/security/token", username="admin")["data"]
    assert pat["token"] in {t["token"] for t in tokens}
    api.put("/users/security/token/revoke", {"tokenIds": [pat["token"]]})
    assert pat["token"] not in {t["token"] for t in api.get("/users/security/token", username="admin")["data"]}


def test_sdk_client_connects_with_jwt(admin_token, ingestion_token):
    om = sdk_client(admin_token)
    assert om.health_check() and om.get_server_version() == "2.1.2"
    bot = sdk_client(ingestion_token)
    assert bot.health_check()
    bot.close()
    # health_check() 는 인증이 필요 없는 /system/version 만 부르므로 잘못된 토큰으로도 True 다.
    # 토큰이 맞는지는 실제 엔티티 조회로 확인해야 한다 (APIError 401).
    from metadata.generated.schema.entity.teams.user import User
    from metadata.ingestion.ometa.client import APIError

    bad = sdk_client("bad")
    assert bad.health_check() is True
    with pytest.raises(APIError, match="Invalid token"):
        bad.get_by_name(User, "admin")
    assert om.get_by_name(User, "admin").name.root == "admin"  # 응답은 pydantic 모델, 이름은 RootModel
    om.close()


def test_bootstrapped_roles_policies_classifications(api):
    roles = {r["name"] for r in api.get("/roles", limit=100)["data"]}
    assert {"DataConsumer", "DataSteward", "IngestionBotRole"} <= roles
    policies = {p["name"] for p in api.get("/policies", limit=100)["data"]}
    assert {"DataConsumerPolicy", "DataStewardPolicy", "OrganizationPolicy", "TeamOnlyPolicy"} <= policies
    classifications = {c["name"] for c in api.get("/classifications", limit=100)["data"]}
    assert {"PII", "Tier", "PersonalData", "Certification"} <= classifications
    teams = [(t["name"], t["teamType"]) for t in api.get("/teams", limit=100)["data"]]
    assert ("Organization", "Organization") in teams  # 팀 계층의 루트
    types = {t["name"] for t in api.get("/metadata/types", category="entity", limit=200)["data"]}
    assert {"table", "databaseSchema", "database", "topic", "pipeline", "dashboard", "mlmodel", "container",
            "glossaryTerm", "user", "team"} <= types
    apps = {a["name"] for a in api.get("/apps", limit=100)["data"]}
    assert {"SearchIndexingApplication", "DataInsightsApplication"} <= apps


def test_search_indexes_exist_in_elasticsearch():
    # 서버가 기동하면서 엔티티 유형마다 ES 인덱스를 만들어 둔다 (검색/탐색은 ES, 진실은 PostgreSQL)
    try:
        r = requests.get(f"{ES_URL}/_cat/indices?format=json&h=index,docs.count", timeout=5)
    except requests.RequestException:
        pytest.skip("Elasticsearch 19210 에 직접 접근 불가")
    indices = {i["index"]: int(i["docs.count"]) for i in r.json()}
    aliases = {a["alias"]: a["index"] for a in requests.get(f"{ES_URL}/_cat/aliases?format=json&h=alias,index", timeout=5).json()}
    names = set(indices) | set(aliases)  # 15장의 recreateIndex 뒤에는 <name>_rebuild_<ts> 인덱스 + alias 가 된다
    assert {"table_search_index", "topic_search_index", "glossary_term_search_index", "user_search_index", "classification_search_index"} <= names
    assert indices[aliases.get("classification_search_index", "classification_search_index")] >= 5  # 부트스트랩된 분류가 이미 색인돼 있다


def test_pipeline_service_client_needs_airflow(api):
    # 서버는 ingestion 을 직접 돌리지 않고 파이프라인 서비스 클라이언트(기본 Airflow) 에 맡긴다. 없으면 200 + code 404
    r = api.req("GET", "/services/ingestionPipelines/status").json()
    assert r["platform"] == "Airflow"
    assert r["code"] == 200 or (r["code"] == 404 and "Unable to connect to Airflow" in r["reason"])


def test_prometheus_metrics_on_admin_port():
    text = requests.get(f"{ADMIN_URL}/prometheus", timeout=10).text
    assert "http_server_requests_sec_seconds_bucket" in text and "jvm_memory_used_bytes" in text
