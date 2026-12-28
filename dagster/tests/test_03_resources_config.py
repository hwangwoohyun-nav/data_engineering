"""notes/03-resources-config.md 의 증거. ConfigurableResource/Config/RunConfig/EnvVar 의 검증·생명주기·실행 시점 치환."""
import dagster as dg
import pytest
from pydantic import ValidationError

from .conftest import chapter

m = chapter("03_resources_config.resources_config")
CREDS = m.Credentials(username="u", password="p")


# ---- 리소스 정의와 검증 ----
def test_resource_is_a_pydantic_model_constructed_directly_in_tests():
    api = m.ApiClient(credentials=CREDS, timeout_s=9)
    assert (api.base_url, api.timeout_s, api.credentials.username) == ("https://api.example.com", 9, "u")
    assert api.get("/x") == {"url": "https://api.example.com/x", "auth": "", "timeout": 9}   # setup 전이라 토큰 없음
    with pytest.raises(ValidationError, match="Input should be greater than 0"):
        m.ApiClient(credentials=CREDS, timeout_s=0)
    with pytest.raises(ValidationError, match="password"):
        m.Credentials(username="u")
    assert m.Credentials(username="u", password="p", typo_field=1).username == "u"           # 모르는 필드는 조용히 무시
    assert not hasattr(m.Credentials(username="u", password="p", typo_field=1), "typo_field")


def test_asset_gets_resource_by_parameter_name_and_missing_resource_fails_at_definition():
    r = dg.materialize([m.ch03_fetched], resources={"api": m.ApiClient(credentials=CREDS)})
    assert r.asset_value("ch03_fetched") == {"url": "https://api.example.com/orders?limit=10", "auth": "token-for-u", "timeout": 5, "tags": [], "attempts": 3}
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="resource with key 'api' required by op 'ch03_fetched' was not provided"):
        dg.materialize([m.ch03_fetched])
    assert dg.materialize([m.ch03_hits], resources={"counter": m.Counter(), "unused": m.ApiClient(credentials=CREDS)}).success   # 남는 리소스는 괜찮다


def test_lifecycle_hooks_run_once_per_run_on_a_copy_and_only_if_used():
    log = []

    class Life(dg.ConfigurableResource):
        name: str

        def setup_for_execution(self, context: dg.InitResourceContext):
            log.append(("setup", id(self)))

        def teardown_after_execution(self, context: dg.InitResourceContext):
            log.append(("teardown", id(self)))

    life = Life(name="x")

    @dg.asset
    def ch03_l1(life: Life):
        return 1

    @dg.asset
    def ch03_l2(life: Life):
        return 2

    @dg.asset
    def ch03_l3():
        return 3

    dg.materialize([ch03_l1, ch03_l2, ch03_l3], resources={"life": life})
    assert [e[0] for e in log] == ["setup", "teardown"]       # asset 둘이 써도 in-process 에선 run 당 한 번
    assert log[0][1] != id(life)                               # 원본이 아니라 run 용 복사본에서 돈다
    log.clear()
    dg.materialize([ch03_l3], resources={"life": life})
    assert log == []                                           # 아무 step 도 안 쓰면 초기화도 안 한다


def test_private_state_set_in_setup_is_visible_to_assets_but_not_on_the_original_object():
    api = m.ApiClient(credentials=CREDS)
    r = dg.materialize([m.ch03_fetched], resources={"api": api})
    assert r.asset_value("ch03_fetched")["auth"] == "token-for-u"
    assert api._log == [] and api._token == ""                 # 복사본에만 기록됐다


def test_bare_python_object_via_resource_param_is_shared_across_runs():
    counter = m.Counter()
    dg.materialize([m.ch03_hits], resources={"counter": counter})
    assert dg.materialize([m.ch03_hits], resources={"counter": counter}).asset_value("ch03_hits") == 2
    assert counter.n == 2


def test_required_resource_keys_and_context_resources_still_work():
    @dg.asset(required_resource_keys={"api"})
    def ch03_ctx(context: dg.AssetExecutionContext):
        return context.resources.api.get("/ctx")["url"]

    assert dg.materialize([ch03_ctx], resources={"api": m.ApiClient(credentials=CREDS)}).asset_value("ch03_ctx") == "https://api.example.com/ctx"


def test_resource_context_gives_access_to_the_instance():
    class WithCtx(dg.ConfigurableResource):
        def where(self):
            return self.get_resource_context().instance.storage_directory()

    with dg.DagsterInstance.ephemeral() as inst:
        ctx = dg.build_init_resource_context(instance=inst)
        assert WithCtx().with_resource_context(ctx).where() == inst.storage_directory()


# ---- Config ----
def test_config_defaults_and_three_ways_to_pass_run_config():
    R = {"api": m.ApiClient(credentials=CREDS)}
    got = dg.materialize([m.ch03_fetched], resources=R,
                         run_config=dg.RunConfig({"ch03_fetched": m.FetchConfig(path="/users", limit=5, tags=["a"], retry=m.RetryConfig(attempts=1))})).asset_value("ch03_fetched")
    assert got == {"url": "https://api.example.com/users?limit=5", "auth": "token-for-u", "timeout": 5, "tags": ["a"], "attempts": 1}
    got = dg.materialize([m.ch03_fetched], resources=R, run_config={"ops": {"ch03_fetched": {"config": {"path": "/dict", "limit": 2}}}}).asset_value("ch03_fetched")
    assert got["url"] == "https://api.example.com/dict?limit=2" and got["attempts"] == 3      # YAML/dict 형태 (ops.<asset>.config), 나머지는 기본값
    got = dg.materialize([m.ch03_fetched], resources=R, run_config=dg.RunConfig(ops={"ch03_fetched": {"config": {"path": "/kw"}}})).asset_value("ch03_fetched")
    assert got["url"] == "https://api.example.com/kw?limit=10"


def test_config_is_validated_before_any_step_runs():
    R = {"api": m.ApiClient(credentials=CREDS)}
    with pytest.raises(ValidationError, match="Input should be less than or equal to 100"):
        dg.materialize([m.ch03_fetched], resources=R, run_config={"ops": {"ch03_fetched": {"config": {"limit": 1000}}}})
    with pytest.raises(dg.DagsterInvalidConfigError, match='Received unexpected config entry "nope" at path root:ops:ch03_fetched:config'):
        dg.materialize([m.ch03_fetched], resources=R, run_config={"ops": {"ch03_fetched": {"config": {"nope": 1}}}})
    with pytest.raises(dg.DagsterInvalidConfigError, match=r"Missing required config entry \"ops\" at the root.*\{'ops': \{'ch03_report': \{'config': \{'table': '...'\}\}\}\}"):
        dg.materialize([m.ch03_fetched, m.ch03_report], resources=R)               # 기본값 없는 필드는 run config 필수

    class Required(dg.Config):
        must: str = ...              # ... 은 "기본값 없음, 반드시 줘야 한다"

    with pytest.raises(ValidationError, match="must"):
        Required(must=None)


def test_config_can_pull_env_vars_at_launch():
    class Secret(dg.Config):
        secret: str

    @dg.asset
    def ch03_secret(config: Secret):
        return config.secret

    import os
    os.environ["LEARN_CH03_SECRET"] = "s3cret"
    assert dg.materialize([ch03_secret], run_config=dg.RunConfig({"ch03_secret": Secret(secret=dg.EnvVar("LEARN_CH03_SECRET"))})).asset_value("ch03_secret") == "s3cret"
    assert dg.materialize([ch03_secret], run_config={"ops": {"ch03_secret": {"config": {"secret": {"env": "LEARN_CH03_SECRET"}}}}}).asset_value("ch03_secret") == "s3cret"


# ---- EnvVar ----
def test_env_var_is_resolved_at_run_time_not_at_construction(monkeypatch):
    monkeypatch.delenv("LEARN_API_PASSWORD", raising=False)
    api = m.ApiClient(credentials=m.Credentials(username="u", password=dg.EnvVar("LEARN_API_PASSWORD")))   # 없어도 만들어진다
    assert isinstance(api.credentials.password, dg.EnvVar) and isinstance(api.credentials.password, str)
    with pytest.raises(RuntimeError, match="Attempted to directly retrieve environment variable"):
        str(api.credentials.password)                                                 # 값으로 쓰려 하면 거부: UI 노출 방지
    with pytest.raises(dg.DagsterInvalidConfigError, match='environment variable "LEARN_API_PASSWORD" which is not set'):
        dg.materialize([m.ch03_fetched], resources={"api": api})
    monkeypatch.setenv("LEARN_API_PASSWORD", "s3cret")
    assert dg.materialize([m.ch03_fetched], resources={"api": api}).asset_value("ch03_fetched")["auth"] == "token-for-u"
    assert dg.EnvVar("LEARN_API_PASSWORD").get_value() == "s3cret"
    assert dg.EnvVar("LEARN_NOPE").get_value() is None and dg.EnvVar("LEARN_NOPE").get_value("dflt") == "dflt"
    monkeypatch.setenv("LEARN_PORT", "5432")
    assert dg.EnvVar.int("LEARN_PORT").get_value() == 5432


def test_resource_config_can_be_given_or_overridden_at_launch():
    class Db(dg.ConfigurableResource):
        table: str

    @dg.asset
    def ch03_db(db: Db) -> str:
        return db.table

    with pytest.raises(dg.DagsterInvalidConfigError, match='Missing required config entry "resources"'):
        dg.materialize([ch03_db], resources={"db": Db.configure_at_launch()})
    assert dg.materialize([ch03_db], resources={"db": Db.configure_at_launch()}, run_config=dg.RunConfig(resources={"db": Db(table="t1")})).asset_value("ch03_db") == "t1"
    assert dg.materialize([ch03_db], resources={"db": Db.configure_at_launch()}, run_config={"resources": {"db": {"config": {"table": "t2"}}}}).asset_value("ch03_db") == "t2"
    assert dg.materialize([ch03_db], resources={"db": Db(table="fixed")}, run_config={"resources": {"db": {"config": {"table": "t3"}}}}).asset_value("ch03_db") == "t3"   # 고정값도 덮인다


def test_resources_work_the_same_in_op_jobs_and_legacy_resource_decorator():
    @dg.op
    def ch03_op(api: m.ApiClient):
        return api.get("/op")["url"]

    @dg.job(resource_defs={"api": m.ApiClient(credentials=CREDS)})
    def ch03_job():
        ch03_op()

    assert ch03_job.execute_in_process().output_for_node("ch03_op") == "https://api.example.com/op"

    @dg.resource(config_schema={"n": int})
    def legacy(init_context):
        return init_context.resource_config["n"]

    @dg.asset(required_resource_keys={"legacy"})
    def ch03_legacy(context):
        return context.resources.legacy

    assert dg.materialize([ch03_legacy], resources={"legacy": legacy.configured({"n": 9})}).asset_value("ch03_legacy") == 9
