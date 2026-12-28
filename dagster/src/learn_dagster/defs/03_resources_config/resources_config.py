"""03장. Resource(외부 연결/클라이언트) 와 Config(실행 파라미터), EnvVar(런타임 환경 변수).
- ConfigurableResource: 필드 = config 스키마(pydantic). 생명주기 hook(setup_for_execution/teardown_after_execution), PrivateAttr 상태.
- 리소스 안의 리소스(ResourceDependency), configure_at_launch(), 날 파이썬 객체(ResourceParam).
- Config: asset/op 의 config 파라미터. RunConfig 로 실행 때 준다. 기본값/검증/중첩.
- EnvVar: 코드 로드 시점이 아니라 실행 시점에 읽고 UI 에 감춘다.
"""
import dagster as dg
from pydantic import Field, PrivateAttr


class Credentials(dg.ConfigurableResource):
    username: str
    password: str = Field(description="비밀. EnvVar 로 준다")


class ApiClient(dg.ConfigurableResource):
    """리소스 안에 리소스. setup/teardown 호출 횟수를 기록해 생명주기를 본다."""
    credentials: dg.ResourceDependency[Credentials]
    base_url: str = "https://api.example.com"
    timeout_s: int = Field(default=5, gt=0, le=60)
    _token: str = PrivateAttr(default="")
    _log: list = PrivateAttr(default_factory=list)

    def setup_for_execution(self, context: dg.InitResourceContext) -> None:
        self._token = f"token-for-{self.credentials.username}"
        self._log.append("setup")

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        self._log.append("teardown")

    def get(self, path: str) -> dict:
        return {"url": f"{self.base_url}{path}", "auth": self._token, "timeout": self.timeout_s}


class RetryConfig(dg.Config):
    attempts: int = 3
    backoff_s: float = 0.5


class FetchConfig(dg.Config):
    path: str = "/orders"
    limit: int = Field(default=10, ge=1, le=100, description="최대 100")
    tags: list[str] = []
    retry: RetryConfig = Field(default_factory=RetryConfig)      # 중첩 Config. 문자열 forward ref("RetryConfig") 는 거부된다


@dg.asset(group_name="ch03")
def ch03_fetched(context: dg.AssetExecutionContext, config: FetchConfig, api: ApiClient) -> dict:
    """config 는 실행마다 바뀌는 값, 리소스는 환경마다 바뀌는 연결."""
    r = api.get(f"{config.path}?limit={config.limit}")
    context.log.info("fetched %s", r["url"])
    return {**r, "tags": config.tags, "attempts": config.retry.attempts}


class Counter:
    """ConfigurableResource 가 아닌 날 파이썬 객체. ResourceParam 으로 받는다."""
    def __init__(self):
        self.n = 0

    def hit(self):
        self.n += 1
        return self.n


@dg.asset(group_name="ch03")
def ch03_hits(counter: dg.ResourceParam[Counter]) -> int:
    return counter.hit()


class TableConfig(dg.Config):
    table: str


@dg.asset(group_name="ch03", deps=[ch03_fetched])
def ch03_report(config: TableConfig) -> str:
    return f"report from {config.table}"
