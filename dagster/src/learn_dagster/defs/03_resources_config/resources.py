"""03장 리소스 바인딩. 비밀은 EnvVar 로 (실행 시점에 읽고 UI 에 안 보임). 없는 환경 변수는 실행 때 실패한다."""
import dagster as dg

from .resources_config import ApiClient, Counter, Credentials


@dg.definitions
def resources():
    return dg.Definitions(resources={
        "api": ApiClient(credentials=Credentials(username="learn", password=dg.EnvVar("LEARN_API_PASSWORD")), base_url="https://api.example.com"),
        "counter": Counter(),
    })
