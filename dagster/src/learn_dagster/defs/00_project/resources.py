"""리소스 바인딩. @definitions 가 있는 모듈은 그 함수의 반환값만 쓰고 최상위 객체는 무시하므로 asset 과 다른 모듈에 둔다 (00장 노트)."""
import dagster as dg

from .hello import Greeter


@dg.definitions
def resources():
    return dg.Definitions(resources={"greeter": Greeter()})
