"""코드 위치 기본 executor. 한 모듈에 @definitions 가 있으면 그 모듈의 다른 정의는 로드되지 않으므로 파일을 나눈다."""
import dagster as dg


@dg.definitions
def executor():
    return dg.Definitions(executor=dg.multiprocess_executor.configured({"max_concurrent": 2}))        # job 에 executor_def 가 있으면 그것이 우선
