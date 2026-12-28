"""--format python 으로 만든 컴포넌트 인스턴스: YAML 대신 파이썬으로 같은 컴포넌트를 구성한다."""
import dagster as dg


def tally(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return dg.MaterializeResult(metadata={"n": 3})


@dg.component_instance
def load(context: dg.ComponentLoadContext) -> dg.FunctionComponent:
    return dg.FunctionComponent(execution=tally, assets=[dg.AssetSpec(key="ch15_py_tally", group_name="ch15", deps=["ch15_fn_summary"])])
