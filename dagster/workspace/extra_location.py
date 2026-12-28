"""12장: workspace.yaml 의 두 번째 코드 로케이션. 다른 프로세스에서 로드되므로 asset key 가 겹쳐도 되지만 UI 에서 충돌로 표시된다."""
import dagster as dg


@dg.asset(group_name="extra")
def extra_asset() -> int:
    return 42


defs = dg.Definitions(assets=[extra_asset], jobs=[dg.define_asset_job("extra_job", selection=[extra_asset])])
