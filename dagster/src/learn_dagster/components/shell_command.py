"""15장: 재사용 가능한 커스텀 컴포넌트. dg scaffold component ShellCommand 로 만든 뼈대에 스키마와 build_defs 를 채웠다.
pyproject 의 registry_modules(learn_dagster.components.*) 덕에 dg list components 에 뜬다."""
import subprocess
from collections.abc import Sequence
from pathlib import Path

import dagster as dg


class ShellCommand(dg.Component, dg.Model, dg.Resolvable):
    """셸 스크립트 하나를 asset(들) 로 모델링한다.

    defs.yaml 의 attributes 가 이 클래스의 필드다 (Resolvable 이 YAML 스키마를 만든다).
    """

    script_path: str
    asset_specs: Sequence[dg.ResolvedAssetSpec]
    shell: str = "sh"

    @classmethod
    def get_spec(cls) -> dg.ComponentTypeSpec:
        return dg.ComponentTypeSpec(owners=["team:learn"], tags=["shell", "script"])

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        script = Path(context.path, self.script_path).absolute()                                      # context.path = defs.yaml 이 있는 폴더

        @dg.multi_asset(name=Path(self.script_path).stem, specs=self.asset_specs)
        def _asset(context: dg.AssetExecutionContext):
            out = self.execute(script, context)
            for spec in self.asset_specs:
                yield dg.MaterializeResult(asset_key=spec.key, metadata={"stdout": out.strip(), "script": str(script)})

        return dg.Definitions(assets=[_asset])

    def execute(self, script: Path, context: dg.AssetExecutionContext) -> str:
        return subprocess.run([self.shell, str(script)], check=True, capture_output=True, text=True).stdout
