"""defs.yaml 에서 {{ ... }} 로 쓰는 값/함수. 정의 로드 시점에 평가된다."""
from collections.abc import Callable

import dagster as dg


@dg.template_var
def table_prefix() -> str:
    return "ch15"


@dg.template_var
def component_dir(context: dg.ComponentLoadContext) -> str:
    return context.path.name


@dg.template_var
def compliance_tags() -> Callable[[str, bool], dict[str, str]]:
    def _tags(classification: str, has_pii: bool = False) -> dict[str, str]:
        retention = {"public": 30, "internal": 90}.get(classification, 90) * (2 if has_pii else 1)
        return {"classification": classification, "retention_days": str(retention)}
    return _tags
