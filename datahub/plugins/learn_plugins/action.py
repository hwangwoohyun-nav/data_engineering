"""받은 이벤트를 JSON Lines 파일에 그대로 적는 커스텀 Action. recipe: `action: {type: learn_plugins.action.FileAction, config: {path: …}}`."""
import json

from pydantic import BaseModel

from datahub_actions.action.action import Action
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.pipeline.pipeline_context import PipelineContext


class FileActionConfig(BaseModel):
    path: str


class FileAction(Action):
    def __init__(self, config: FileActionConfig, ctx: PipelineContext):
        self.config = config
        self.ctx = ctx

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "Action":
        return cls(FileActionConfig.model_validate(config_dict or {}), ctx)

    def act(self, event: EventEnvelope) -> None:
        with open(self.config.path, "a") as f:
            f.write(event.as_json() + "\n")

    def close(self) -> None:
        pass
