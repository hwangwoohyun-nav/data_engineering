"""설정에 적힌 테이블 목록을 dataset 으로 내보내는 최소 커스텀 소스. stateful ingestion(stale 삭제) 도 받는다."""
from dataclasses import dataclass, field
from typing import Iterable, List, Optional

from pydantic import Field

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import config_class, platform_name, support_status, SupportStatus
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.state.stale_entity_removal_handler import StaleEntityRemovalSourceReport, StatefulStaleMetadataRemovalConfig
from datahub.ingestion.source.state.stateful_ingestion_base import StatefulIngestionConfigBase, StatefulIngestionSourceBase
from datahub.metadata.schema_classes import DatasetPropertiesClass, GlobalTagsClass, TagAssociationClass


class LearnSourceConfig(StatefulIngestionConfigBase):
    platform: str = "learn"
    env: str = "PROD"
    tables: List[str] = Field(description="dataset 으로 만들 이름들")
    tag: Optional[str] = Field(default=None, description="모든 dataset 에 붙일 태그 urn")
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None


@dataclass
class LearnSourceReport(StaleEntityRemovalSourceReport):
    tables_emitted: List[str] = field(default_factory=list)


@platform_name("Learn")
@config_class(LearnSourceConfig)
@support_status(SupportStatus.ALPHA)
class LearnSource(StatefulIngestionSourceBase):
    def __init__(self, config: LearnSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.report = LearnSourceReport()

    @classmethod
    def create(cls, config_dict, ctx):
        return cls(LearnSourceConfig.model_validate(config_dict), ctx)

    # 1.9: 기본 Source.get_workunit_processors() 가 state_provider 가 있으면 stale 삭제·status·browsePathsV2 등 처리기를 알아서 끼워 넣는다.

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        for name in self.config.tables:
            urn = make_dataset_urn(self.config.platform, name, self.config.env)
            self.report.tables_emitted.append(name)
            yield MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(name=name, description=f"{name} from LearnSource")).as_workunit()
            if self.config.tag:
                yield MetadataChangeProposalWrapper(entityUrn=urn, aspect=GlobalTagsClass(tags=[TagAssociationClass(tag=self.config.tag)])).as_workunit()

    def get_report(self) -> SourceReport:
        return self.report
