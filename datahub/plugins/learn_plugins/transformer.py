"""dataset 의 description 뒤에 접미사를 붙이는 커스텀 트랜스포머. aspect 단위(DatasetTransformer) 와 범용(Transformer) 두 가지."""
from typing import Iterable, List, Optional

from datahub.configuration.common import ConfigModel
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import EndOfStream, PipelineContext, RecordEnvelope
from datahub.ingestion.api.transform import Transformer
from datahub.ingestion.transformer.dataset_transformer import DatasetPropertiesTransformer
from datahub.metadata.schema_classes import DatasetPropertiesClass


class SuffixConfig(ConfigModel):
    suffix: str


class DescriptionSuffixTransformer(DatasetPropertiesTransformer):
    """datasetProperties 가 지나갈 때만 불린다. 그 aspect 가 없는 dataset 엔 아무 일도 없다."""

    def __init__(self, config: SuffixConfig, ctx: PipelineContext):
        super().__init__()
        self.config = config
        self.ctx = ctx

    @classmethod
    def create(cls, config_dict, ctx):
        return cls(SuffixConfig.model_validate(config_dict), ctx)

    def transform_aspect(self, entity_urn: str, aspect_name: str, aspect):
        if aspect and aspect.description is not None:
            aspect.description = aspect.description + self.config.suffix
        return aspect


class CountingTransformer(Transformer):
    """모든 레코드를 그대로 흘리며 센다. 스트림 끝(EndOfStream 제어 레코드) 에 요약 aspect 를 하나 더 낸다."""

    def __init__(self, config: ConfigModel, ctx: PipelineContext):
        self.ctx = ctx
        self.seen = 0

    @classmethod
    def create(cls, config_dict, ctx):
        return cls(ConfigModel.model_validate(config_dict or {}), ctx)

    def transform(self, record_envelopes: Iterable[RecordEnvelope]) -> Iterable[RecordEnvelope]:
        for env in record_envelopes:
            if isinstance(env.record, EndOfStream):   # 파이프라인이 마지막에 한 번 보내는 제어 레코드
                yield RecordEnvelope(MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:learn,{self.ctx.pipeline_name or 'pipeline'}_summary,PROD)",
                    aspect=DatasetPropertiesClass(description=f"{self.seen} records passed")), metadata={"workunit_id": "counting-summary"})   # 싱크 콜백이 workunit_id 를 읽는다
                yield env
                continue
            self.seen += 1
            yield env
