# 07. 거버넌스 메타데이터: 소유자, 태그, 용어집, 도메인, 구조화 프로퍼티

**한 줄 요약**: 거버넌스 메타데이터는 모두 "엔터티 + 그 엔터티를 가리키는 aspect" 구조다. 태그(`tag` 엔터티 ↔ `globalTags`), 용어(`glossaryTerm`/`glossaryNode` ↔ `glossaryTerms`), 소유자(`corpuser`/`corpGroup` + `ownershipType` ↔ `ownership`), 도메인(`domain` ↔ `domains`), 데이터 프로덕트(`dataProduct` 쪽 `dataProductProperties.assets`), 구조화 프로퍼티(`structuredProperty` 정의 ↔ `structuredProperties` 값). REST/MCP 로 쓸 땐 참조 대상의 존재를 검사하지 않지만(태그 없이 태그 붙이기 가능) UI GraphQL 뮤테이션은 검사한다. 구조화 프로퍼티만 값(허용값·타입·cardinality) 을 서버가 검증하고 검색에서 범위 필터가 된다.

## 핵심 개념

| 종류 | 엔터티(정의) | 붙이는 aspect | 그래프 관계 | 검색 필터 필드 |
|---|---|---|---|---|
| 태그 | `urn:li:tag:<id>` + `tagProperties`(name, description, colorHex) | `globalTags`(엔터티), `editableSchemaMetadata.editableSchemaFieldInfo[].globalTags`(열) | `TaggedWith` | `tags`, `fieldTags` |
| 용어 | `glossaryNode`(`glossaryNodeInfo`), `glossaryTerm`(`glossaryTermInfo`: name/definition/termSource/`parentNode`), `glossaryRelatedTerms`(isRelatedTerms/hasRelatedTerms) | `glossaryTerms`(auditStamp 필수), 열은 editableSchemaMetadata | `IsPartOf`(부모 노드), `IsA`/`HasA`(관련 용어), `TermedWith` | `glossaryTerms`, `fieldGlossaryTerms` |
| 소유자 | `corpuser`/`corpGroup`, 사용자 정의 유형은 `ownershipType` + `ownershipTypeInfo`(created/lastModified 필수) | `ownership.owners[{owner, type, typeUrn}]` — 내장 유형은 `type=TECHNICAL_OWNER` 등, 사용자 정의는 `type=CUSTOM, typeUrn=` | `OwnedBy` | `owners`, `ownerTypes` |
| 도메인 | `domain` + `domainProperties`(name, `parentDomain` 으로 계층) | `domains.domains[]` | `IsPartOf`(하위 도메인), `AssociatedWith` | `domains` |
| 데이터 프로덕트 | `dataProduct` + `dataProductProperties(name, assets[{destinationUrn}])` + 자기 `domains` | 자산 쪽엔 aspect 없음 (프로덕트가 자산 목록을 가진다) | `DataProductContains` | `dataProduct`(단수) |
| 구조화 프로퍼티 | `structuredProperty` + `propertyDefinition`(qualifiedName, valueType `urn:li:dataType:datahub.number/string/date/urn/rich_text`, cardinality SINGLE/MULTIPLE, entityTypes, allowedValues) | `structuredProperties.properties[{propertyUrn, values[]}]` | - | `structuredProperties.<qualifiedName>` (EQUAL, GREATER_THAN 등 숫자 범위) |
| 기타 | - | `deprecation`(deprecated, note, decommissionTime), `institutionalMemory.elements[{url, description}]`, `datasetProperties.customProperties` | - | `deprecated`, `customProperties`(`"키=값"` 문자열) |

- **PATCH 헬퍼** (`DatasetPatchBuilder`): `add_tag/remove_tag`, `for_field("col").add_tag(...).parent()`, `add_term`, `add_owner/remove_owner`, `set_domain`, `add_custom_property`, `set_description`, `add_upstream_lineage`(06장). 전체 교체 대신 덧붙이기. 같은 (owner, type) 은 중복되지 않는다.
- **GraphQL 읽기**: `dataset(urn) { ownership { owners { type ownershipType { urn info { name } } } } tags { tags { tag { urn } } } glossaryTerms { … } domain { domain { urn } } deprecation { … } institutionalMemory { … } properties { customProperties { key value } } structuredProperties { properties { structuredProperty { definition { displayName } } values { … on NumberValue { numberValue } } } } }`. 내장 소유 유형도 `urn:li:ownershipType:__system__technical_owner` 같은 엔터티로 풀려 온다. 데이터 프로덕트의 자산은 `dataProduct(urn) { properties { numAssets } entities(input: {query: "*"}) }`.
- **GraphQL 쓰기(UI 가 쓰는 뮤테이션)**: `addTag/removeTag(input: {tagUrn, resourceUrn, subResourceType: DATASET_FIELD, subResource})`, `addTerm`, `setDomain(entityUrn, domainUrn)`, `batchSetDataProduct(input: {dataProductUrn, resourceUrns})`, `createTag/createGlossaryTerm/createDomain`, `updateDeprecation`, `upsertStructuredProperties`. 대상 urn 이 없으면 400 `Urn does not exist`.
- **구조화 프로퍼티 검증**(서버, MCP 단계 `Failed to validate MCP`): 허용값 밖(45 ∉ {30, 90}), 타입 불일치(`"90"` 문자열), SINGLE 에 값 둘, 정의 안 된 property, 정의의 `valueType` 변경. 색인은 `structuredProperties.<qualifiedName>` 필드로 되어 숫자 범위 필터(`GREATER_THAN`) 가 된다.

### 태그 vs 용어 vs 프로퍼티
- **태그**: 평평한 라벨, 누구나 즉석에서 만든다 (pii, deprecated-soon). 의미 정의 없음.
- **용어집 용어**: 계층(노드)·정의·관련 용어가 있는 비즈니스 어휘. 컬럼에 "이 열은 Email 이다" 처럼 의미를 단다.
- **구조화 프로퍼티**: 타입과 허용값이 있는 key-value. 보존 기간·등급·비용 센터처럼 값으로 필터/정렬할 것. customProperties 는 검증 없는 자유 문자열이라 인제스천 소스가 채우는 용도.

## 헷갈렸던 점 / 함정

- MCP 로 `globalTags` 를 쓰면 **없는 태그 urn 도 그대로 저장**된다 (`exists(tag)` False). 태그 엔터티는 `tagProperties` 를 따로 써야 생긴다. 검색 facet 엔 urn 만 보이고 UI 엔 이름 없는 태그로 뜬다.
- `glossaryTerm.name` GraphQL 필드는 urn 의 id 이고 표시 이름은 `properties.name`.
- `domains.domains` 는 배열이라 REST 로는 둘 이상도 저장되지만 UI/`setDomain` 은 하나만 둔다. 하나로 유지한다.
- 구조화 프로퍼티 정의의 `entityTypes` 는 **쓰기에서 검사하지 않는다** (dataset 전용으로 정의해도 container 에 붙는다). UI 가 어디에 보여 줄지 정하는 메타데이터다.
- `OwnershipTypeInfoClass` 는 `created`/`lastModified` 가 필수 인자다.
- 검색 필드 이름이 aspect 이름과 다르다: `dataProduct`(단수), `fieldTags`, `customProperties` 는 `"tier=gold"` 꼴.
- 관계(그래프) 와 검색 필터는 쓰기 뒤 몇 초 걸린다 → `wait_for`.

## 오해 → 실제

- **오해**: 구조화 프로퍼티 정의의 `entityTypes` 밖 엔터티에 값을 쓰면 거부된다.
  **실제**: 저장된다. 허용값/타입/cardinality/정의 존재만 검증. `test_structured_properties`.
- **오해**: 검색 필터 필드는 `dataProducts` 다.
  **실제**: `dataProduct`. 인덱스 문서 키가 `dataProduct`/`hasDataProduct`. `test_data_product`.
- **오해**: GraphQL `ownership.owners[].ownershipType` 은 CUSTOM 일 때만 채워진다.
  **실제**: 내장 유형도 `__system__technical_owner` 엔터티로 온다. `test_ownership_types`.

## 스스로 답해볼 질문

- 열 수준 태그/용어는 어디에? → `editableSchemaMetadata`(사람이 붙인 것). 인제스천이 가져온 열 태그는 `schemaMetadata.fields[].globalTags`. 둘을 UI 가 합쳐 보여 준다.
- 구조화 프로퍼티는 검색 필터로 쓸 수 있나? → 된다. `structuredProperties.<qualifiedName>` 필드로 EQUAL/범위 비교.

## 대응 테스트

- [tests/test_07_governance_metadata.py](../tests/test_07_governance_metadata.py)

## 참고

- 태그: https://docs.datahub.com/docs/tags , API https://docs.datahub.com/docs/api/tutorials/tags
- 비즈니스 용어집: https://docs.datahub.com/docs/glossary/business-glossary , API https://docs.datahub.com/docs/api/tutorials/terms
- 소유자 API: https://docs.datahub.com/docs/api/tutorials/owners
- 도메인: https://docs.datahub.com/docs/domains , API https://docs.datahub.com/docs/api/tutorials/domains
- 데이터 프로덕트: https://docs.datahub.com/docs/dataproducts
- 구조화 프로퍼티: https://docs.datahub.com/docs/features/feature-guides/properties , API https://docs.datahub.com/docs/api/tutorials/structured-properties
- deprecation API: https://docs.datahub.com/docs/api/tutorials/deprecation , custom properties API: https://docs.datahub.com/docs/api/tutorials/custom-properties
