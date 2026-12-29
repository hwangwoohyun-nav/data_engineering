# 04. 분류·태그·용어집

**한 줄 요약**: 자산에 붙는 라벨은 두 종류다. **Classification → Tag**(`PII.Sensitive` 처럼 "분류.태그" FQN, 분류 단위로 상호 배타 가능, 시스템 분류 PII/Tier/PersonalData/Certification 제공) 과 **Glossary → GlossaryTerm**(계층·동의어·관계·리뷰어를 가진 비즈니스 용어, 자산에는 `source: Glossary` 인 TagLabel 로 붙음). 둘 다 테이블/열의 `tags[]` 에 `TagLabel{tagFQN, source, labelType, state}` 로 PATCH 하고, 상호 배타·비활성화 위반은 400, 태그 삭제/이름 변경은 자산에 전파된다. 용어에 리뷰어가 있으면 이벤트 기반 거버넌스 워크플로가 몇 초 뒤 `In Review` 로 바꾸고 승인 태스크를 만든다.

## 핵심 개념

### Classification / Tag
- `POST /classifications {name, description, mutuallyExclusive}` → `POST /tags {name, classification, description}`. 태그 FQN 은 `분류.태그`. `provider` 는 사용자가 만들면 `user`, 부트스트랩은 `system`(PII 는 `mutuallyExclusive=true`, `termCount=3`: None/NonSensitive/Sensitive; Tier 는 Tier1~5). system 분류는 삭제 400.
- 자산에 붙이기: `PATCH /tables/{id}` 에 `{"op":"add","path":"/tags/0","value":{"tagFQN":"X.Gold","source":"Classification","labelType":"Manual","state":"Confirmed"}}`. 열은 `/columns/{i}/tags/0`. 응답 TagLabel 에는 `name/description/appliedBy` 가 채워진다. `labelType` 은 Manual/Propagated/Automated/Derived/Generated, `state` 는 Suggested/Confirmed.
- 상호 배타 분류의 태그 둘을 같은 자산(또는 같은 열) 에 붙이면 `400 Tag labels X.Silver and X.Gold are mutually exclusive and can't be assigned together`. PII.Sensitive + PII.NonSensitive 도 같다.
- 사용 수: `GET /tags/name/{fqn}?fields=usageCount`, 분류도 `fields=usageCount`. 자산 목록 `GET /tags/name/{fqn}/assets`. 검색은 `query_filter: {"term": {"tags.tagFQN": fqn}}` 또는 facet `sterms#tags.tagFQN`.
- 태그를 hard delete 하면 자산의 `tags[]` 에서도 빠진다. 분류를 `disabled: true` 로 PATCH 하면 그 태그를 새로 붙일 때 `400 ... is disabled and can't be assigned to a data asset`(이미 붙은 것은 남는다).

### Glossary / GlossaryTerm
- `POST /glossaries {name}` → `POST /glossaryTerms {name, glossary, parent?, description, synonyms[], relatedTerms[FQN 문자열], reviewers[EntityReference], owners, tags}`. 용어 FQN 은 `용어집.부모.용어`(이름에 공백 가능: `gl.Customer.VIP Customer`).
- 계층: `parent` 로 만들고 `fields=children,childrenCount`. 자식이 있는 용어/용어집은 `recursive=true` 없이는 `400 glossaryTerm is not empty`/`glossary is not empty`.
- 관계: 2.x 에서 `relatedTerms` 는 양방향 **relation 객체**(`relationType: relatedTo`, `relationshipType` 참조, `term`, `provenance`, `status`) 로 돌아온다(온톨로지 기능 `/glossaryTerms/{id}/relations`, `relationTypes` 와 연결). 만들 때는 FQN 문자열 목록.
- 동의어는 검색 인덱스에 들어가 `q=Buyer` 로 `Customer` 가 찾아진다(`glossary_term_search_index`).
- **리뷰어와 승인 워크플로**: 리뷰어를 둔 용어의 POST 응답은 `entityStatus: Approved` 지만, 배포된 거버넌스 워크플로 `GlossaryTermApprovalWorkflow`(`GET /governance/workflowDefinitions/name/...`: `deployed: true`, trigger `eventBasedEntity` on glossaryTerm Created/Updated) 가 **비동기로 2초쯤 뒤** `In Review` 로 바꾸고 `GET /tasks?entityLink=<#E::glossaryTerm::fqn>` 에 `RequestApproval`(category Approval, status Open) 태스크를 만든다. 만든 사람이 리뷰어 본인이면 워크플로가 바로 Approved 로 둔다. 승인 처리(태스크 resolve) 는 10장.
- 자산에 붙이기: TagLabel 의 `source: "Glossary"`. 사용 수/자산 목록은 태그와 같은 패턴(`fields=usageCount`, `/glossaryTerms/name/{fqn}/assets`). **테이블에 붙인 용어는 그 테이블의 모든 열에 `labelType: Derived` 로 내려간다** → 자산 목록에 `tableColumn` 항목이 열 수만큼 같이 나온다.
- 일괄 연결: `PUT /glossaryTerms/{id}/assets/add {"assets":[{"id","type":"table"}], "dryRun": false}` → `{status: success, numberOfRowsPassed, numberOfRowsPendingApproval ...}`. 제거는 `/assets/remove`.
- 용어 이름을 바꾸면(`PATCH /name`) 자식 FQN 과 자산에 붙은 `tagFQN` 이 비동기로 전부 바뀐다(수 초).

## 헷갈렸던 점 / 함정
- TagLabel 의 `source` 를 빼먹으면 Classification 으로 간주되어 용어 FQN 을 못 찾는다. 용어는 반드시 `"source": "Glossary"`.
- 2.x 에는 `/feed` 가 없다. 태스크는 `/tasks`, 대화는 `/conversations`.
- 태그 삭제는 `recursive=true&hardDelete=true` 로 해야 자식 태그와 자산 라벨까지 정리된다.
- 자산에 붙은 라벨의 `description` 은 태그의 설명이 복사된 것이라, 태그 설명을 바꿔도 자산 응답은 다음 조회 때 반영된다(저장된 값은 tagFQN 뿐).

## 오해 → 실제
- **오해**: 리뷰어를 둔 용어는 POST 응답부터 Draft/In Review 상태다.
  **실제**: 응답은 `Approved` 이고 이벤트 기반 워크플로가 약 2초 뒤 `In Review` 로 바꾸며 그때 승인 태스크가 생긴다. 동기 API 만 보고 "승인 기능이 안 된다" 고 판단하면 틀린다 (`test_reviewer_who_is_not_creator_puts_term_in_review`).
- **오해**: `/glossaryTerms/name/{fqn}/assets` 는 용어를 붙인 테이블만 돌려준다.
  **실제**: 테이블 라벨이 열마다 `Derived` 라벨로 내려가므로 `tableColumn` 자산이 함께 나온다 (`test_glossary_term_as_tag_rename_and_bulk_assets`).
- **오해**: `relatedTerms` 는 만들 때처럼 EntityReference 배열로 돌아온다.
  **실제**: 만들 때는 FQN 문자열 배열(EntityReference 를 주면 `400 Invalid request format`), 응답은 `relationType/relationshipType/term` 을 가진 relation 객체다 (`test_glossary_terms_hierarchy_synonyms_relations`).

## 대응 테스트
- [tests/test_04_tags_glossary.py](../tests/test_04_tags_glossary.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/how-to-guides/data-governance/classification , https://docs.open-metadata.org/latest/how-to-guides/data-governance/glossary , https://docs.open-metadata.org/latest/how-to-guides/data-governance/workflows (거버넌스 워크플로), https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/type/taglabel
