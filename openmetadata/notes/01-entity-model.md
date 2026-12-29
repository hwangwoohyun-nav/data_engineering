# 01. 메타데이터 모델과 REST/SDK: 엔티티 계층, FQN, PUT/PATCH, 버전, 삭제

**한 줄 요약**: 모든 자산은 JSON Schema 로 정의된 **엔티티**(id·name·fullyQualifiedName·version·changeDescription·href 를 공통으로 가짐) 이고 계층은 부모를 가리키는 EntityReference 로 이어진다. 만들 때는 `Create*Request`(부모는 FQN 문자열) 를 보내고 돌아오는 것은 엔티티다. `POST` 는 새로 만들기(중복 409), `PUT` 은 create-or-update(요청에 없는 필드는 지움, 단 bot 은 사람이 쓴 설명을 못 지움), `PATCH` 는 JSON Patch 부분 수정이며, 버전은 minor(+0.1)/major(+1.0) 로 오르되 **같은 사용자의 연속 PATCH 는 한 버전으로 합쳐진다**. 삭제는 기본이 soft(복구 가능, 이름 점유) 이고 `hardDelete=true` 라야 사라진다.

## 핵심 개념

### 엔티티 계층과 FQN
- `DatabaseService(learn_x) → Database(shop) → DatabaseSchema(sales) → Table(orders) → Column(id)`. FQN 은 이 이름들을 `.` 으로 이은 것: `learn_x.shop.sales.orders.id`. 열에도 FQN 이 있다.
- 이름에 `.` 이 들어가면 그 부분만 큰따옴표로 감싼다: `learn_x.shop.sales."weird.name"`. 이 문자열 그대로 `/tables/name/{fqn}` 조회가 된다. SDK `fqn.split()` 은 따옴표를 **남긴 채** 쪼개고(`'"weird.name"'`), `fqn.unquote_name()` 으로 벗긴다. `fqn.build(om, Table, service_name=…, database_name=…, schema_name=…, table_name=…)` 로 만든다.
- 응답의 부모는 `EntityReference`(`id/type/name/fullyQualifiedName/href`) 다. `table["databaseSchema"]["type"] == "databaseSchema"`, `table["service"]`, `table["serviceType"]="Postgres"` 처럼 위 계층 전부가 참조로 들어 있다.
- 엔티티 유형마다 REST 경로가 있다: `/services/databaseServices`, `/databases`, `/databaseSchemas`, `/tables`, … (`GET /metadata/types?category=entity` 가 목록).

### Create 요청 vs 엔티티
- `POST /tables` 본문은 `CreateTableRequest`(`name`, `databaseSchema`: 부모 FQN, `columns[]`). 응답은 `Table` 엔티티: 서버가 `id`(UUID)·`fullyQualifiedName`·`version=0.1`·`updatedAt/updatedBy`·`createdAt/createdBy`·`href`·`deleted=false`·`entityStatus` 를 붙이고, 열에도 `dataTypeDisplay`/`fullyQualifiedName` 을 채운다.
- 같은 이름 `POST` → `409 Entity already exists`. **soft delete 된 이름도 점유 중**이라 409 다.
- 조회: `GET /tables/{id}` 또는 `GET /tables/name/{fqn}`. 기본 응답에 `columns` 는 들어 있지만 `owners`/`tags`/`followers` 같은 **관계 필드는 `fields=owners,tags` 로 요청해야** 온다(없는 필드명은 `400 Invalid field name`). 목록 `GET /tables?databaseSchema={fqn}&limit=1` 도 같다.
- 목록 페이지네이션은 커서: `paging.total`, `paging.after`(base64) 를 다음 요청의 `after=` 로. 마지막 페이지엔 `after` 가 없고 `before` 만 있다.

### PUT vs PATCH 와 버전
| 동작 | 버전 | 비고 |
|---|---|---|
| `PUT /tables` 같은 내용 | 그대로(0.1), `changeDescription` 없음 | 멱등. ingestion 재실행이 버전을 안 올리는 이유 |
| `PUT` 으로 필드 추가/수정(description) | +0.1 (minor) | `changeDescription.fieldsAdded/fieldsUpdated`, `previousVersion` |
| `PUT` 으로 열 삭제 | +1.0 (major) | `fieldsDeleted: [{name: columns, oldValue: …}]`. 하위 호환이 깨지는 변경 |
| `PUT` 에서 description 생략(admin) | +0.1, 설명이 **지워진다** | PUT 은 "전체 교체" |
| `PUT` 에서 description 생략(bot) | 그대로, 설명 **유지** | 서버가 bot 의 PUT 은 비어 있지 않은 설명을 되돌린다 → ingestion 이 사람이 쓴 설명을 안 지운다 |
| `PATCH` (JSON Patch, `Content-Type: application/json-patch+json`) | 바뀐 것만 반영. +0.1 | `[{"op":"add","path":"/columns/0/description","value":"pk"}]` 처럼 열 안쪽도 경로로 |
| 바뀐 게 없는 PATCH | 그대로 | |
| soft delete / restore | +0.1 | `fieldsUpdated: [{name: deleted, oldValue: false, newValue: true}]` |

- **변경 합치기(consolidation)**: 직전 버전을 만든 사용자와 같은 사용자가 이어서 PATCH 하면 버전 번호가 그대로이고 그 버전이 갱신된다. `changeDescription` 은 마지막 호출의 diff 만 담고, 누적은 `changeSummary`(필드별 `changedBy/changedAt/changeSource=Manual`) 에 남으며, 이번 호출만의 diff 는 `incrementalChangeDescription` 에 있다. 다른 사용자(예: bot) 가 끼어들면 새 버전이 된다. `GET /tables/{id}/versions` 에도 합쳐진 버전 하나만 남는다. 합쳐진 `changeDescription.previousVersion` 은 직전 버전이 아니라 현재 번호로 찍힌다.
- 버전 이력 상세는 10장.

### soft delete / restore / hard delete
- `DELETE /tables/{id}` 는 soft: `GET` 404, `GET …?include=deleted` 로 보이고 `deleted=true`. **`include=deleted` 는 "삭제된 것만", 둘 다 보려면 `include=all`**(기본은 `non-deleted`). 목록에서도 빠진다.
- `PUT /tables/restore {"id"}` 로 복구. 자식이 있는 부모는 `recursive=true` 없이는 `400 databaseSchema is not empty`. recursive soft delete 는 자식도 soft delete 하고, 부모를 restore 하면 자식도 같이 돌아온다.
- `DELETE …?hardDelete=true` 는 `include=all` 로도 404. 테스트 정리는 service 를 `recursive=true&hardDelete=true` 로 한 번에 지운다.

### Python SDK 대응
```python
om.create_or_update(CreateTableRequest(name=..., databaseSchema=fqn, columns=[Column(name="id", dataType=DataType.INT)]))  # PUT
om.get_by_name(entity=Table, fqn=..., fields=["owners", "tags"])   # 없으면 None (예외 아님)
om.get_by_id(entity=Table, entity_id=...)
om.list_entities(entity=Table, params={"databaseSchema": fqn}, limit=2)   # EntityList(entities, total, after)
om.list_all_entities(entity=Table, params=..., limit=2)                   # generator, 페이지를 돌며 전부
om.patch(entity=Table, source=orig, destination=modified)                 # 두 모델의 diff 로 JSON Patch 생성
om.delete(entity=Table, entity_id=..., recursive=False, hard_delete=False)
om.get_entity_reference(entity=Table, fqn=...)                            # EntityReference
```
- 요청 모델은 `metadata.generated.schema.api.<영역>.create<Entity>` 아래, 엔티티 모델은 `metadata.generated.schema.entity.<영역>.<entity>` 아래. 연결 설정은 `entity.services.connections.database.postgresConnection.PostgresConnection`.
- 문자열 필드(`name`, `fullyQualifiedName`, `description`, `version`) 는 pydantic RootModel 이라 값은 `.root` 로 꺼낸다. REST 로 보낼 때는 `model_dump(mode="json", exclude_none=True)`.

## 헷갈렸던 점 / 함정
- PUT 은 "있으면 갱신" 이지만 **요청에 없는 필드는 삭제**한다 (admin 기준). 설명/태그를 UI 에서 적어 둔 자산에 스크립트로 PUT 할 때 조심. bot 토큰으로 돌리면 설명은 보호된다.
- `include=deleted` 는 삭제된 것만 돌려준다. "삭제 여부와 무관하게" 는 `include=all`.
- soft delete 된 이름은 점유 중(409). 같은 이름으로 다시 만들려면 restore 하거나 hard delete.
- `fqn.split` 은 따옴표를 벗기지 않는다.

## 오해 → 실제
- **오해**: PATCH 를 할 때마다 버전이 +0.1 씩 오른다.
  **실제**: 직전 변경자와 같은 사용자의 연속 PATCH 는 같은 버전으로 합쳐진다(버전 번호 유지, `changeSummary` 에 누적, `incrementalChangeDescription` 에 이번 diff). bot 이 끼어든 뒤의 admin PATCH 만 새 버전이 됐다 (`test_patch_is_partial_update_and_same_user_changes_consolidate`).
- **오해**: 목록(`GET /tables?...`) 항목에는 `columns` 가 빠져 있어 `fields=columns` 를 줘야 한다.
  **실제**: 목록 항목에도 `columns` 는 들어 있다. 빠지는 것은 `owners`/`tags` 같은 관계 필드다 (`test_list_pagination`).
- **오해**: `fqn.split('a."b.c".d')` 는 `['a', 'b.c', 'd']` 를 준다.
  **실제**: `['a', '"b.c"', 'd']` 로 따옴표가 남는다. `fqn.unquote_name` 으로 벗긴다 (`test_sdk_equivalents`).
- **오해**: `include=deleted` 는 삭제된 것을 "포함" 해서 보여 준다.
  **실제**: 삭제된 것만 보여 준다. 스키마를 restore 한 뒤 테이블을 `include=deleted` 로 조회하면 404 (`test_soft_delete_restore_hard_delete`).

## 대응 테스트
- [tests/test_01_entity_model.py](../tests/test_01_entity_model.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/entity/data/table (Table 스키마), https://docs.open-metadata.org/latest/main-concepts/high-level-design (FQN/엔티티 설계), https://docs.open-metadata.org/latest/sdk/python/entities (SDK 엔티티 CRUD), https://docs.open-metadata.org/latest/sdk/python/api-reference/ometa-api
