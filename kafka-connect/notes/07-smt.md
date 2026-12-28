# 07. SMT: 메시지 변형과 라우팅

**한 줄 요약**: SMT(Single Message Transform) 는 커넥터와 컨버터 사이에서 레코드 하나씩을 바꾸는 체인이다. Debezium 의 `ExtractNewRecordState`(unwrap) 는 엔벨로프를 `after` 로 평평하게 만들고(삭제는 `__deleted` 로 다시 쓰거나 tombstone 으로), `ByLogicalTableRouter`/`RegexRouter` 는 토픽을 바꾸거나 합치고, `Filter`/`ContentBasedRouter` 는 Groovy 식으로 버리거나 분기한다. **체인은 순서대로 적용되므로 unwrap 뒤의 SMT 는 평평한 레코드를 본다**, predicate 로 특정 토픽에만 걸 수 있다.

## 핵심 개념

### 설정 문법
```
transforms=unwrap,route                       # 적용 순서
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.unwrap.<옵션>=...
predicates=isA
predicates.isA.type=org.apache.kafka.connect.transforms.predicates.TopicNameMatches
predicates.isA.pattern=.*\.a$
transforms.unwrap.predicate=isA               # 이 SMT 는 predicate 가 참인 레코드에만
transforms.hdr.negate=true                    # 거짓인 레코드에만
```
SMT 는 소스에선 커넥터 → SMT → 컨버터 → Kafka, 싱크에선 Kafka → 컨버터 → SMT → 커넥터 순이다.

### ExtractNewRecordState (unwrap)
| 옵션 | 효과 |
|---|---|
| (기본) | 값 = `after` 구조체만. 삭제(`d`) 는 **payload 가 null 인 "스키마 있는 tombstone"** 이 되고 원래 tombstone(value null) 은 버려진다 → 삭제당 레코드 1개 |
| `delete.tombstone.handling.mode=rewrite` | 삭제를 `before` 행 + `__deleted: "true"` 로 다시 쓴다(다른 레코드엔 `"false"`), tombstone 없음 → 삭제도 "행" 으로 다루는 싱크에 적합 |
| `=drop` / `=tombstone` / `=rewrite-with-tombstone` | 삭제 자체를 버림 / 기본 / rewrite + tombstone 유지 |
| `add.fields=op,source.ts_ms:src_ts,table` | `__op`, `__src_ts`(별칭), `__table` 필드를 값에 추가 (`add.fields.prefix` 기본 `__`) |
| `add.headers=op,source.lsn` | 같은 것을 Kafka 헤더 `__op`, `__source_lsn` 으로 |
| `route.by.field=<필드>` | 그 필드 값으로 토픽 이름을 정한다 |
`u` 레코드는 `after` 만 남으므로 "무엇이 바뀌었나" 는 사라진다 (`ExtractChangedRecordState` 가 바뀐 열 이름을 헤더로 남겨 준다).

### 라우팅
- `io.debezium.transforms.ByLogicalTableRouter`: `topic.regex` 에 맞는 여러 토픽(샤드/파티션 테이블 `a`, `b`) 을 `topic.replacement` 하나로 합친다. 두 테이블의 `id=1` 이 섞이므로 `key.enforce.uniqueness=true`(기본) 가 키에 `__dbz__physicalTableIdentifier`(원래 토픽 이름) 를 더한다. 어느 테이블 행인지는 `source.table` 로도 안다. 원래 이름의 토픽은 생기지 않는다.
- `org.apache.kafka.connect.transforms.RegexRouter`: 정규식 캡처로 이름 바꾸기. `([^.]+)\.([^.]+)\.([^.]+)` → `cdc.<schema>.$3` 처럼 prefix 를 떼거나 바꾼다. 토픽 이름만 바꾸므로 키는 그대로.
- `io.debezium.transforms.ContentBasedRouter`(`language=jsr223.groovy`, `topic.expression`): 값에 따라 토픽을 정한다. 식이 `null` 을 돌려주면 원래 토픽.

### Filter (Groovy)
`io.debezium.transforms.Filter` + `language=jsr223.groovy` + `condition=value.op != 'd' && value.after.amount >= 20`. 변수 `value`/`key`/`topic`/`header` 를 쓴다. 스크립트 엔진은 이미지에 없어 **Groovy jar 3개(`groovy`, `groovy-json`, `groovy-jsr223`) 를 Dockerfile 로 `external_libs/debezium-scripting` 에 넣고 `ENABLE_DEBEZIUM_SCRIPTING=true`** 로 켰다 (00장). **tombstone 은 `value` 가 null 이라 조건을 평가할 수 없다**: `null.handling.mode` 기본 `keep` 은 통과시키므로 삭제를 거르려면 `drop` 을 준다 (`evaluate` 는 식에 맡김).

### predicate 와 순서
- `TopicNameMatches`/`HasHeaderKey`/`RecordIsTombstone`(Kafka 내장), `io.debezium.transforms.predicates.FieldValueMatches`. `negate=true` 로 반대 집합. 한 커넥터가 여러 테이블을 낼 때 테이블별로 다른 SMT 를 거는 방법.
- `transforms=unwrap,pick` 에서 `ExtractField$Value(field=v)` 는 평평해진 레코드의 `v` 를 꺼내 **값 전체가 문자열 `"a-one"`** 이 된다. 순서를 `pick,unwrap` 으로 바꾸면 엔벨로프에 `v` 가 없어 태스크가 `Unknown field: v` 로 FAILED — SMT 오류는 레코드 하나가 아니라 태스크를 세운다 (11장 `errors.tolerance`).

## 헷갈렸던 점 / 함정
- unwrap 기본 모드의 삭제 결과는 "value null" 이 아니라 `{"schema": {...}, "payload": null}` 이다 (JSON+스키마 컨버터 기준). 소비자가 `value is None` 으로 tombstone 을 판정하면 놓친다 → payload null 도 삭제로 처리.
- `add.fields` 의 메타 필드는 값 구조체에 들어가 싱크 테이블의 열이 된다 (`__op`, `__deleted`). JDBC sink 에 그대로 보내면 열이 생긴다.
- Groovy 식에서 `value.after.amount` 는 `after` 가 null 인 삭제 이벤트에서 NPE 가 난다 → `value.op != 'd' &&` 를 앞에 둬 단락 평가시킨다.

## 오해 → 실제
- **오해**: unwrap 기본 모드는 `d` 레코드를 버리고 원래 tombstone(value null) 하나만 남긴다.
  **실제**: 반대다. `d` 가 payload null 인 스키마 있는 레코드가 되고, 원래 tombstone 이 버려진다 (`test_unwrap_default_drops_tombstones_but_keeps_delete_as_null`).
- **오해**: Filter 는 tombstone 을 자동으로 버린다. **실제**: `null.handling.mode=keep` 기본이라 통과시킨다 → `drop` 필요 (`test_groovy_filter_and_content_based_router`).
- 나머지(rewrite 의 `__deleted`·메타 필드/헤더, ByLogicalTableRouter 키 보강·source.table, RegexRouter, ContentBasedRouter null → 원래 토픽, predicate/negate, 체인 순서와 `Unknown field`) 는 예측대로.

## 대응 테스트
- [tests/test_07_smt.py](../tests/test_07_smt.py)

## 참고
- Kafka Connect 내장 SMT/predicates: https://kafka.apache.org/documentation/#connect_transforms , https://kafka.apache.org/documentation/#connect_predicates
- Debezium SMT 목록: https://debezium.io/documentation/reference/3.8/transformations/index.html — ExtractNewRecordState: https://debezium.io/documentation/reference/3.8/transformations/event-flattening.html , ByLogicalTableRouter: https://debezium.io/documentation/reference/3.8/transformations/topic-routing.html , Filter: https://debezium.io/documentation/reference/3.8/transformations/filtering.html , ContentBasedRouter: https://debezium.io/documentation/reference/3.8/transformations/content-based-routing.html , ExtractChangedRecordState: https://debezium.io/documentation/reference/3.8/transformations/extract-changed-record-state.html
- 스크립팅 엔진 설치(Groovy/GraalVM JS): https://debezium.io/documentation/reference/3.8/transformations/filtering.html#set-up-filter
