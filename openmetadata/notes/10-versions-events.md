# 10. 버전·변경 이벤트·대화·태스크·공지

**한 줄 요약**: 모든 엔티티는 변경마다 **버전**(`0.1` 단위 minor, 하위 호환이 깨지는 열 삭제/타입 변경은 `1.0` major) 과 `changeDescription`(fieldsAdded/Updated/Deleted + previousVersion) 을 남기고 `/{entity}/{id}/versions[/{version}]` 로 과거를 통째로 볼 수 있다. 같은 변경은 **ChangeEvent** 로 `/events` 에 쌓여 11장의 알림/webhook 의 원천이 된다. 사람 사이의 협업은 **Conversation**(엔티티에 붙는 대화 + 답글/반응) 과 **Task**(설명/태그/소유자 변경 "요청" → 담당자가 `resolve` 하면 서버가 엔티티를 고친다) 와 **Announcement**(기간이 있는 공지) 로 한다.

## 핵심 개념

### 버전
- `GET /tables/{id}/versions` → `{entityType, versions: [JSON 문자열 …]}`(각 항목을 `json.loads` 해야 한다), `GET /tables/{id}/versions/0.1` 로 그 시점 엔티티(없는 버전 404).
- 증가 규칙: 설명/태그/소유자 등 = **+0.1**, 열 삭제·열 타입 변경 = **+1.0**(`0.3 → 1.3 → 2.3`). 같은 사용자의 연속 변경은 한 버전으로 합쳐진다(01장). `PUT` 은 보낸 필드만 남기므로 열만 보내면 description/tags 가 `fieldsDeleted` 에 들어간다.

### 변경 이벤트
- `GET /events?entityCreated=table&entityUpdated=table,user&entityDeleted=…&timestamp=<ms>` (eventType 별 파라미터에 엔티티 타입 목록). 응답 `{eventType, entityType, entityId, entityFullyQualifiedName, previousVersion, currentVersion, userName, timestamp, changeDescription, entity(JSON 문자열)}`.
- 합쳐진 변경(0.3 → 0.3) 도 이벤트는 따로 온다. 생성 이벤트는 `previousVersion == currentVersion == 0.1`. 대화/태스크 생성은 `/events` 의 엔티티 타입이 아니다(`conversation` 400; `task` 는 된다).

### 대화
- `POST /conversations {message, about: "<#E::table::fqn>"}` → `{entityRef, createdBy, resolved, replyCount}`. 답글 `POST /conversations/{id}/replies {message}`, 반응 `PUT /conversations/{id}/reaction/thumbsUp`, 해결 `PATCH /resolved`. 목록 `GET /conversations?entityLink=&resolved=`.

### 태스크 (요청 → 승인)
- `POST /tasks {category: MetadataUpdate, type: DescriptionUpdate|TagUpdate|OwnershipUpdate|TierUpdate|…, about: entityLink, assignees: ["사용자/팀 이름"], payload: {suggestion}}` → `taskId: TASK-00001`, `status: Open`, `payload.fieldPath` 가 자동으로 채워진다. `assignees` 는 **이름 문자열** 목록(EntityReference 객체는 400, `user:x` 같은 접두사는 팀으로 찾다 404). 담당자를 비우면 `useEntityOwnerFallback` 으로 엔티티 소유자(팀이면 팀원) 에게 간다.
- 조회: `/tasks/assigned`, `/tasks/created`, `/tasks?status=Open|Approved|Rejected|Cancelled`, `/tasks/count?assignee=`.
- 처리: 담당자가 `POST /tasks/{id}/resolve {resolutionType: Approved|Rejected, newValue, comment}` → **Approved 면 서버가 `newValue` 로 엔티티를 바꾼다**(설명은 문자열, 태그는 TagLabel 목록 JSON 문자열; `payload.suggestion` 은 참고용이라 `newValue` 를 안 주면 아무것도 안 바뀐다). 변경 주체(`updatedBy`) 는 담당자. `POST /tasks/{id}/close?comment=` 는 `Cancelled`. 끝난 태스크를 다시 resolve 하면 400 `already in status`. 댓글 `POST /tasks/{id}/comments`(resolve 의 comment 도 댓글로 센다).
- 권한: 요청자는 자기 태스크를 못 닫는다 — `403 … denied by role DataConsumer, policy TaskAuthorPolicy, rule TaskAuthorPolicy-FilerCannotResolveOwnTask`. 9장의 인시던트 태스크(`TestCaseResolution`) 도 같은 엔티티다.

### 공지
- `POST /announcements {description, entityLink, type: Critical|Notice|Warning|Deprecation, startTime, endTime(ms)}` → 이름 `announcement-<uuid>`. `GET /announcements?entityLink=&active=true` 는 기간 안의 것만. 끝이 시작보다 앞서도 서버는 거부하지 않는다.

## 헷갈렸던 점 / 함정
- 2.x 는 1.x 의 `/feed`(Thread 가 Conversation/Task/Announcement 를 겸함) 를 `/conversations`, `/tasks`, `/announcements` 로 나눴다. 옛 문서의 `POST /feed {type: Task, task: {...}}` 는 404.
- `/events` 의 `entity` 와 `/versions` 의 각 항목은 **JSON 문자열**이다.
- 태스크 `close` 의 comment 는 query 파라미터, `resolve` 의 comment 는 본문.

## 오해 → 실제
- **오해**: `/events?entityTypes=table&eventType=entityUpdated` 처럼 필터한다.
  **실제**: `?entityUpdated=table` 처럼 eventType 이 파라미터 이름이다 (`test_change_events`).
- **오해**: 태스크 `assignees` 는 `[{"id","type":"user"}]`.
  **실제**: 이름 문자열 목록. 객체는 400 (`test_tasks_request_and_resolve`).
- **오해**: resolve 하면 `payload.suggestion` 이 적용된다.
  **실제**: `newValue` 가 적용된다. 안 주면 Approved 만 되고 엔티티는 그대로 (`test_tasks_request_and_resolve`).
- **오해**: 생성 이벤트는 `previousVersion: null`.
  **실제**: `0.1 → 0.1` (`test_change_events`).
- **오해**: 공지의 `endTime < startTime` 은 400.
  **실제**: 그대로 저장된다 (`test_announcements`).

## 대응 테스트
- [tests/test_10_versions_events.py](../tests/test_10_versions_events.py)

## 참고
- 공식 문서: https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/type/changeEvent , https://docs.open-metadata.org/latest/main-concepts/metadata-standard/schemas/entity/feed/thread , https://docs.open-metadata.org/latest/how-to-guides/guide-for-data-users/tasks , https://docs.open-metadata.org/latest/how-to-guides/guide-for-data-users/announcements
