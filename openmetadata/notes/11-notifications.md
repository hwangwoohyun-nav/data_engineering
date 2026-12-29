# 11. 알림: 이벤트 구독, webhook, 관찰성 알림

**한 줄 요약**: 10장의 ChangeEvent 스트림을 **EventSubscription** 이 폴링(`pollInterval` 초)해서 필터(`input.filters`, 엔티티 FQN/소유자/도메인/이벤트 종류…) 에 걸린 이벤트를 목적지(`destinations`: Webhook/Slack/Teams/Email/내부 사용자·팀) 로 보낸다. `alertType: Notification` 은 메타데이터 변경 알림, `Observability` 는 데이터 품질/적재/파이프라인 실패 같은 "운영 신호" 전용이고 `actions`(예: 테스트 결과가 Failed 일 때만) 로 한 번 더 거른다. Webhook 은 ChangeEvent **하나를 JSON 본문**으로 POST 하고 `authType: bearer` 의 secretKey 로 **HMAC-SHA256 서명**(`X-OM-Signature: sha256=<base64>`) 을 붙인다. 전송 성공/실패/재시도 상태와 실패 이벤트는 구독별 REST 로 본다.

## 핵심 개념

### 구독 만들기
```json
POST /events/subscriptions
{"name": "...", "alertType": "Notification", "resources": ["table"], "enabled": true,
 "pollInterval": 1, "batchSize": 10, "retries": 1,
 "input": {"filters": [{"name": "filterByFqn", "effect": "include",
                        "arguments": [{"name": "fqnList", "input": ["svc.db.schema.orders"]}]}],
           "actions": []},
 "destinations": [{"category": "External", "type": "Webhook",
                   "config": {"endpoint": "http://198.51.100.1:19580/om",
                              "authType": {"type": "bearer", "secretKey": "..."},
                              "headers": {"X-Learn": "1"}}}]}
```
- 서버가 `input.filters` 를 `filteringRules.rules[].condition` 식(`matchAnyEntityFqn({'…'})`) 으로 번역해 저장한다. 어떤 필터/액션이 있는지는 `GET /events/subscriptions/{Notification|Observability}/resources` 가 리소스별 `supportedFilters`/`supportedActions`(이름 + 조건식 템플릿) 로 알려 준다.
  - Notification: `all`, `table`, `topic`, `glossaryTerm`, `user`, `task`, `conversation`, `announcement` … 테이블 필터는 `filterByOwnerName/Fqn/EventType/UpdaterName/Domain/GeneralMetadataEvents/UpdaterIsBot`.
  - Observability 리소스: `container, dataContract, ingestionPipeline, pipeline, table, testCase, testSuite, topic`. `testCase` 액션 `GetTestCaseStatusUpdates(matchTestResult({'Failed'}))`, `GetTestCaseStatusUpdatesUnderSuite`.
- 응답/조회에서 `endpoint`, `secretKey`, `headers` 값은 `*********` 로 마스킹된다 (`MASK_PASSWORDS_API` 와 무관).
- 목적지 인증 `authType`: `{"type": "none"}` | `{"type": "bearer", "secretKey"}`(HMAC 서명) | `{"type": "oauth2", tokenUrl, clientId, clientSecret, scope}`. 1.x 의 `config.secretKey` 는 `Unrecognized field` 400.
- 내장 구독: `ActivityFeedAlert`(ActivityFeed, 생성/삭제 이벤트를 피드로) 와 `WorkflowEventConsumer`(pollInterval 1).

### SSRF 보호: 사설망 목적지 거부
- webhook URL 이 loopback/RFC1918(10/8, 172.16/12, 192.168/16)/link-local 로 해석되면 `400 Invalid webhook endpoint URL: URL targeting private/internal network not allowed` (`OutboundUrlPolicy`, 끄는 설정 없음). 호스트명(`host.docker.internal`) 은 저장은 되지만 전송 때 다시 검사된다.
- 로컬 실습은 compose 네트워크를 **`198.51.100.0/24`(TEST-NET-2)** 로 두고 호스트 수신기를 게이트웨이 `198.51.100.1` 에 바인딩한다 (`conftest.Receiver`, `HOST_BIND`). 컨테이너 입장에서 공인 주소라 통과한다.

### 전송 본문과 서명
- 본문은 ChangeEvent **하나**(목록 아님): `{id, eventType, entityType, entityId, entityFullyQualifiedName, previousVersion, currentVersion, userName, timestamp, changeDescription, entity(JSON 문자열)}`. 헤더 `Content-Type: application/json`, `X-Auth-Params-Email: <구독 만든 사용자>`, 설정한 `headers`, `User-Agent: Jersey/…`.
- 서명: `X-OM-Signature: sha256=` + base64(HMAC-SHA256(secretKey, 본문 바이트)). hex 가 아니라 **base64** 다.
- 한 이벤트는 필터에 걸린 구독마다 한 번만 간다 (같은 테이블의 다른 변경이 합쳐져도 이벤트는 따로).

### 상태·실패·재시도
| API | 내용 |
|---|---|
| `GET /events/subscriptions/{id}/status/{destinationId}` | `active`(lastSuccessfulAt) / `awaitingRetry`(lastFailedAt, lastFailedStatusCode, lastFailedReason, nextAttempt) / `disabled` |
| `/events/subscriptions/id/{id}/diagnosticInfo` | `latestOffset/currentOffset/startingOffset`, `hasProcessedAllEvents`, successful/failed/unprocessed 개수 |
| `/events/subscriptions/id/{id}/eventsRecord` | total/pending/successful/failed 개수 |
| `/events/subscriptions/id/{id}/listSuccessfullySentChangeEvents` | 보낸 ChangeEvent 목록 |
| `/events/subscriptions/id/{id}/failedEvents` | `{failingSubscriptionId(=destination id), changeEvent, reason}` |
| `/events/subscriptions/name/{name}/syncOffset` | offset 을 최신으로 |
| `POST /events/subscriptions/testDestination {destinations:[…]}` | 목적지에 테스트 메시지 전송, `statusDetails {status, statusCode}` 반환 (`alertType` 을 넣으면 400) |
- 수신기가 5xx 면 `retries` 만큼 시도 뒤 `awaitingRetry` + failedEvents 에 기록. 수신기가 살아나면 **실패한 이벤트를 다시 보내지 않고** 다음 이벤트부터 `active` 로 돌아온다.
- `PATCH /enabled=false` → 폴링 중단, 상태 `disabled`. 삭제는 `DELETE /events/subscriptions/{id}`.

### Observability 예
테스트 케이스 실패만 받기: `resources: ["testCase"]`, filter `filterByTableNameTestCaseBelongsTo(tableNameList)`, action `GetTestCaseStatusUpdates(testResultList: ["Failed"])`. 결과를 POST 하면 `entityType: testCase` 의 `entityUpdated` 이벤트가 오고 `changeDescription.fieldsUpdated[0]` 이 `testCaseResult`(testCaseStatus, incidentId 포함). Success 결과는 action 이 걸러서 안 온다.

## 헷갈렸던 점 / 함정
- 구독을 만든 직후 바로 이벤트를 내면 아직 offset 이 안 잡혀 놓칠 수 있다 → 테스트는 2초 쉬고 변경한다.
- 서버의 webhook 전송은 timeout 10s/readTimeout 12s(destination 기본값). `pollInterval` 은 초.
- Receiver 는 모듈 픽스처로 포트 하나를 쓰고 `status` 를 바꿔 실패를 흉내 낸다. 실패 상태의 구독은 "다음 이벤트" 로만 복구를 확인할 수 있다.

## 오해 → 실제
- **오해**: webhook 시크릿은 `config.secretKey` 로 준다 (1.x 문서).
  **실제**: `config.authType: {type: bearer, secretKey}`. 옛 필드는 400 (`test_private_endpoints_are_rejected`).
- **오해**: docker 게이트웨이(`172.24.0.1`) 로 보내면 된다.
  **실제**: 사설망 주소는 400 으로 거부된다 → TEST-NET 서브넷 우회 (`test_private_endpoints_are_rejected`).
- **오해**: 본문은 ChangeEvent **목록**(batch) 이다.
  **실제**: 이벤트 하나씩 POST 한다 (`test_subscription_shape_and_delivery`).
- **오해**: 서명은 hex digest.
  **실제**: base64 (`test_subscription_shape_and_delivery`).
- **오해**: 수신기가 복구되면 실패한 이벤트가 재전송된다.
  **실제**: 재전송 없이 새 이벤트부터 간다. 실패분은 `failedEvents` 로 본다 (`test_failure_and_recovery`).
- **오해**: `testDestination` 에 `alertType` 을 같이 준다.
  **실제**: `{destinations: [...]}` 만, 그 외 필드는 400 (`test_test_destination_and_disable`).

## 대응 테스트
- [tests/test_11_notifications.py](../tests/test_11_notifications.py)

## 참고
- https://docs.open-metadata.org/latest/how-to-guides/admin-guide/alerts
- https://docs.open-metadata.org/latest/how-to-guides/data-quality-observability/observability
- https://docs.open-metadata.org/swagger.html (Events: `/v1/events/subscriptions`)
