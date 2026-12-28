# 07. Alertmanager: 라우팅, 그룹핑, 억제, 침묵

한 줄 요약: Prometheus 는 알림을 **만들기만** 하고(`for` 가 지나면 매 평가마다 재전송), Alertmanager 가 **중복 제거 → 라우팅 트리 → 그룹핑(`group_by`) → 타이밍(`group_wait`/`group_interval`/`repeat_interval`) → 억제/침묵 → receiver 전송** 을 맡는다. 알림의 수명은 `endsAt`(없으면 `now + resolve_timeout`) 로 정해지므로 **계속 받아야 살아 있고**, 안 오면 저절로 해소된다.

## 핵심 개념

### 알림 넣기와 보기 (API v2)
- `POST /api/v2/alerts` 에 `[{"labels": {...}, "annotations": {...}, "startsAt"?, "endsAt"?, "generatorURL"?}]`. `endsAt` 을 빼면 Alertmanager 가 `now + resolve_timeout`(여기선 1m) 으로 채운다 → 1분 안에 같은 레이블로 다시 보내지 않으면 해소. `endsAt` 을 과거로 보내면 즉시 해소.
- `GET /api/v2/alerts?filter=alertname="X"` 는 기본적으로 활성 알림만. 각 알림에 `status: {state: active|suppressed, silencedBy: [], inhibitedBy: [], mutedBy: []}`, `receivers: [{name}]`(라우팅 결과), `fingerprint`(레이블 해시 16 hex).
- Prometheus 가 보낸 알림엔 **external_labels**(`cluster=learn, replica=main`) 와 `generatorURL`(`/graph?g0.expr=…`) 이 붙는다. Prometheus 쪽 메트릭: `prometheus_notifications_alertmanagers_discovered`, `prometheus_notifications_sent_total`, `prometheus_notifications_errors_total`.

### 라우팅 트리
```yaml
route:
  receiver: default              # 루트. 아무 자식도 안 맞으면 여기
  group_by: [alertname, job]
  routes:
    - matchers: ['team="db"']
      receiver: db-team
      continue: true             # 맞아도 형제 라우트를 계속 본다
    - matchers: ['severity="critical"']
      receiver: critical
    - matchers: ['severity="info"']
      receiver: blackhole        # *_configs 가 없는 receiver = 버린다
```
- 깊이 우선, 형제는 위에서부터 **첫 매치에서 멈춤**(`continue: true` 인 라우트만 예외). 자식이 안 맞으면 부모 receiver.
- 실험: `team=db,severity=critical` → db-team **과** critical 둘 다(`continue`), `team=db,severity=warning` → db-team 만, `severity=info` → blackhole(통지 없음), 아무것도 안 맞음 → default. `amtool config routes test --config.file=am.yml team=db severity=critical` 가 `db-team,critical` 을 출력하고 `amtool check-config` 가 문법을 본다.
- 자식 라우트는 `group_by`/`group_wait` 등을 **상속하고 덮어쓸 수 있다**.

### 그룹핑과 타이밍 (이 레포: 2s / 5s / 1m)
| 설정 | 기본 | 의미 | 실험 |
|---|---|---|---|
| `group_wait` | 30s | 새 그룹의 첫 통지를 보내기 전 모으는 시간 | POST → webhook 까지 ≈ 2초, 같은 alertname+job 3개가 한 통지(`alerts[]` 3개) |
| `group_interval` | 5m | 그룹에 **변화**(새 알림/해소) 가 생겼을 때 다음 통지까지 | 4번째 알림 합류 → ≈5초 뒤 **그룹 전체 4개** 가 다시 온다 (새 것만이 아니다) |
| `repeat_interval` | 4h | 변화가 없어도 다시 보내는 주기 (group_interval 의 배수로 올림) | ≈60초 뒤 같은 내용 재전송 |
- `group_by: [alertname, job]` → `groupLabels` 가 그 둘, `commonLabels` 는 그룹 안 모든 알림이 공유하는 레이블(instance 가 다르면 빠진다). `groupKey` 는 `{}:{alertname="X", job="api"}`.
- 해소 통지(`status: resolved`, `send_resolved: true`) 도 다음 `group_interval` 틱에 간다.

### webhook payload (version 4)
```json
{"version": "4", "status": "firing|resolved", "receiver": "default", "groupKey": "...",
 "groupLabels": {...}, "commonLabels": {...}, "commonAnnotations": {...}, "externalURL": "http://alertmanager:9093",
 "truncatedAlerts": 0,
 "alerts": [{"status": "firing", "labels": {...}, "annotations": {...}, "startsAt": "...", "endsAt": "0001-01-01T00:00:00Z", "generatorURL": "...", "fingerprint": "..."}]}
```
- firing 알림의 `endsAt` 은 payload 에선 **0 값** 이고, resolved 에선 실제 해소 시각.

### 억제(inhibit) 와 침묵(silence)
- `inhibit_rules: source_matchers: severity=critical, target_matchers: severity=warning, equal: [alertname, instance]` → 같은 alertname+instance 의 critical 이 활성이면 warning 은 `state: suppressed, inhibitedBy: [critical 의 fingerprint]` 가 되고 **통지되지 않는다**. instance 가 다르면 억제 안 됨. 라우팅은 그대로 되므로 `receivers` 엔 보인다.
- silence: `POST /api/v2/silences {matchers: [{name, value, isRegex, isEqual}], startsAt, endsAt, createdBy, comment}` → `silenceID`. 맞는 알림은 `suppressed, silencedBy: [id]`. `DELETE /api/v2/silence/{id}` 는 **만료**(`state: expired`, 기록은 남음) 시키고 알림은 다시 active 가 되어 통지가 나간다. 정규식 matcher 는 전체 일치.
- `mutedBy` 는 time interval(`mute_time_intervals`/`active_time_intervals`) 로 조용히 할 때.

## 헷갈렸던 점 / 함정
- 알림 지연의 합: Prometheus `for` + 평가 간격 + Alertmanager `group_wait`(기본 30s). "조건이 참인데 왜 안 와?" 의 첫 용의자.
- `group_interval` 뒤 통지엔 그룹의 **모든** 알림이 들어 있다. webhook 수신 쪽은 멱등하게 처리해야 한다(`fingerprint` 로).
- 스크립트로 넣은 알림은 `resolve_timeout` 안에 다시 넣지 않으면 조용히 해소된다. Prometheus 는 매 평가마다 재전송하므로 이 문제가 없다.
- `continue` 가 없으면 형제 중 첫 매치만. 여러 팀에 같이 보내려면 `continue: true` 또는 receiver 하나에 `*_configs` 여러 개.
- 억제는 "통지만 막는다". API/UI 에선 여전히 보이고 라우팅도 된다.

## 오해 → 실제
- 이 장은 실행 전 예측(group_wait 2초, continue 로 두 receiver, 억제의 `inhibitedBy`, 침묵의 `silencedBy`/만료 후 재통지, 해소 통지는 group_interval 틱, `endsAt = now + resolve_timeout`) 이 모두 맞았다. 테스트 하네스 쪽 실수 하나: 수신기 `wait()` 의 조건을 "개별 요청" 이 아니라 "누적 목록" 으로 쓰면 모든 요청이 반환된다 (`wait_hooks` 헬퍼로 고침).

## 대응 테스트
- [tests/test_07_alertmanager.py](../tests/test_07_alertmanager.py)

## 참고
- Alertmanager 개요: https://prometheus.io/docs/alerting/latest/alertmanager/
- 설정(route/receiver/inhibit_rules/time_intervals): https://prometheus.io/docs/alerting/latest/configuration/
- 통지 템플릿/webhook payload: https://prometheus.io/docs/alerting/latest/configuration/#webhook_config , https://prometheus.io/docs/alerting/latest/notifications/
- API v2 (OpenAPI): https://github.com/prometheus/alertmanager/blob/main/api/v2/openapi.yaml
- amtool: https://github.com/prometheus/alertmanager#amtool
- Prometheus 의 alerting 설정: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#alertmanager_config
