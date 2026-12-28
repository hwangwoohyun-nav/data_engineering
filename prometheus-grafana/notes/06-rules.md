# 06. 레코딩 규칙과 알림 규칙

한 줄 요약: 규칙은 **그룹 단위로 `interval` 마다 순서대로** 평가된다. 레코딩 규칙은 결과를 새 이름의 시계열로 쓰고, 알림 규칙은 조건이 참인 시계열마다 알림을 만들어 **inactive → pending(`for` 동안) → firing** 으로 옮기며 `ALERTS`/`ALERTS_FOR_STATE` 시계열로도 노출한다. `for` 는 "최소 그만큼" 이고 실제 전환은 **다음 평가 틱** 에 일어난다. 검증은 `promtool check rules`(문법) 와 `promtool test rules`(의미, `alert_rule_test`).

## 핵심 개념

### 그룹과 평가
- `rule_files` 의 각 파일은 `groups:` 목록. 그룹마다 `interval`(기본 `global.evaluation_interval`), `limit`(규칙 하나가 만들 수 있는 시계열/알림 수), 3.x `query_offset`(평가 시각을 뒤로 밀어 늦게 도착하는 데이터를 기다린다 — 샘플 타임스탬프가 "평가 시각 − offset" 이 된다).
- **같은 그룹 안에서는 순서대로** 평가되므로 뒤 규칙이 앞 규칙의 방금 쓴 결과를 본다 (`learn_06:double = learn_06:base * 2` 가 첫 평가에 10, 두 샘플의 타임스탬프 동일). 다른 그룹은 병렬이라 전 주기 결과를 본다.
- `limit` 을 넘으면 그 규칙은 `health: err`, `lastError: exceeded limit of 2 with 11 series` 이고 **아무것도 쓰지 않는다**.
- 규칙이 빠지면(`remove`/reload) 그 시계열엔 staleness 마커가 찍혀 바로 사라진다.

### 레코딩 규칙
- `record: job:up:sum` / `expr: sum by (job) (up)`. 이름 관례 `level:metric:operations`. 결과는 `{__name__="job:up:sum", job="…"}` — 집계 후 남은 레이블만.
- `/api/v1/rules` 에 `type: recording`, `query`, `health`, `lastEvaluation`, `evaluationTime`.
- 3.x 는 UTF-8 이름을 허용하므로 `record: "bad name"` 도 `promtool check rules` 를 **통과한다** (01장). 관례는 사람이 지킨다.

### 알림 규칙과 상태 전이
```yaml
- alert: LearnErrors
  expr: learn_06_errors > 3
  for: 5s                 # 이 시간 동안 계속 참이어야 firing
  keep_firing_for: 8s     # 거짓이 된 뒤에도 이 시간 '미만' 동안 firing 유지 (flapping 방지)
  labels: {severity: page, team: "{{ $labels.job }}-team"}      # 레이블에도 템플릿 가능
  annotations:
    summary: "{{ $labels.instance }} errors={{ $value | humanize }}"
```
- 조건이 참이 된 첫 평가에 **pending**(`activeAt` 기록), `for` 가 지난 뒤 **처음 오는 평가 틱** 에 firing. interval 4s/`for: 10s` 면 0s 에 참 → 8s pending → 11s 에도 pending → **12s** firing. `for` 가 없으면 첫 평가에 바로 firing. 조건이 거짓이 되면 즉시 inactive (`keep_firing_for` 가 있으면 그만큼 유지: 20s 에 거짓 → 24s 유지, 28s 해소).
- `activeAt` 은 pending→firing 에도 유지된다. 알림의 identity 는 **레이블 집합** (`alertname` + 시계열 레이블 + 규칙 레이블. 규칙 레이블이 시계열 레이블을 덮는다).
- 메트릭으로도 보인다: `ALERTS{alertname, alertstate="pending"|"firing", …} 1`, `ALERTS_FOR_STATE{alertname, …} = 조건이 처음 참이 된 unix 초` (재시작 뒤 `for` 상태 복원용). 해소되면 둘 다 staleness 로 사라진다.
- `/api/v1/rules` 의 알림 규칙: `state`(inactive/pending/firing, 가장 센 것), `duration`(for), `keepFiringFor`, `alerts[]`(`state`, `activeAt`, `value`, 렌더된 `labels/annotations`). `/api/v1/alerts` 는 pending/firing 만.

### 템플릿
- Go 템플릿. `$labels.x`, `$value`(float), `$externalLabels.cluster`, `$externalURL`. 함수: `humanize`(1500 → `1.5k`), `humanizeDuration`(90 → `1m 30s`), `humanizePercentage`(**`%g` 포맷**: 1500 → `1.5e+05%`, 0.123 → `12.3%`), `humanize1024`, `printf "%.2f"`, `query`, `reReplaceAll`. 렌더 결과는 Alertmanager 로 가고 `/api/v1/rules` 에서도 볼 수 있다.

### reload 와 상태
- reload 때 **그룹 이름 + 규칙 이름(+레이블)** 이 같으면 알림 상태(`activeAt`, firing) 가 새 그룹으로 복사된다. **표현식을 바꿔도** 같은 이름이면 이어진다. 그룹 이름이 바뀌면 새 그룹이라 pending 부터.
- 잘못된 규칙 파일은 reload 가 500 으로 실패하고 기존 규칙이 계속 돈다 (00장).

### promtool
- `promtool check rules f.yml`: YAML/기간/식 문법. 오류는 **단계별로 하나씩** 나온다 — 기간 오류(`unknown unit "x" in duration "10x"`) 는 YAML 디코딩 단계라 그것만 보이고, 고치면 그 다음 식 파싱 오류(`parse error: unclosed left parenthesis`) 가 보인다. 내역은 stderr.
- `promtool test rules`: `rule_files` 를 불러 `input_series` 위에서 `alert_rule_test`(`eval_time`, `alertname`, `exp_alerts`: **firing 만**, `exp_labels`/`exp_annotations`) 로 타이밍을 결정적으로 확인한다 (위 12s/28s 표가 이걸로 검증됐다).

## 헷갈렸던 점 / 함정
- `for: 5s` 가 "5초 뒤" 를 보장하지 않는다. 평가 간격이 1분이면 최대 1분이 더 걸린다. 알림 지연 = `for` + 최대 1 평가 간격 + Alertmanager `group_wait`(07장).
- `keep_firing_for` 는 "그 시간 동안" 이 아니라 "그 시간 미만 동안". 경계 틱에서는 이미 해소돼 있다.
- 표현식을 고쳐 알림을 "리셋" 하려고 reload 해도 이름이 같으면 상태가 이어진다. 끊고 싶으면 이름(또는 그룹 이름) 을 바꾼다.
- `limit` 초과는 부분 결과가 아니라 전체 누락 + 규칙 오류다. 카디널리티 큰 레코딩 규칙의 보호장치.
- Grafana 의 알림 규칙(13장) 은 이 모델과 비슷하지만 pending 기간/상태 이름이 조금 다르다.

## 오해 → 실제
- **오해**: `keep_firing_for: 8s` 면 거짓이 된 20s 부터 28s 틱까지 firing 이다.
  **실제**: 24s 는 firing, 28s 엔 해소 (`test_for_duration_is_rounded_up_to_evaluation_tick`).
- **오해**: 표현식을 바꾸면 다른 규칙이라 pending 부터 다시 시작한다.
  **실제**: 같은 그룹·같은 이름이면 `activeAt` 이 그대로 이어졌다. 그룹 이름을 바꿔야 새로 시작 (`test_reload_keeps_alert_state_for_unchanged_rules`).
- **오해**: `humanizePercentage` 는 `150000%` 처럼 찍는다.
  **실제**: `1.5e+05%` (`test_alert_lifecycle_pending_firing_resolved`).
- **오해**: `promtool check rules` 는 파일의 모든 오류(식·이름·기간) 를 한 번에 보여준다.
  **실제**: 기간 오류가 YAML 단계에서 먼저 나고, 규칙 하나에 오류 하나씩. 공백이 든 이름은 3.x 에선 오류가 아니다 (`test_promtool_check_rules`).

## 대응 테스트
- [tests/test_06_rules.py](../tests/test_06_rules.py)

## 참고
- 레코딩 규칙: https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/
- 알림 규칙: https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/
- 템플릿 함수: https://prometheus.io/docs/prometheus/latest/configuration/template_reference/
- 단위 테스트: https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/
- Rules API: https://prometheus.io/docs/prometheus/latest/querying/api/#rules
- 이름 관례: https://prometheus.io/docs/practices/rules/
