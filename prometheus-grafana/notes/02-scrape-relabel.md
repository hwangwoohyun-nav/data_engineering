# 02. 스크레이프, 서비스 디스커버리, relabel

한 줄 요약: 스크레이프 대상은 **SD(static/file_sd/kubernetes_sd…) 가 내놓은 `__` 레이블 뭉치** 이고, `relabel_configs` 가 그것을 **최종 타깃 레이블(instance/job/…) 과 스크레이프 방법(`__address__`, `__metrics_path__`, `__param_*`, `__scrape_interval__`)** 으로 빚는다. `metric_relabel_configs` 는 긁어 온 샘플을 **저장 직전에** 거른다. 타깃이 죽으면 다음 실패 스크레이프에서 **staleness 마커** 가 찍혀 시계열은 즉시 사라지고 `up` 만 0 으로 남는다.

## 핵심 개념

### file_sd 와 타깃의 두 얼굴
- `file_sd_configs` 는 파일을 **감시**(inotify) 하므로 JSON 을 놓으면 몇 초 안에 타깃이 생기고 지우면 사라진다. reload 불필요 (`rule_files` 와 다르다, 00장). `refresh_interval` 은 감시가 놓쳤을 때의 보험.
- `/api/v1/targets` 의 타깃 하나엔 `discoveredLabels`(relabel **전**: `__address__`, `__metrics_path__ = /metrics`, `__scheme__ = http`, `__scrape_interval__`, `__scrape_timeout__`, `__meta_filepath`, `job`, 파일에 적은 레이블) 과 `labels`(relabel **후**: `instance`, `job`, 남긴 레이블. `__*` 는 모두 버려진다) 가 있다. `scrapeUrl`/`scrapeInterval`/`scrapeTimeout`/`health`/`lastError`/`lastScrapeDuration` 도 여기서 본다.
- `instance` 는 relabel 뒤에도 비어 있으면 `__address__` 로 채워진다. `job` 은 `job_name` 이 기본값.

### relabel_configs (타깃 단계)
이 레포의 `learn-relabel` 잡으로 확인한 것:
| 규칙 | 효과 |
|---|---|
| `source_labels: [drop_me]; regex: "yes"; action: drop` | 타깃 자체를 뺀다. **정규식은 전체 일치**(`^(?:yes)$`) 라 `drop_me="yes!"` 는 안 걸린다 |
| `source_labels: [name]; regex: "(.+)"; target_label: instance` | `instance` 를 주소 대신 이름으로 |
| `action: labelmap; regex: "__meta_(filepath)"` | 버려질 `__meta_*` 를 `filepath` 로 살린다 |
| `source_labels: [team, env]; separator: "/"; target_label: owner` | 여러 레이블을 이어 붙여 새 레이블 (`data/prod`) |
| `regex: "tmp_.*"; action: labeldrop` | 레이블 제거 |
- 파일에 `__metrics_path__: /custom/path`, `__param_fmt: x`, `__scrape_interval__: 3s` 를 적으면 **relabel 규칙 없이도** 스크레이프 URL(`/custom/path?fmt=x`) 과 간격(3s) 이 바뀐다. SD 가 내놓는 `__` 레이블을 덮어쓰는 것이 relabel 의 본질이다 (09장 blackbox 의 `__param_target` 도 같은 원리).
- drop 된 타깃은 `/api/v1/targets?state=dropped` 에 `discoveredLabels` 만 남는다 (`keep_dropped_targets` 기본 무제한).
- 타깃 레이블은 그 타깃의 모든 샘플에 붙는다 (`up{instance="svc-1", owner="data/prod"}`).

### metric_relabel_configs (샘플 단계)
- 긁어 온 뒤 저장 전에 적용. `__name__` 으로 메트릭을 drop 하거나(`learn_secret_*`), 레이블 이름을 바꾼다(= `replace` 로 새 레이블 + `labeldrop` 으로 옛 레이블). 
- 자동 메트릭으로 효과를 센다: `scrape_samples_scraped`(긁은 수) − `scrape_samples_post_metric_relabeling`(남은 수) = 걸러진 수. 타깃마다 `up`, `scrape_duration_seconds`, `scrape_samples_scraped`, `scrape_samples_post_metric_relabeling`, `scrape_series_added` 가 항상 생긴다 (`extra_scrape_metrics` 를 켜면 `scrape_timeout_seconds` 등 추가).

### honor_labels
- 노출된 샘플에 타깃 레이블과 같은 이름(`job`, `instance`) 이 있으면 **기본(false)** 은 노출된 쪽을 `exported_job`/`exported_instance` 로 비켜 두고 타깃 레이블을 쓴다. `honor_labels: true` 면 노출된 값이 이긴다 (Pushgateway/federation 처럼 "원래 출처" 를 보존해야 할 때, 09/14장). `up` 같은 자동 메트릭은 어느 쪽이든 타깃 레이블.

### 실패하는 스크레이프
- `scrape_timeout` 초과(응답에 2초, 타임아웃 1초): `health=down`, `lastError = context deadline exceeded`, `up=0`, 그 타깃의 메트릭은 저장되지 않는다. (`scrape_timeout` 은 `scrape_interval` 보다 클 수 없다 — 설정 검증 오류.)
- `sample_limit: 5` 에 10 개 샘플: **전부 버리고** `up=0`, `lastError = sample limit exceeded`. 그래도 `scrape_samples_scraped = 10` 은 기록되고 서버 카운터 `prometheus_target_scrapes_exceeded_sample_limit_total` 이 는다. 카디널리티 폭발 방어선.

### staleness 와 lookback
- 쿼리는 평가 시각에서 **최대 5분(lookback delta) 전까지** 의 마지막 샘플을 쓴다. 그래서 그냥 두면 죽은 시계열이 5분간 보인다.
- 하지만 스크레이프가 **실패** 하거나 타깃이 **SD 에서 빠지면** Prometheus 가 그 타깃의 모든 시계열에 staleness 마커(특수 NaN) 를 쓴다 → 다음 평가부터 바로 안 보인다 (실험: 서버를 죽이고 10초 안에 사라짐). `up` 은 실패 중에도 0 으로 계속 기록되고 타깃이 빠지면 `up` 에도 마커가 찍힌다.
- 마커는 "그 시각 이후" 에만 영향을 준다. `time=` 이나 `@` 로 마커 이전 시각을 평가하면 값이 그대로 보인다.
- 예외: 노출 타임스탬프가 붙은 샘플은 `track_timestamps_staleness: false`(기본) 라 마커가 안 찍힌다 (01장에서 당했다).

## 헷갈렸던 점 / 함정
- relabel 의 `regex` 는 RE2 이고 **항상 앵커** 된다. 부분 일치가 필요하면 `.*foo.*`.
- `discoveredLabels` 에 보이는 `__scrape_interval__`/`__scrape_timeout__` 은 잡 설정값이고, 파일 레이블로 덮어쓰면 타깃별로 달라진다. 간격이 제각각이면 `rate()` 범위 계산이 꼬이니 보통은 잡 단위로 둔다.
- `honor_labels: true` 는 노출 쪽에 `job`/`instance` 가 **없을 때는** 평소처럼 타깃 레이블을 붙인다. 있을 때만 양보한다.
- "타깃이 죽었는데 그래프가 5분 더 이어진다" 면 그건 staleness 마커가 없는 경우(타깃이 Prometheus 재시작 중에 사라졌다, 타임스탬프 붙은 샘플, federation/remote write 로 받은 데이터) 다.

## 오해 → 실제
- 이 장은 실행 전 예측(파일 감시로 reload 없이 반영, dropped 상태 조회 가능, 앵커된 정규식, 죽은 타깃의 시계열은 마커로 즉시 소멸·up 은 0 유지, sample_limit 초과는 전체 폐기) 이 모두 맞았다. 유일하게 빗나간 것은 테스트 타이밍: 서버 자체 카운터(`prometheus_target_scrapes_exceeded_sample_limit_total`) 는 자기 스크레이프 주기(5초) 뒤에야 올라간다 (`test_sample_limit_fails_whole_scrape`).

## 대응 테스트
- [tests/test_02_scrape_relabel.py](../tests/test_02_scrape_relabel.py)

## 참고
- scrape_config / relabel_config: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#scrape_config , https://prometheus.io/docs/prometheus/latest/configuration/configuration/#relabel_config
- file_sd: https://prometheus.io/docs/prometheus/latest/configuration/configuration/#file_sd_config
- 자동 메트릭(up, scrape_*): https://prometheus.io/docs/concepts/jobs_instances/
- staleness: https://prometheus.io/docs/prometheus/latest/querying/basics/#staleness
- Targets API: https://prometheus.io/docs/prometheus/latest/querying/api/#targets
