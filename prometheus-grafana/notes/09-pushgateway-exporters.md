# 09. Pushgateway 와 exporter

한 줄 요약: Prometheus 는 pull 이 기본이라, **배치 잡처럼 긁을 수 없는 것** 은 Pushgateway 에 밀어 넣고 Prometheus 가 Pushgateway 를 긁는다(`honor_labels: true` 필수). Pushgateway 는 **캐시** 라 값을 스스로 지우지 않으므로 신선도는 `push_time_seconds` 로 판단한다. 호스트/외부 엔드포인트처럼 자기 `/metrics` 가 없는 대상은 **exporter**(node_exporter, blackbox_exporter) 가 대신 노출하고, blackbox 는 relabel 로 "대상 주소 → `target` 파라미터" 를 돌려 쓰는 multi-target 패턴이다.

## 핵심 개념

### Pushgateway (prometheus_client)
| 함수 | HTTP | 효과 |
|---|---|---|
| `push_to_gateway(gw, job, registry, grouping_key)` | PUT `/metrics/job/<job>/<k>/<v>` | 그룹의 메트릭을 **통째로 교체** (안 보낸 메트릭은 사라진다) |
| `pushadd_to_gateway(...)` | POST | 보낸 메트릭만 갱신/추가, 나머지 유지 |
| `delete_from_gateway(gw, job, grouping_key)` | DELETE | 그룹 삭제 |
- 그룹 = `job` + grouping key 레이블. 같은 job 이라도 `grouping_key={"instance": "worker-1", "shard": "a"}` 면 별개 그룹. 노출될 때 그룹 레이블이 붙고 `instance` 가 없으면 `instance=""` 로 **명시** 된다. 메트릭 자체에 `job` 레이블을 넣어 보내면 오류 없이 **그룹 레이블이 덮어쓴다**.
- 그룹마다 `push_time_seconds`(마지막 성공 push 시각), `push_failure_time_seconds` 가 자동으로 생긴다. `/api/v1/metrics` 로 그룹 목록을 JSON 으로 본다.
- Pushgateway 는 값을 **영원히** 보관한다. 잡이 죽어도 마지막 값이 계속 스크레이프되므로(`count_over_time(...[30s])` 가 계속 는다) "잡이 안 돈다" 알림은 `time() - push_time_seconds{job="…"} > 3600` 으로 만든다. 잡이 끝날 때 지우고 싶으면 `delete_from_gateway`.

### Prometheus 쪽: honor_labels
- 긁은 메트릭의 `job`/`instance` 가 Pushgateway 의 것이 아니라 **원래 잡** 이어야 하므로 `honor_labels: true`. 결과 시계열은 `learn_batch_rows{job="learn-batch-xxx"}` — `exported_job` 없음, 그리고 **빈 `instance=""` 는 레이블 자체가 제거** 된다 (honor_labels 규칙: 빈 값은 삭제).
- `up{job="pushgateway"}` 는 Pushgateway 가 살아 있는지일 뿐 배치 잡과 무관.

### node_exporter (v1.13.1)
- `--path.rootfs=/host` + `/:/host:ro,rslave` + `pid: host` 로 컨테이너에서 호스트를 본다 (`node_uname_info{release=…}` 가 호스트 커널). collector 별 `node_scrape_collector_success{collector="cpu"}`/`_duration_seconds`. `node_cpu_seconds_total{cpu, mode=idle|user|system|iowait|…}` 는 카운터(사용률은 `1 - rate(…{mode="idle"}[5m])`), `node_filesystem_size_bytes` 등. `--collector.<name>`/`--no-collector.<name>` 으로 켜고 끈다.
- **textfile collector**(`--collector.textfile.directory`): 디렉터리의 `*.prom` 을 **스크레이프마다** 읽어 자기 출력에 합친다(cron/배치가 파일만 남기면 된다). 파일마다 `node_textfile_mtime_seconds{file="/textfile/learn.prom"}`(컨테이너 안 경로) 가 붙고, 형식이 틀리면 그 파일은 통째로 빠지며 `node_textfile_scrape_error 1`. 원자적으로 쓰려면 임시 파일 + rename.

### blackbox_exporter (v0.30.0) — multi-target 패턴
- 자체 상태가 아니라 **남을 찔러 본 결과** 를 낸다: `GET /probe?module=http_2xx&target=http://prometheus:9090/-/healthy` → `probe_success 1`, `probe_http_status_code 200`, `probe_duration_seconds`, `probe_ip_protocol 4`, `probe_http_version 1.1`. 404 면 `probe_success 0`(모듈의 `valid_status_codes` 비우면 2xx). `tcp_connect`, `icmp`, `dns` 모듈. `&debug=true` 면 로그 텍스트(`Probe succeeded/failed`).
- Prometheus 설정이 핵심:
```yaml
- job_name: blackbox-http
  metrics_path: /probe
  params: {module: [http_2xx]}
  file_sd_configs: [...]                   # targets 에 probe 할 URL 을 적는다
  relabel_configs:
    - {source_labels: [__address__], target_label: __param_target}   # URL → ?target=
    - {source_labels: [__param_target], target_label: instance}      # instance 는 probe 대상
    - {target_label: __address__, replacement: blackbox:9115}        # 실제로 긁는 곳
```
  → `scrapeUrl = http://blackbox:9115/probe?module=http_2xx&target=http%3A%2F%2Fgrafana%3A3000%2Fapi%2Fhealth`, `probe_success{instance="http://grafana:3000/api/health"}`. **`up` 은 blackbox 가 응답했는지** 이고 대상의 상태는 `probe_success` 다 — 알림은 `probe_success == 0`.
- Grafana 는 모르는 경로에도 200(SPA) 을 돌려주므로 "실패하는 HTTP 대상" 실험엔 Prometheus 의 404 를 썼다.

### 모두가 자기 /metrics 를 낸다
- Prometheus/Alertmanager/Grafana/Pushgateway/exporter 전부 `go_*`, `process_*` 표준 메트릭 + `<component>_build_info{version} 1` 을 낸다. `alertmanager_alerts{state="active"}` 로 Alertmanager 가 들고 있는 알림 수를 본다. exporter 작성 규칙: 값 1 인 `_info` 에 메타데이터, 단위는 base unit(초, 바이트), 카운터는 `_total`, 라벨 수 최소.

## 헷갈렸던 점 / 함정
- `push_to_gateway` 를 "메트릭 추가" 로 생각하면 다른 메트릭이 사라진다. 한 잡의 메트릭은 한 레지스트리로 모아 한 번에 push 하거나 `pushadd`.
- Pushgateway 를 "집계 서버" 로 쓰면 안 된다 (여러 인스턴스가 같은 그룹에 push 하면 마지막 값만 남는다). 인스턴스마다 grouping key 로 나눈다.
- `honor_labels` 가 없으면 모든 배치 메트릭이 `job="pushgateway", exported_job="…"` 가 되어 알림/대시보드의 `job` 매처가 안 맞는다.
- blackbox 의 `instance` 는 relabel 로 **내가** 만든 것이다. 안 만들면 `instance="blackbox:9115"` 하나로 모든 대상이 겹친다.

## 오해 → 실제
- **오해**: 메트릭에 `job` 레이블이 있는 채로 push 하면 Pushgateway 가 거부한다.
  **실제**: 받아들이고 그룹의 `job` 으로 덮어쓴다. 그래서 다음 테스트의 그룹이 통째로 교체돼 깨졌다 (`test_grouping_key_makes_separate_groups`).
- **오해**: `node_textfile_mtime_seconds{file="learn.prom"}`.
  **실제**: `file="/textfile/learn.prom"` 전체 경로 (`test_node_exporter_basics_and_textfile`).
- **오해**: `http://grafana:3000/does-not-exist` 는 404 라 `probe_success 0` 이다.
  **실제**: Grafana 가 200 을 주어 1 이었다 (`test_blackbox_via_prometheus_relabel`).
- 나머지(PUT 교체/POST 병합, honor_labels 로 job 보존·빈 instance 제거, 값 영구 보존, textfile 즉시 반영, `__param_target` relabel) 는 예측대로였다.

## 대응 테스트
- [tests/test_09_pushgateway_exporters.py](../tests/test_09_pushgateway_exporters.py)

## 참고
- Pushgateway: https://github.com/prometheus/pushgateway , 언제 쓰나: https://prometheus.io/docs/practices/pushing/
- client_python 푸시: https://prometheus.github.io/client_python/exporting/pushgateway/
- node_exporter: https://github.com/prometheus/node_exporter (textfile collector 포함)
- blackbox_exporter: https://github.com/prometheus/blackbox_exporter , multi-target 패턴 가이드: https://prometheus.io/docs/guides/multi-target-exporter/
- exporter 작성 가이드: https://prometheus.io/docs/instrumenting/writing_exporters/
