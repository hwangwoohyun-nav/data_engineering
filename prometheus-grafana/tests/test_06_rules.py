"""notes/06-rules.md 의 증거. 레코딩/알림 규칙, pending→firing 타이밍, keep_firing_for, 템플릿, ALERTS 메트릭, promtool check/test, reload 와 상태."""
import time

import pytest
import yaml
from prometheus_client import Gauge

from conftest import RULES_DIR, install_rules, promql_test, promtool, wait_for, write_atomic


def group_by_name(prom, name):
    return next(g for g in prom.rules() if g["name"] == name)


def rule(prom, group, name):
    return next(r for r in group_by_name(prom, group)["rules"] if r["name"] == name)


def test_base_recording_rule_and_rules_api(prom):
    g = group_by_name(prom, "learn-base")
    assert g["interval"] == 5 and g["file"].endswith("00-base.yml")
    rec = rule(prom, "learn-base", "job:up:sum")
    assert rec["type"] == "recording" and rec["query"] == "sum by (job) (up)" and rec["health"] == "ok"
    assert rec["evaluationTime"] < 1 and rec["lastEvaluation"]
    vals = prom.series_values("job:up:sum", "job")
    assert vals[("prometheus",)] == 1.0 and vals[("learn-down",)] == 0.0
    (s,) = prom.query('job:up:sum{job="prometheus"}')
    assert s["metric"] == {"__name__": "job:up:sum", "job": "prometheus"}     # 레코딩 결과는 새 이름 + 집계 후 레이블만
    al = rule(prom, "learn-base", "TargetDown")
    assert al["type"] == "alerting" and al["duration"] == 30 and al["labels"] == {"severity": "warning"}
    assert al["state"] == "firing"                                              # learn-down 타깃은 항상 죽어 있다
    (a,) = [a for a in al["alerts"] if a["labels"]["job"] == "learn-down"]
    assert a["state"] == "firing" and a["value"] == "0e+00"
    assert a["annotations"]["summary"] == "learn-down/host.docker.internal:1 가 0 (30초 이상 스크레이프 실패)"   # 템플릿이 렌더됐다
    assert a["labels"]["alertname"] == "TargetDown" and a["labels"]["severity"] == "warning"


def test_rules_in_a_group_see_earlier_results(prom):
    """같은 그룹 안의 규칙은 순서대로 평가되고, 뒤 규칙은 앞 규칙이 방금 쓴 샘플을 본다."""
    remove = install_rules(prom, "06-chain", [{"name": "learn-06-chain", "interval": "1s", "rules": [
        {"record": "learn_06:base", "expr": "vector(5)"},
        {"record": "learn_06:double", "expr": "learn_06:base * 2"},
    ]}])
    try:
        assert prom.wait_value("learn_06:double", lambda v: v == 10.0, timeout=10) == 10.0
        t1 = prom.value("timestamp(learn_06:base)"); t2 = prom.value("timestamp(learn_06:double)")
        assert t1 == t2                                                         # 같은 평가 시각 도장
    finally:
        remove()
    prom.wait_absent("learn_06:double", timeout=15)                              # 규칙이 빠지면 staleness 마커


def test_alert_lifecycle_pending_firing_resolved(prom, metrics_app):
    g = Gauge("learn_06_errors", "x", registry=metrics_app.registry)
    g.set(0)
    me = f'instance="{metrics_app.address}"'
    remove = install_rules(prom, "06-alert", [{"name": "learn-06-alert", "interval": "1s", "rules": [
        {"alert": "LearnErrors", "expr": f"learn_06_errors{{{me}}} > 3", "for": "5s",
         "labels": {"severity": "page", "team": "{{ $labels.job }}-team"},
         "annotations": {"summary": "{{ $labels.instance }} errors={{ $value | humanize }}",
                         "ext": "{{ $externalLabels.cluster }}", "dur": "{{ humanizeDuration 90 }}", "pct": "{{ $value | humanizePercentage }}"}},
    ]}])
    try:
        time.sleep(3)
        assert rule(prom, "learn-06-alert", "LearnErrors")["state"] == "inactive"
        assert prom.query('ALERTS{alertname="LearnErrors"}') == []
        g.set(1500)
        t0 = time.time()
        wait_for(lambda: rule(prom, "learn-06-alert", "LearnErrors")["state"] == "pending", timeout=10, what="pending")
        (a,) = rule(prom, "learn-06-alert", "LearnErrors")["alerts"]
        active_at = a["activeAt"]
        assert prom.wait_value('ALERTS{alertname="LearnErrors",alertstate="pending"}', lambda v: v == 1.0, timeout=5) == 1.0
        fs = prom.value('ALERTS_FOR_STATE{alertname="LearnErrors"}')
        assert abs(fs - t0) < 5                                                 # 값 = 조건이 처음 참이 된 시각(unix 초)
        wait_for(lambda: rule(prom, "learn-06-alert", "LearnErrors")["state"] == "firing", timeout=15, what="firing")
        fired_after = time.time() - t0
        assert 5 <= fired_after < 9, fired_after
        (a,) = rule(prom, "learn-06-alert", "LearnErrors")["alerts"]
        assert a["activeAt"] == active_at                                       # pending→firing 에도 activeAt 유지
        assert a["labels"]["team"] == "learn-app-team" and a["labels"]["severity"] == "page"
        assert a["annotations"] == {"summary": f"{metrics_app.address} errors=1.5k", "ext": "learn", "dur": "1m 30s", "pct": "1.5e+05%"}   # humanizePercentage 는 %g 포맷
        assert prom.value('ALERTS{alertname="LearnErrors",alertstate="firing"}') == 1.0
        assert prom.query('ALERTS{alertname="LearnErrors",alertstate="pending"}') == []
        (al,) = [x for x in prom.alerts() if x["labels"]["alertname"] == "LearnErrors"]
        assert al["state"] == "firing"
        # 해소: 조건이 거짓이 되면 즉시 inactive, ALERTS 는 staleness 로 사라진다
        g.set(0)
        wait_for(lambda: rule(prom, "learn-06-alert", "LearnErrors")["state"] == "inactive", timeout=10, what="inactive")
        prom.wait_absent('ALERTS{alertname="LearnErrors"}', timeout=10)
        assert [x for x in prom.alerts() if x["labels"]["alertname"] == "LearnErrors"] == []
    finally:
        remove()


def test_for_duration_is_rounded_up_to_evaluation_tick(tmp_path):
    """promtool alert_rule_test: interval 4s, for 10s → 8s 엔 아직 pending(미노출), 12s 에 firing."""
    rules = tmp_path / "r.yml"
    rules.write_text(yaml.safe_dump({"groups": [{"name": "g", "rules": [
        {"alert": "Hot", "expr": "temp > 50", "for": "10s", "labels": {"sev": "warn"}, "annotations": {"d": "{{ $labels.room }} is {{ $value }}"}},
        {"alert": "Instant", "expr": "temp > 50"},
        {"alert": "Sticky", "expr": "temp > 50", "keep_firing_for": "8s"},
    ]}]}))
    series = [{"series": 'temp{room="a"}', "values": "60 60 60 60 60 0 0 0 0 0"}]     # 4s 간격: 0..16s 참, 20s 부터 거짓
    fire = [{"exp_labels": {"alertname": "Hot", "room": "a", "sev": "warn"}, "exp_annotations": {"d": "a is 60"}}]
    inst = [{"exp_labels": {"alertname": "Instant", "room": "a"}}]
    sticky = [{"exp_labels": {"alertname": "Sticky", "room": "a"}}]
    tests = [
        {"eval_time": "0s", "alertname": "Instant", "exp_alerts": inst},       # for 없으면 첫 평가에 firing
        {"eval_time": "8s", "alertname": "Hot", "exp_alerts": []},             # 8s < 10s: pending (exp_alerts 는 firing 만)
        {"eval_time": "11s", "alertname": "Hot", "exp_alerts": []},            # 10s 가 지났지만 아직 평가 틱(12s) 전
        {"eval_time": "12s", "alertname": "Hot", "exp_alerts": fire},
        {"eval_time": "20s", "alertname": "Hot", "exp_alerts": []},            # 조건 거짓 → 즉시 해소
        {"eval_time": "20s", "alertname": "Instant", "exp_alerts": []},
        {"eval_time": "24s", "alertname": "Sticky", "exp_alerts": sticky},     # keep_firing_for 8s: 거짓이 된 20s 뒤에도 유지
        {"eval_time": "28s", "alertname": "Sticky", "exp_alerts": []},         # 20s+8s = 28s 틱에는 이미 해소 (미만 동안만 유지)
    ]
    r = promql_test(tmp_path, series, None, interval="4s", rule_files=["r.yml"], alert_tests=tests)
    assert r.returncode == 0, r.stdout + r.stderr
    # 같은 하네스가 틀린 기대는 잡는다
    r = promql_test(tmp_path, series, None, interval="4s", rule_files=["r.yml"], name="bad",
                    alert_tests=[{"eval_time": "8s", "alertname": "Hot", "exp_alerts": fire}])
    assert r.returncode != 0 and "Hot" in r.stdout + r.stderr


def test_promtool_check_rules(tmp_path):
    good = tmp_path / "good.yml"
    good.write_text(yaml.safe_dump({"groups": [{"name": "g", "rules": [{"record": "job:x:sum", "expr": "sum by (job) (x)"}]}]}))
    r = promtool("check", "rules", "/t/good.yml", workdir=tmp_path)
    assert "SUCCESS: 1 rules found" in r.stdout
    bad = tmp_path / "bad.yml"
    bad.write_text(yaml.safe_dump({"groups": [{"name": "g", "rules": [
        {"record": "bad name", "expr": "sum(x"},
        {"alert": "A", "expr": "x", "for": "10x"},
    ]}]}))
    r = promtool("check", "rules", "/t/bad.yml", workdir=tmp_path, check=False)
    assert r.returncode != 0
    out = r.stdout + r.stderr
    assert 'unknown unit "x" in duration "10x"' in out                       # YAML 디코딩 단계 오류가 먼저라 다른 오류는 아직 안 보인다
    assert "parse error" not in out
    bad2 = tmp_path / "bad2.yml"
    bad2.write_text(yaml.safe_dump({"groups": [{"name": "g", "rules": [{"record": "bad name", "expr": "sum(x"}]}]}))
    r2 = promtool("check", "rules", "/t/bad2.yml", workdir=tmp_path, check=False)
    out = r2.stdout + r2.stderr                                                # 오류 내역은 stderr
    assert r2.returncode != 0 and "parse error: unclosed left parenthesis" in out
    assert "invalid recording rule name" not in out                           # 규칙 하나에 오류 하나씩(식 파싱이 먼저). 고치면 다음 오류가 나온다
    bad3 = tmp_path / "bad3.yml"
    bad3.write_text(yaml.safe_dump({"groups": [{"name": "g", "rules": [{"record": "bad name", "expr": "sum(x)"}]}]}))
    r3 = promtool("check", "rules", "/t/bad3.yml", workdir=tmp_path, check=False)
    assert r3.returncode == 0 and "SUCCESS" in r3.stdout                      # 3.x UTF-8 이름 허용: 공백 든 이름도 유효하다 (01장)
    # 서버도 같은 검증을 reload 때 한다 (00장: 실패하면 기존 설정 유지)


def test_reload_keeps_alert_state_for_unchanged_rules(prom, metrics_app):
    g = Gauge("learn_06_keep", "x", registry=metrics_app.registry)
    g.set(1)
    me = f'instance="{metrics_app.address}"'
    alert_rule = {"alert": "LearnKeep", "expr": f"learn_06_keep{{{me}}} == 1", "for": "2s"}
    remove = install_rules(prom, "06-keep", [{"name": "learn-06-keep", "interval": "1s", "rules": [alert_rule]}])
    try:
        wait_for(lambda: rule(prom, "learn-06-keep", "LearnKeep")["state"] == "firing", timeout=15, what="firing")
        (a,) = rule(prom, "learn-06-keep", "LearnKeep")["alerts"]
        active_at = a["activeAt"]
        # 같은 그룹에 규칙을 하나 더 넣고 reload: 바뀌지 않은 규칙의 상태(activeAt) 는 그대로
        write_atomic(RULES_DIR / "learn-06-keep.yml", yaml.safe_dump({"groups": [{"name": "learn-06-keep", "interval": "1s",
                                                                                "rules": [alert_rule, {"record": "learn_06:extra", "expr": "vector(1)"}]}]}))
        prom.reload()
        wait_for(lambda: any(r["name"] == "learn_06:extra" for r in group_by_name(prom, "learn-06-keep")["rules"]), timeout=10, what="extra rule")
        (a2,) = rule(prom, "learn-06-keep", "LearnKeep")["alerts"]
        assert a2["state"] == "firing" and a2["activeAt"] == active_at
        # 표현식을 바꿔도 같은 그룹의 같은 이름이면 상태가 이어진다 (상태 복사는 그룹+규칙 이름+레이블 기준, 식은 안 본다)
        changed = dict(alert_rule, expr=f"learn_06_keep{{{me}}} >= 1")
        write_atomic(RULES_DIR / "learn-06-keep.yml", yaml.safe_dump({"groups": [{"name": "learn-06-keep", "interval": "1s", "rules": [changed]}]}))
        prom.reload()
        wait_for(lambda: rule(prom, "learn-06-keep", "LearnKeep")["query"] == changed["expr"], timeout=10, what="changed rule")
        time.sleep(1.5)
        (a3,) = rule(prom, "learn-06-keep", "LearnKeep")["alerts"]
        assert a3["activeAt"] == active_at and a3["state"] == "firing"
        # 그룹 이름을 바꾸면 새 그룹이라 pending 부터 다시 시작한다
        write_atomic(RULES_DIR / "learn-06-keep.yml", yaml.safe_dump({"groups": [{"name": "learn-06-keep2", "interval": "1s", "rules": [changed]}]}))
        prom.reload()
        wait_for(lambda: any(g["name"] == "learn-06-keep2" for g in prom.rules()), timeout=10, what="renamed group")
        time.sleep(1.5)
        (a4,) = rule(prom, "learn-06-keep2", "LearnKeep")["alerts"]
        assert a4["activeAt"] != active_at and a4["state"] in ("pending", "firing")
    finally:
        (RULES_DIR / "learn-06-keep.yml").unlink(missing_ok=True)
        prom.reload()
        wait_for(lambda: not {"learn-06-keep", "learn-06-keep2"} & {g["name"] for g in prom.rules()}, timeout=10, what="groups gone")


def test_query_offset_and_group_limit(prom):
    """3.x query_offset: 그룹 평가 시각을 뒤로 민다(늦게 도착하는 데이터용). limit: 규칙 하나가 만드는 시계열/알림 수 상한."""
    remove = install_rules(prom, "06-offset", [
        {"name": "learn-06-offset", "interval": "1s", "query_offset": "30s", "rules": [{"record": "learn_06:offset", "expr": "vector(1)"}]},
        {"name": "learn-06-limit", "interval": "1s", "limit": 2, "rules": [{"record": "learn_06:limited", "expr": "up"}]},
    ])
    try:
        prom.wait_present("learn_06:offset", timeout=10)
        ts = prom.value("timestamp(learn_06:offset)")
        assert 29 <= time.time() - ts <= 33                                     # 샘플 시각이 평가 시각 − 30s
        wait_for(lambda: rule(prom, "learn-06-limit", "learn_06:limited")["health"] == "err", timeout=10, what="limit error")
        assert "exceeded limit of 2" in rule(prom, "learn-06-limit", "learn_06:limited")["lastError"]
        assert prom.query("learn_06:limited") == []                              # 한도를 넘으면 아무것도 쓰지 않는다
    finally:
        remove()
