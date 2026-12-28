"""notes/04-promql-time.md 의 증거. rate/irate/increase 의 외삽과 reset 처리, delta/deriv/predict_linear, *_over_time, 서브쿼리."""
import threading
import time

import pytest
from prometheus_client import Counter, Gauge

from conftest import expect, promql_test

# 15초 간격 카운터 (0s,15s,30s,45s,60s)
CNT = [{"series": "c", "values": "0 10 20 30 40"}]


@pytest.fixture(scope="module")
def wd(tmp_path_factory):
    return tmp_path_factory.mktemp("promql04")


def test_increase_extrapolates_to_the_window(wd):
    """increase 는 '첫 샘플~마지막 샘플' 의 증가량을 range 창 전체로 외삽한다. 그래서 실제 증가(30) 보다 크고 소수도 나온다."""
    expect(wd, CNT, "increase(c[60s])", "60s", [("{}", 40)], interval="15s")       # (0,60] 샘플 15..60 → 30/45s → ×60/45
    expect(wd, CNT, "rate(c[60s])", "60s", [("{}", 40 / 60)], interval="15s")
    expect(wd, CNT, "increase(c[50s])", "60s", [("{}", 30 * 50 / 45)], interval="15s")   # 33.33 — 정수 카운터인데 소수
    expect(wd, CNT, "increase(c[1m1ms])", "60s", [("{}", 40)], interval="15s")      # 샘플 5개, 40/60s, 외삽 거의 없음
    # 창 경계까지의 공백이 '평균 샘플 간격 × 1.1' 미만이면 공백 전부를, 그 이상이면 '간격의 절반' 만 외삽한다. 0 에서 시작한 CNT 는 뒤로 외삽하지 않으므로(아래) 100 부터 시작하는 시계열로
    c100 = [{"series": "c", "values": "100 110 120 130 140"}]
    expect(wd, c100, "increase(c[120s])", "60s", [("{}", 40 * (60 + 7.5) / 60)], interval="15s")   # 앞쪽 60s 공백 → 7.5s 만 외삽 = 45
    expect(wd, CNT, "increase(c[120s])", "60s", [("{}", 40)], interval="15s")                      # 첫 샘플 0 → 뒤로 외삽 없음


def test_zero_start_heuristic(wd):
    """첫 샘플이 0 이면 '카운터가 막 시작' 한 것으로 보고 뒤로 외삽하지 않는다."""
    s0 = [{"series": "c", "values": "0 10 20"}]
    s10 = [{"series": "c", "values": "10 20 30"}]
    expect(wd, s0, "increase(c[60s])", "30s", [("{}", 20)], interval="15s")        # 0 까지 걸리는 시간 0 → 외삽 0
    expect(wd, s10, "increase(c[60s])", "30s", [("{}", 25)], interval="15s")       # 10→0 은 15s 걸리지만 절반 간격(7.5s) 만 → 20×37.5/30


def test_counter_resets(wd):
    s = [{"series": "c", "values": "0 5 10 2 7"}]                                 # 10 → 2 리셋
    expect(wd, s, "resets(c[2m])", "60s", [("{}", 1)], interval="15s")
    # 리셋 뒤 값은 "0 에서 다시 센 것" 으로 더한다: 5+5+2+5 = 17 (15s..60s 샘플 5,10,2,7 → 5+2+5 = 12 를 45s→60s 외삽 = 16)
    expect(wd, s, "increase(c[60s])", "60s", [("{}", 12 * 60 / 45)], interval="15s")
    expect(wd, s, "increase(c[1m1ms])", "60s", [("{}", 17 * 60 / 60)], interval="15s")
    # delta 는 게이지용: 리셋 모름, 마지막-처음. 역시 창으로 외삽한다: (-15,60] 창의 앞 공백 15s 는 '평균 간격×1.1' 미만이라 전부 외삽 → 7×75/60.
    # promtool 비교는 소수점까지 정확해야 해서 딱 떨어지는 창을 고른다
    expect(wd, s, "delta(c[75s])", "60s", [("{}", 8.75)], interval="15s")
    expect(wd, s, "irate(c[2m])", "45s", [("{}", 2 / 15)], interval="15s")          # 마지막 두 샘플 10→2: 리셋이라 2/15s
    expect(wd, s, "irate(c[2m])", "60s", [("{}", 5 / 15)], interval="15s")
    expect(wd, s, "changes(c[2m])", "60s", [("{}", 4)], interval="15s")


def test_rate_needs_two_samples(wd):
    expect(wd, CNT, "rate(c[15s])", "60s", [], interval="15s")                      # (45,60] 에 샘플 1개 → 결과 없음
    expect(wd, CNT, "rate(c[16s])", "60s", [("{}", 10 / 15)], interval="15s")      # 2개부터 계산
    expect(wd, CNT, "rate(c[30s])", "60s", [("{}", 10 / 15)], interval="15s")      # 2개: 30→40 /15s, 외삽 ×30/15 는 비율엔 영향 없음
    # 창이 샘플 간격의 4배면 스크레이프가 하나 빠져도 2개 이상 남는다 (권장 이유)
    gap = [{"series": "c", "values": "0 10 _ 30 40"}]                              # _ = 샘플 없음
    expect(wd, gap, "rate(c[60s])", "60s", [("{}", 30 * 60 / 45 / 60)], interval="15s")
    expect(wd, gap, "rate(c[30s])", "45s", [], interval="15s")                      # (15,45] 에 30 만 → 1개


def test_gauge_functions(wd):
    g = [{"series": "g", "values": "0 1 2 3 4"}]                                    # 1분마다 1 씩
    expect(wd, g, "delta(g[5m])", "4m", [("{}", 5)])                                  # delta 도 외삽: (-60,240] 창, 공백 60s < 66s(1.1×간격) → 전부 → 4×300/240
    expect(wd, g, "delta(g[6m])", "4m", [("{}", 4 * 270 / 240)])                      # 공백 120s ≥ 66s → 간격 절반(30s) 만 → 4.5
    expect(wd, g, "deriv(g[4m1ms])", "4m", [("{}", 1 / 60)])                        # 선형 회귀 기울기 (초당)
    expect(wd, g, "predict_linear(g[4m1ms], 120)", "4m", [("{}", 6)])               # 2분 뒤 예측
    expect(wd, g, "idelta(g[4m1ms])", "4m", [("{}", 1)])
    noisy = [{"series": "g", "values": "1 5 2 8 4"}]
    expect(wd, noisy, "avg_over_time(g[4m1ms])", "4m", [("{}", 4)])
    expect(wd, noisy, "max_over_time(g[4m1ms])", "4m", [("{}", 8)])
    expect(wd, noisy, "min_over_time(g[4m1ms])", "4m", [("{}", 1)])
    expect(wd, noisy, "sum_over_time(g[4m1ms])", "4m", [("{}", 20)])
    expect(wd, noisy, "count_over_time(g[4m1ms])", "4m", [("{}", 5)])
    expect(wd, noisy, "quantile_over_time(0.5, g[4m1ms])", "4m", [("{}", 4)])
    expect(wd, noisy, "stdvar_over_time(g[4m1ms]) > 5.99 < 6.01", "4m", [("{}", 6.000000000000001)])   # 부동소수 오차까지 promtool 은 정확 비교다
    expect(wd, noisy, "present_over_time(g[4m1ms])", "4m", [("{}", 1)])
    expect(wd, noisy, "last_over_time(g[4m1ms])", "4m", [("g", 4)])
    expect(wd, noisy, "changes(g[4m1ms])", "4m", [("{}", 4)])
    expect(wd, noisy, "timestamp(g)", "4m", [("{}", 240)])


def test_subqueries(wd):
    """x[range:step] 은 식을 step 마다 평가해 range vector 를 만든다. step 생략 시 evaluation_interval."""
    expect(wd, CNT, "max_over_time(rate(c[30s])[60s:15s])", "60s", [("{}", 10 / 15)], interval="15s")
    # 서브쿼리 격자는 절대 시각(0 기준) 으로 정렬된다: 60s 평가, [45s:30s] → 30s, 60s 두 점 (15, 45 가 아니라)
    expect(wd, CNT, "count_over_time(c[45s:30s])", "60s", [("{}", 2)], interval="15s")
    expect(wd, CNT, "count_over_time(c[45s:30s])", "50s", [("{}", 1)], interval="15s")   # (5,50] 의 30s 격자점은 30 하나
    expect(wd, CNT, "sum_over_time((c * 2)[1m:15s])", "60s", [("{}", 2 * (10 + 20 + 30 + 40))], interval="15s")
    # 서브쿼리 + offset
    expect(wd, CNT, "max_over_time(c[30s:15s] offset 15s)", "60s", [("{}", 30)], interval="15s")


def test_live_rate_of_real_counter(prom, metrics_app):
    """실제 카운터: 초당 10 씩 올리며 rate(c[10s]) 를 재면 10 근처."""
    c = Counter("learn_ticks", "x", registry=metrics_app.registry)
    stop = threading.Event()

    def ticker():
        while not stop.is_set():
            c.inc()
            time.sleep(0.1)
    th = threading.Thread(target=ticker, daemon=True); th.start()
    try:
        time.sleep(14)
        me = f'instance="{metrics_app.address}"'
        r = prom.value(f"rate(learn_ticks_total{{{me}}}[10s])")
        assert 7 < r < 13, r
        inc = prom.value(f"increase(learn_ticks_total{{{me}}}[10s])")
        assert 70 < inc < 130
        assert prom.value(f"resets(learn_ticks_total{{{me}}}[1m])") == 0
        assert prom.query(f"rate(learn_ticks_total{{{me}}}[1s])") == []           # 1s 간격 스크레이프에 1s 창: 샘플 1개 이하
    finally:
        stop.set(); th.join()


def test_rate_on_gauge_is_silently_wrong(wd):
    """rate 는 타입을 모른다. 게이지가 내려가면 리셋으로 보고 큰 값을 만든다."""
    g = [{"series": "g", "values": "10 8 6 4 2"}]
    expect(wd, g, "delta(g[5m])", "4m", [("{}", -10)])                                # -8 × 300/240
    # 매 샘플이 '리셋' 으로 보여 증가량 = 8+6+4+2 = 20, 창 외삽 ×300/240
    expect(wd, g, "increase(g[5m])", "4m", [("{}", 25)])
