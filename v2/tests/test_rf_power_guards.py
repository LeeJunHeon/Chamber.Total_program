"""RF 연속(v2/ch12/drivers/rf.py) 안전장치 A~D — v1 main 3c45884 tests/test_rf_power_guards.py 를 v2 로 옮김.
2026-11-27 CH2 사고(목표 90 W, FWD 62~71 W 정체, REF 49 W 고정, 요구값이 RF_MAX_POWER 까지 올라가고 인터락 뒤 그 값부터
1 W 씩 11분 ramp-down) 재현.

A. 요구값 상한 + 추종 실패  B. 목표 도달 뒤 반사파 비율 한계  C. Blind 도달 연속 N회  D. ramp-down 시작값 = 실제 출력.
각 플래그가 False 면 예전 동작. 직접 모드(Plasma Cleaning)는 해당 없음. 장치·네트워크 접근 없음(가짜 PLC·가상 시계).
v1 과 다른 점(D440): 요구값 상한은 운전 상한(RF_OPERATING_MAX_W, D432)으로도 자른다 — v2 는 운전 상한 넘게 보내지 않으므로
v1 의 RF_MAX_POWER(600) 상한 그대로면 목표 > 276 W 에서 A 가 걸리지 않는다. Ref.p 대기처럼 HOLD(일시정지) 중에도 A 시간은 멈춘다.
v1 은 판정(폴링)과 조정(별도 task)이 따로 돌았지만 v2 는 측정 하나마다 판정 뒤 조정 한 번 — 측정 횟수 기준으로 같게 맞췄다.
v1 의 옛 exe·워커 설정 검사 시험은 v2 에 해당 없음(설정 묶음 하나·워커 키 목록 없음) — 대신 기본값·변환·실시간 반영을 본다.
"""
from __future__ import annotations

import heapq
import itertools
import json
import re

import pytest

from v2.ch12.drivers import rf as RF
from v2.ch12.params import table
from v2.common.worker import Result, Status
from v2.tools import convert_v1_config as C

BASE = {d.key: d.default for d in table().params}
OFF = dict(RF_FOLLOW_GUARD_ENABLED=False, RF_REF_RATIO_GUARD_ENABLED=False,
           RF_BLIND_REACH_CONSEC_ENABLED=False, RF_RAMPDOWN_FROM_ACTUAL_ENABLED=False)


# ═══════════════════════ 가짜 PLC·시계 ═══════════════════════
class _Clock:
    def __init__(self):
        self.t = 1000.0

    def monotonic(self):
        return self.t


class _Timer:
    def __init__(self, not_before, on_done):
        self.not_before, self.on_done = not_before, on_done


class _Worker:
    """RfPower._after(정지 램프 간격)·ZeroThenOff 재시도 — not_before 순서로 실행."""

    def __init__(self, clock):
        self.c, self.q, self.n = clock, [], itertools.count()

    def submit(self, req):
        heapq.heappush(self.q, (req.not_before or self.c.t, next(self.n), req))

    def pump(self, until):
        while self.q and self.q[0][0] <= until:
            t, _, req = heapq.heappop(self.q)
            self.c.t = max(self.c.t, t)
            if req.on_done:
                req.on_done(Result(req, Status.OK, None))
        self.c.t = max(self.c.t, until)


class _Plc:
    def __init__(self, clock):
        self.worker = _Worker(clock)
        self.writes = []                       # (보정 뒤 W, kind) — kind 'safety' = 응답 확인 없는 쓰기(ramp-down·0 W)
        self.enabled = None

    def register_decoder(self, *a):
        pass

    def rf_enable(self, on, rf_ch, source, on_done, kind=None, not_before=None):
        def go(_r=None):
            self.enabled = bool(on)
            on_done(Result(None, Status.OK, True))
        if not_before is not None:
            self.worker.submit(_Timer(not_before, go))
        else:
            go()

    def rf_write_w(self, w, rf_ch, source, on_done, kind="write", guard=None):
        if guard is not None and not guard():
            on_done(Result(None, Status.CANCELLED, None))
            return
        self.writes.append((float(w), kind))
        on_done(Result(None, Status.OK, True))


def _mk(mode="ch2", **over):
    """가짜 PLC 위 RfPower. st['req'] = 요구값(검증 경로 _send 의 W), st['unv'] = 응답 확인 없는 쓰기(보정 뒤 W)."""
    c = _Clock()
    plc = _Plc(c)
    cfg = dict(BASE, CHAMBER_RF_CONT_POLL_INTERVAL_MS=20, CHAMBER_RF_CONT_RAMPDOWN_INTERVAL_MS=1)   # 시험 속도(1 s → 20 ms·1 ms)
    cfg.update(over)
    ev = []
    rf = RF.RfPower(c, plc, cfg, True, on_event=ev.append, mode=mode)
    st = {"c": c, "plc": plc, "ev": ev, "req": [], "cfg": cfg}
    orig = rf._send

    def rec(w, *a, **k):
        st["req"].append(float(w))
        return orig(w, *a, **k)
    rf._send = rec
    return rf, st


def _unv(st):
    return [w for w, k in st["plc"].writes if k == "safety"]


def _feed(rf, st, fwd, ref=0.0, n=1, dt=0.005):
    for _ in range(n):
        st["plc"].worker.pump(st["c"].t + dt)
        rf._ingest(fwd, ref)


def _run(st, secs):
    st["plc"].worker.pump(st["c"].t + secs)


def _poll(rf, st, read, secs, until=None):
    """폴링 주기마다 read() → (fwd, ref) 를 판정에 넣는다(v1 _poll_loop 의 request_status_read)."""
    period = rf.p("poll_ms") / 1000.0
    end = st["c"].t + secs
    while st["c"].t < end - 1e-9:
        st["plc"].worker.pump(st["c"].t + period)
        if rf.running:
            rf._ingest(*read())
        if until is not None and until():
            return True
    return bool(until()) if until is not None else None


def _msgs(st, kind="status"):
    return [e.detail for e in st["ev"] if e.kind == kind]


def _failed(st):
    return _msgs(st, "target_failed")


def _kinds(st):
    return [e.kind for e in st["ev"]]


def _reach(rf, st, target=90.0):
    """blind 없음(임계 0) + ramp 50 W — 1 → 51 → 목표 → MAINTAINING."""
    rf.start(target)
    for f in (1.0, 51.0, target):
        _feed(rf, st, f)
    assert rf.state == "MAINTAINING", _msgs(st)[-5:]


# ═══════════════════════ 사고 재현 ═══════════════════════
_INCIDENT = [62.0, 65.0, 71.0, 68.0, 70.2, 64.0, 66.0, 69.0, 63.0, 71.0, 67.0]   # 70 이상이 연속 3회 되지 않음


def _incident_rf(**over):
    rf, st = _mk(RF_RAMP_STEP=5.0, RF_BLIND_RAMP_REACH_TIMEOUT_S=2.0, **over)
    box = {"i": 0}

    def read():
        v = _INCIDENT[box["i"] % len(_INCIDENT)]
        box["i"] += 1
        return round(min(rf.last_sent or 0.0, v), 1), 49.0
    return rf, st, read


def test_incident_capped_and_blind_timeout():
    rf, st, read = _incident_rf()
    rf.start(90.0)
    assert _poll(rf, st, read, 6.0, until=lambda: bool(_failed(st))), _msgs(st)[-6:]
    _run(st, 5.0)
    assert max(st["req"]) == pytest.approx(117.0)                     # cap = max(90×1.3, 90+10) = 117, 운전 상한까지 안 감
    assert "Blind ramp 도달 시간" in _failed(st)[0]
    assert not any("Blind ramp 완료" in m for m in _msgs(st))           # 70.2 한 번으로 통과하지 않음
    assert any("최근 FWD 최댓값" in m for m in _msgs(st))                # D: 117 이 아니라 실제 출력 근처부터 ramp-down
    first = [m for m in _msgs(st) if m.startswith("Ramp-Down step")][0]
    assert float(re.search(r"target=([\d.]+)W", first).group(1)) < 71.0, first
    assert "power_off_finished" in _kinds(st) and st["plc"].enabled is False


def test_incident_all_flags_off_is_old_behavior():
    rf, st, read = _incident_rf(RF_MAX_POWER=150.0, RF_BLIND_RAMP_SETTLE_S=0.05, **OFF)
    rf.start(90.0)
    ok = _poll(rf, st, read, 6.0, until=lambda: bool(st["req"]) and max(st["req"]) >= 150.0)
    _poll(rf, st, read, 0.2)
    failed = list(_failed(st))
    rf.stop()
    _run(st, 5.0)
    assert ok and max(st["req"]) == pytest.approx(150.0)              # 요구값이 상한(여기선 RF_MAX_POWER 150)까지 오른다(예전 그대로)
    assert failed == []                                               # REF 49 < 50 — 한계 50 만 적용
    assert any(m.startswith("Blind ramp 완료: FWD=7") for m in _msgs(st))   # 1회 샘플로 Blind 통과
    steps = [m for m in _msgs(st) if m.startswith("Ramp-Down step")]
    assert steps[0].startswith("Ramp-Down step: target=145.0W")       # 마지막 요구값(150) 에서 시작
    assert not any("실제 출력" in m or "REF.p 감시 ON (한계" in m or "Blind 임계 도달" in m for m in _msgs(st))
    assert "power_off_finished" in _kinds(st)


# ═══════════════════════ A. 요구값 상한 + 추종 실패 ═══════════════════════
def test_a_cap_formula():
    rf, _ = _mk()
    for t, cap in ((90.0, 117.0), (20.0, 30.0), (500.0, 360.0), (10.0, 20.0)):   # 500 → 운전 상한 360(D440)
        rf.target_power = t
        assert rf._follow_cap_w() == pytest.approx(cap)
    rf.cfg["RF_OPERATING_MAX_W"] = 600.0                              # 운전 상한 = 정격이면 v1 과 같은 600
    rf.target_power = 500.0
    assert rf._follow_cap_w() == pytest.approx(600.0)
    rf.cfg["RF_FOLLOW_GUARD_ENABLED"] = False
    assert rf._follow_cap_w() is None


def test_a_ramping_stops_at_cap_and_fails_after_wait():
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_FOLLOW_WAIT_S=0.25)
    rf.start(90.0)
    _feed(rf, st, 1.0)
    _feed(rf, st, 51.0)
    _feed(rf, st, 80.0, n=12)                                         # 90 → 93 … 117 에서 멈춤
    assert max(st["req"]) == pytest.approx(117.0) and not _failed(st)
    _feed(rf, st, 80.0, ref=60.0, n=10, dt=0.04)                      # REF 대기 중(0.4초)은 시간을 진행하지 않음
    assert rf.state == "REF_P_WAITING" and not _failed(st)
    _feed(rf, st, 80.0, n=3, dt=0.04)                                 # 재개(대기 전 누적 ~0.06 + 0.08초)
    assert not _failed(st)
    _feed(rf, st, 89.5)                                               # 조건 풀림(목표−허용오차 이상) → 리셋
    _feed(rf, st, 80.0, n=5, dt=0.04)
    assert not _failed(st)
    _feed(rf, st, 80.0, n=10, dt=0.04)
    failed = _failed(st)
    assert failed, _msgs(st)[-5:]
    m = failed[0]
    assert "요구값=117.0W" in m and "상한 117.0W" in m and "목표의 130%" in m and "목표=90.0W" in m and "FWD=80.0W" in m
    assert "RF 출력이 요구값을 따라오지 않아 RF 공정을 중단합니다." in _msgs(st)
    assert [e.reason for e in st["ev"] if e.kind == "target_failed"] == ["RF_FOLLOW_FAIL"]
    assert max(st["req"]) == pytest.approx(117.0)


def test_a_hold_pauses_follow_time():
    """v2 추가: HOLD(일시정지) 중에는 A 시간을 진행하지 않는다(Ref.p 대기와 같게). HOLD 는 목표를 그 순간 출력(80 W)으로 고정 —
    그 뒤 출력이 70 W 로 떨어지면 '상한(max(80×1.3, 90) = 104 ≤ 요구값 117)에 닿은 채 목표 미달'이지만 실패하지 않는다."""
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_FOLLOW_WAIT_S=0.25)
    rf.start(90.0)
    for f in (1.0, 51.0):
        _feed(rf, st, f)
    _feed(rf, st, 80.0, n=12)
    assert rf.current_step == pytest.approx(117.0)
    acc0 = rf._follow_acc_s
    assert rf.hold() == pytest.approx(80.0)
    _feed(rf, st, 70.0, n=20, dt=0.04)                                # 0.8 s — 멈춤(누적 시간 그대로)
    assert not _failed(st) and rf._follow_acc_s == pytest.approx(acc0) and acc0 < 0.05
    assert rf.release() == pytest.approx(90.0)
    _feed(rf, st, 80.0, n=10, dt=0.04)                                # 풀린 뒤 0.25 s 넘으면 실패
    assert _failed(st) and "요구값=117.0W" in _failed(st)[0]


def test_a_maintaining_never_exceeds_cap(monkeypatch):
    monkeypatch.setattr(RF, "MAINTAIN_NEED", 1)                       # v1 시험 _maintain_need_consecutive=1
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_FOLLOW_WAIT_S=0.3, RF_MAINTAIN_STEP=5.0)
    _reach(rf, st)
    _feed(rf, st, 80.0, n=40, dt=0.02)
    assert max(st["req"]) == pytest.approx(117.0)
    assert _failed(st) and "요구값=117.0W" in _failed(st)[0]


@pytest.mark.parametrize("op_max", [360.0, 600.0])
def test_a_off_maintaining_goes_to_max(monkeypatch, op_max):
    """A 꺼짐 = 예전처럼 요구값이 상한까지 — v2 상한은 운전 상한(기본 360, 정격과 같게 두면 v1 의 600)."""
    monkeypatch.setattr(RF, "MAINTAIN_NEED", 1)
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_MAINTAIN_STEP=50.0,
                 RF_OPERATING_MAX_W=op_max, **OFF)
    _reach(rf, st)
    _feed(rf, st, 80.0, n=15)
    assert max(st["req"]) == pytest.approx(op_max) and not _failed(st)


# ═══════════════════════ B. 목표 도달 뒤 반사파 비율 ═══════════════════════
@pytest.mark.parametrize("target, lim", [(90.0, 27.0), (300.0, 50.0), (10.0, 5.0)])
def test_b_limit_after_reach(target, lim):
    rf, _ = _mk()
    rf.target_power = target
    rf.state = "RAMPING_UP"
    assert rf._ref_limit() == (50.0, "")                              # 도달 전 = TH 그대로
    rf.state = "MAINTAINING"
    got, why = rf._ref_limit()
    assert got == pytest.approx(lim) and f"{lim:.1f}W" in why
    rf.state, rf.previous_state = "REF_P_WAITING", "MAINTAINING"
    assert rf._ref_limit()[0] == pytest.approx(lim)
    rf.previous_state = "RAMPING_UP"
    assert rf._ref_limit()[0] == 50.0
    rf.state = "MAINTAINING"
    rf.cfg["RF_REF_RATIO_GUARD_ENABLED"] = False
    assert rf._ref_limit() == (50.0, "")


@pytest.mark.parametrize("ref, fail", [(30.0, True), (20.0, False)])
def test_b_target_90_ref_after_reach(ref, fail):
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_REFLECTED_WAIT_TIMEOUT_S=0.2)
    _reach(rf, st)
    _feed(rf, st, 90.0, ref=ref, n=12, dt=0.04)
    if fail:
        m = _failed(st)
        assert m and "TH=27.0W" in m[0] and "30%" in m[0], _msgs(st)[-4:]
        assert any("안정화 대기 시작" in s and "27.0W" in s for s in _msgs(st))
    else:
        assert not _failed(st) and not any("안정화 대기" in s for s in _msgs(st))


def test_b_ramp_up_ref_49_not_stopped():
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0, RF_REFLECTED_WAIT_TIMEOUT_S=0.1)
    rf.start(90.0)
    for f in (1.0, 51.0):
        _feed(rf, st, f, ref=49.0, dt=0.06)
    _feed(rf, st, 90.0, ref=49.0)
    assert "target_reached" in _kinds(st) and not _failed(st)
    assert not any("안정화 대기" in s for s in _msgs(st))


@pytest.mark.parametrize("b_on", [True, False])
def test_b_arms_ref_watch_when_reached_unarmed(b_on):
    """목표 71 (Blind 임계 70 바로 위) — 연속 3회 전에 목표 허용오차 안에 들면 REF 감시가 안 켜진 채 MAINTAINING → B 가 켠다."""
    rf, st = _mk(**({} if b_on else dict(RF_REF_RATIO_GUARD_ENABLED=False)))
    rf.start(71.0)
    rf.current_step = rf.last_sent = 70.0
    _feed(rf, st, 70.5)
    assert rf.state == "MAINTAINING"
    if b_on:
        assert rf.ref_armed and any("REF.p 감시 ON (한계 21.3W)" in m for m in _msgs(st))
    else:
        assert not rf.ref_armed                                       # B 를 끄면 예전처럼 그대로


# ═══════════════════════ C. Blind 도달 연속 N회 ═══════════════════════
def _c_states(seq, **over):
    rf, st = _mk(**over)
    rf.start(100.0)
    rf.current_step = rf.last_sent = 70.0
    states = []
    for f in seq:
        _feed(rf, st, f)
        states.append(rf.state)
    return states, st


def test_c_needs_three_consecutive():
    states, st = _c_states([70.5, 71.0, 65.0, 70.5, 71.0, 0.0, 71.0, 71.5])
    assert "BLIND_SETTLE" not in states                               # 1~2회 뒤 미만(0.0 포함)이면 넘어가지 않음
    assert sum("Blind 임계 도달" in m for m in _msgs(st)) >= 4
    assert _c_states([70.5, 71.0, 72.0])[0] == ["RAMPING_UP", "RAMPING_UP", "BLIND_SETTLE"]
    assert _c_states([70.5], RF_BLIND_REACH_CONSEC_ENABLED=False)[0] == ["BLIND_SETTLE"]   # 꺼짐 = 1회(예전)
    assert _c_states([70.5], RF_BLIND_REACH_CONSEC_N=1)[0] == ["BLIND_SETTLE"]             # N ≤ 1 = 1회


@pytest.mark.parametrize("target", [71.0, 72.0, 73.0])
def test_c_normal_runs_near_threshold_reach_target(target):
    """FWD = 요구값(정상 발생기), 1 W 씩 — 목표 71~73 W 가 실패하지 않고 도달."""
    rf, st = _mk()
    rf.start(target)
    ok = _poll(rf, st, lambda: (round(rf.last_sent or 0.0, 1), 0.0), 8.0, until=lambda: rf.state == "MAINTAINING")
    _poll(rf, st, lambda: (round(rf.last_sent or 0.0, 1), 0.0), 0.2)
    assert ok and not _failed(st), _msgs(st)[-5:]
    assert "target_reached" in _kinds(st) and rf.ref_armed


# ═══════════════════════ D. ramp-down 시작값 = 실제 출력 ═══════════════════════
def _steps(st):
    return [m for m in _msgs(st) if m.startswith("Ramp-Down step")]


def test_d_no_output_fail_turns_off_without_ramp():
    rf, st = _mk(RF_BLIND_RAMP_REACH_TIMEOUT_S=0.1)
    rf.start(90.0)
    _feed(rf, st, 0.0, n=30, dt=0.01)
    _run(st, 3.0)
    assert _failed(st) and "출력 없음" in _failed(st)[0]
    assert any("ramp-down 없이 0 W 확인 후 SET OFF" in m for m in _msgs(st))
    assert _steps(st) == [] and _unv(st) and set(_unv(st)) == {0.0}
    assert "RF 파워 ramp-down 완료" in _msgs(st) and "power_off_finished" in _kinds(st)
    assert st["plc"].enabled is False and rf.enabled is False and not rf.ramping_down


def test_d_last_two_low_readings_turn_off_without_ramp():
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0)
    _reach(rf, st)
    _feed(rf, st, 0.5, n=2)                                           # 저출력 2회(실패 전) 뒤 정지
    rf.stop()
    _run(st, 3.0)
    assert "power_off_finished" in _kinds(st)
    assert _steps(st) == [] and any("최근 2회 FWD ≤ 1.0W" in m for m in _msgs(st))


@pytest.mark.parametrize("flags, fresh, first", [
    ({}, True, "Ramp-Down step: target=64.0W"),                       # 요구값 117·FWD 65 → 65 부터
    ({}, False, "Ramp-Down step: target=116.0W"),                     # 측정이 오래됨 → 예전(요구값부터)
    (OFF, True, "Ramp-Down step: target=116.0W"),                     # 꺼짐 → 예전
])
def test_d_rampdown_start(flags, fresh, first):
    rf, st = _mk(**flags)
    rf.start(90.0)
    _feed(rf, st, 65.0, n=2)
    rf.current_step = rf.last_sent = 117.0
    if not fresh:
        _run(st, 0.15)                                                # 폴링 주기(20ms) × 3 넘김
    rf.stop()
    _run(st, 5.0)
    assert _steps(st)[0].startswith(first), _steps(st)[:2]
    assert ("최근 FWD 최댓값 65.0W" in " ".join(_msgs(st))) is (first.endswith("64.0W"))
    assert "RF 파워 ramp-down 완료" in _msgs(st) and "power_off_finished" in _kinds(st)


def test_d_normal_stop_same_as_before():
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0)
    _reach(rf, st)
    rf.stop()
    _run(st, 5.0)
    assert "power_off_finished" in _kinds(st)
    assert _steps(st)[0].startswith("Ramp-Down step: target=40.0W")  # 90 − 50(ramp 단계) — 요구값 90 에서 시작
    assert not any("실제 출력" in m or "ramp-down 없이" in m for m in _msgs(st))


# ═══════════════════════ 직접 모드(Plasma Cleaning·직접 설정) — 해당 없음 ═══════════════════════
@pytest.mark.parametrize("mode, over", [("pc", {}), ("ch2", {"CHAMBER_RF_CONT_DIRECT_MODE": True})])
def test_direct_mode_guards_inactive(mode, over):
    rf, _ = _mk(mode=mode, **over)
    assert rf.direct
    rf.target_power = 90.0
    rf.state = "MAINTAINING"
    assert rf._follow_cap_w() is None and rf._blind_consec_need() == 1 and rf._ref_limit() == (50.0, "")


# ═══════════════════════ 설정(기본값 = v1 config_common·변환·실시간 반영) ═══════════════════════
_NEW = {"RF_FOLLOW_GUARD_ENABLED": (True, False), "RF_FOLLOW_MAX_RATIO": (1.3, 1.5), "RF_FOLLOW_MIN_MARGIN_W": (10.0, 12.0),
        "RF_FOLLOW_WAIT_S": (60.0, 45.0), "RF_REF_RATIO_GUARD_ENABLED": (True, False),
        "RF_REF_RATIO_AFTER_REACH": (0.30, 0.25), "RF_REF_RATIO_MIN_W": (5.0, 6.0),
        "RF_BLIND_REACH_CONSEC_ENABLED": (True, False), "RF_BLIND_REACH_CONSEC_N": (3, 4),
        "RF_RAMPDOWN_FROM_ACTUAL_ENABLED": (True, False)}


def test_defaults_are_v1_values():
    for k, (default, _new) in _NEW.items():
        assert BASE[k] == default and type(BASE[k]) is type(default), k


def test_converter_maps_common_values(tmp_path):
    root = tmp_path / "v1"
    (root / "config").mkdir(parents=True)
    (root / "config" / "settings.json").write_text(json.dumps({"common": {k: v[1] for k, v in _NEW.items()}}),
                                                   encoding="utf-8")
    res = C.convert(root / "config" / "settings.json", root)
    assert res.ok, res.errors
    for k, (_d, new) in _NEW.items():
        assert res.values[k] == new, k


def test_changed_cfg_applies_to_running_instance():
    """v1 reload_runtime_cfg 처럼 — v2 드라이버는 설정을 매번 읽으므로 바꾼 값이 다음 판정부터 적용된다."""
    rf, _ = _mk()
    rf.target_power = 90.0
    assert rf._follow_cap_w() == pytest.approx(117.0)
    rf.cfg.update(RF_FOLLOW_MAX_RATIO=1.5, RF_FOLLOW_MIN_MARGIN_W=12.0)
    assert rf._follow_cap_w() == pytest.approx(135.0)
    rf.state = "MAINTAINING"
    rf.cfg.update(RF_REF_RATIO_AFTER_REACH=0.25, RF_REF_RATIO_MIN_W=6.0)
    assert rf._ref_limit()[0] == pytest.approx(22.5)
    rf.cfg["RF_BLIND_REACH_CONSEC_N"] = 4
    assert rf._blind_consec_need() == 4
