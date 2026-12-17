"""수정 검증에서 나온 결함 고침 시험(2026-12-17 — D450~).

1. RF 연속 ramp-down 중 start() 는 STATE_NOT_ALLOWED 로 거부(공정 단계는 E707), 하강은 끝까지(0 W·SET OFF).
2. RF retarget 은 켜진 REF 감시를 끄지 않는다(목표를 Blind 임계 위로 올려도 REF 대기·비율 한계 B 가 남음). Ref.p 대기 중 retarget 은
   거부 — 공정 중 값 바꾸기는 ADJUST_NOT_APPLICABLE.
"""
from __future__ import annotations

from v2.common.worker import Result, Status
from v2.tests import proc_rig as R
from v2.tests import test_rf_power_guards as G

BOOST = dict(base_pressure=7e-6, working_pressure=2.0, process_time=0.1, shutter_delay=0.1, use_ar=True, ar_flow=20,
             use_dc_power=True, dc_power=100, use_rf_power=True, rf_power=80, use_ms=True, use_g1=True, use_g2=True)


def _boost(tmp_path, patch=None, max_ticks=1500, cfg=None, until=None, hooks=()):
    rig = R.make(tmp_path, cfg=cfg, sp=(3.0, 2.0), chambers=("ch2",))
    e = rig.eng["ch2"]
    if patch:
        patch(rig, e)
    R.run(rig, until(e) if until else R.idle(e), max_ticks=max_ticks,
          hooks=[R.at(2, lambda: e.start(params=dict(BOOST, process_note="boost"), owner="local", source="local")), *hooks])
    return rig, e


# ───────────── 1. ramp-down 중 start ─────────────
def test_1_rf_start_during_rampdown_rejected_and_rampdown_finishes():
    """하강 중 start — 예전에는 세대만 올라 하강 사슬이 끊기고 ramping_down 이 남았다. 그 뒤 SET ON 이 실패하면 중간 출력·SET 래치가
    남고 stop() 이 바로 돌아왔다. 지금은 SET ON 을 보내지 않고 거부, 하강은 끝까지 간다."""
    rf, st = G._mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0)
    G._reach(rf, st, 90.0)
    st["cfg"]["RF_RAMP_STEP"] = 1.0                        # 하강은 1 W 씩(시험 간격 1 ms)
    rf.stop()
    G._run(st, 0.004)
    assert rf.ramping_down and 80.0 < rf.rampdown_w < 90.0
    plc = st["plc"]
    calls = []
    orig = plc.rf_enable

    def enable(on, *a, on_done=None, **k):
        calls.append(bool(on))
        if on:                                             # 받았다면 실패했을 SET ON
            on_done(Result(None, Status.REJECTED, None, reason="DEVICE_REJECTED"))
            return
        return orig(on, *a, on_done=on_done, **k)
    plc.rf_enable = enable
    got = []
    rf.start(50.0, on_done=got.append)
    assert got == ["STATE_NOT_ALLOWED"] and True not in calls
    assert rf.ramping_down and not rf.running and any("ramp-down 중" in m for m in G._msgs(st))
    stopped = []
    rf.stop(on_done=stopped.append)                        # 하강 중 정지 요청 — 하강 끝에 결과
    assert stopped == []
    G._run(st, 1.0)
    assert not rf.ramping_down and plc.enabled is False and rf.last_sent == 0.0 and not rf.enabled
    assert stopped == [None] and "power_off_finished" in G._kinds(st)
    downs = G._unv(st)
    assert downs and downs == sorted(downs, reverse=True) and downs[-1] == 0.0      # 끊기지 않고 끝까지 내려감


def test_1_process_rf_power_set_during_rampdown_is_e707(tmp_path):
    """공정의 RF 켜기 단계가 하강 중인 드라이버를 만나면(앞 런의 하강이 남은 경우) 그 단계는 E707 로 실패."""
    def patch(rig, e):
        a = e.actions
        orig = a._a_rf_power_set

        def first(step):
            a.rf.ramping_down = True                       # 앞 런의 하강이 아직 도는 것처럼
            try:
                orig(step)
            finally:
                a.rf.ramping_down = False
        a._a_rf_power_set = first
    rig, e = _boost(tmp_path, patch)
    assert R.ends(e) == [("error", "E707")], R.logs(e)[-20:]
    assert R.has_log(e, "RF SET ON 시작 실패(STATE_NOT_ALLOWED) — 목표 출력에 도달할 수 없음")


# ───────────── 2. retarget 과 REF 감시 ─────────────
def _maintain_60():
    rf, st = G._mk(RF_RAMP_STEP=50.0)                      # Blind 임계 70 W(기본) — 목표 60 W 는 처음부터 REF 감시
    rf.start(60.0)
    assert rf.ref_armed
    for f in (1.0, 51.0, 60.0):
        G._feed(rf, st, f)
    assert rf.state == "MAINTAINING", G._msgs(st)[-5:]
    return rf, st


def test_2_retarget_above_blind_threshold_keeps_ref_watch():
    rf, st = _maintain_60()
    assert rf.retarget(100.0) == 100.0
    assert rf.ref_armed                                    # 예전: 100 > 70 이라 False 로 다시 계산 — 런 끝까지 REF 감시 없음
    G._feed(rf, st, 60.0, ref=35.0)                        # 비율 한계 B = min(50, max(100×30%, 5)) = 30 W
    assert rf.state == "REF_P_WAITING"
    assert any("안정화 대기 시작" in m and "목표 도달 후 한계 30.0W" in m for m in G._msgs(st)), G._msgs(st)[-3:]


def test_2_retarget_rejected_while_ref_waiting():
    rf, st = _maintain_60()
    G._feed(rf, st, 60.0, ref=30.0)                        # 한계 min(50, max(18, 5)) = 18 W
    assert rf.state == "REF_P_WAITING"
    assert rf.retarget(55.0) is None and rf.target_power == 60.0
    assert any("Ref.p 안정화 대기 중" in m for m in G._msgs(st))
    G._feed(rf, st, 60.0, ref=0.0)                         # 대기 풀림 뒤에는 받음
    assert rf.state == "MAINTAINING" and rf.retarget(55.0) == 55.0


def test_2_retarget_not_armed_yet_arms_like_start():
    """Blind 단계(감시 아직 꺼짐)에서 목표를 임계 아래로 내리면 start() 와 같은 조건으로 켠다(예전과 같음)."""
    rf, st = G._mk(RF_RAMP_STEP=50.0)
    rf.start(100.0)
    assert not rf.ref_armed
    assert rf.retarget(60.0) == 60.0 and rf.ref_armed


def test_2_process_adjust_rf_power_rejected_while_ref_waiting(tmp_path):
    got = {}

    def ref_wait():
        rf = rig.eng["ch2"].actions.rf
        rf.previous_state, rf.state = rf.state, "REF_P_WAITING"      # 반사파 안정화 대기에 들어간 순간
        got["r"] = e.adjust("rf", "power", 90.0, source="web", by="op1")
        got["detail"] = e.reject_detail
        got["target"] = rf.target_power
        rf.state = rf.previous_state
    rig = R.make(tmp_path, sp=(3.0, 2.0), chambers=("ch2",))
    e = rig.eng["ch2"]
    R.run(rig, R.idle(e), max_ticks=1500,
          hooks=[R.at(2, lambda: e.start(params=dict(BOOST, process_time=0.5, process_note="adj"), owner="local", source="local")),
                 R.when(lambda: e.actions.rf.running and e.actions.rf.state == "MAINTAINING", ref_wait)])
    assert got["r"] == "ADJUST_NOT_APPLICABLE" and "Ref.p(반사파) 안정화 대기 중" in got["detail"]
    assert got["target"] == 80.0
    adj = [(x.data["device"] + "." + x.data["item"], x.data["result"], x.code) for x in e.events if x.kind == "adjust"]
    assert adj == [("rf.power", "rejected", "ADJUST_NOT_APPLICABLE")]
    assert R.ends(e) == [("done", None)], R.logs(e)[-20:]
