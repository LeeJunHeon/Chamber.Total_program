"""수정 검증에서 나온 결함 고침 시험(2026-12-17 — D450~).

1. RF 연속 ramp-down 중 start() 는 STATE_NOT_ALLOWED 로 거부(공정 단계는 E707), 하강은 끝까지(0 W·SET OFF).
2. RF retarget 은 켜진 REF 감시를 끄지 않는다(목표를 Blind 임계 위로 올려도 REF 대기·비율 한계 B 가 남음). Ref.p 대기 중 retarget 은
   거부 — 공정 중 값 바꾸기는 ADJUST_NOT_APPLICABLE.
4. worker: 예외 처리 안의 입력 비우기가 포트 오류를 내도 스레드가 죽지 않고 끊고 재연결, 실행 중 요청은 어떤 경우에도 결과를 받는다.
   상시 worker(restart_on_crash)는 본문이 오류로 끝나면 매번 error 사건 + 백오프 뒤 다시 시작.
5. 죽은 worker 는 not_before 가 있는 요청을 그 시각에 LINK_DOWN 으로 돌려준다 — RF 정지 램프·ZeroThenOff 재시도가 동기 재귀로
   끊기지 않고 끝까지 가서 출력 OFF 미확인 경고(power_off_failed)를 낸다.
"""
from __future__ import annotations

from v2.common.clock import VirtualClock
from v2.common.simdev import LineDevice
from v2.common.transport import ReadTimeout, SimTransport, TransportError
from v2.common.worker import Request, Result, Status, Worker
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


# ───────────── 4. worker 입력 비우기 오류·실행 중 요청 결과·상시 worker 재시작 ─────────────
def _vw(events, **kw):
    c = VirtualClock(start_wall=1_760_000_000.0)
    c.register()
    w = Worker("dev", SimTransport(c, LineDevice("dev", {"x": 1})), on_event=events.append, **kw)
    with c.hold():
        w.start()
    assert c.wait_until(c.monotonic() + 5.0, lambda: w.connected)
    return c, w


def _wait(c, pred, s=10.0) -> bool:
    return c.wait_until(c.monotonic() + s, pred)


def test_4_reset_input_port_error_disconnects_and_returns_result():
    """드라이버 오류·무응답 뒤 입력 비우기(reset_input)가 TransportError — 예전에는 스레드가 죽고 그 요청의 결과가 오지 않았다."""
    evs, got = [], []
    c, w = _vw(evs)

    def bad_reset():
        raise TransportError("reset_input: 포트 사라짐")
    w.transport.reset_input = bad_reset

    def fmt_err(s):
        raise ValueError("응답 형식")

    def no_resp(s):
        raise ReadTimeout(b"")
    w.submit(Request("write", fmt_err, on_done=got.append, name="fmt"))
    assert _wait(c, lambda: len(got) == 1)
    assert got[0].status is Status.FAIL and got[0].reason == "DEVICE_REJECTED"
    assert any(e.kind == "disconnected" and "입력 비우기 실패" in e.detail for e in evs)
    assert w.running and not w.crashed and w.crashes == 0
    assert _wait(c, lambda: w.connected)                              # 백오프 뒤 다시 연결
    w.submit(Request("read", no_resp, on_done=got.append, name="slow"))
    assert _wait(c, lambda: len(got) == 2)
    assert got[1].status is Status.TIMEOUT and got[1].reason == "DEVICE_NO_RESPONSE"
    assert sum(e.kind == "disconnected" for e in evs) == 2 and w.running
    del w.transport.reset_input                                       # 포트가 돌아옴 — 정상 요청은 다시 OK
    assert _wait(c, lambda: w.connected)
    w.submit(Request("read", lambda s: 7, on_done=got.append, name="ok"))
    assert _wait(c, lambda: len(got) == 3) and got[2].status is Status.OK and got[2].value == 7
    assert not [e for e in evs if e.kind in ("thread_exit", "internal_error")]
    w.stop()
    c.close()


def _break_reset(w, text):
    def boom():
        raise RuntimeError(text)
    w._reset_input = boom


def test_4_unexpected_error_still_returns_inflight_result_dead_worker():
    """예외 처리 중 예상 못 한 오류로 본문이 끝나도 실행 중이던 요청은 LINK_DOWN 결과를 받는다(다시 시작하지 않는 worker)."""
    evs, got = [], []
    c, w = _vw(evs)
    _break_reset(w, "비우기 버그")

    def fmt_err(s):
        raise ValueError("응답 형식")
    w.submit(Request("write", fmt_err, on_done=got.append, name="inflight"))
    assert _wait(c, lambda: bool(got))
    assert got[0].status is Status.LINK_DOWN and "비우기 버그" in got[0].error
    assert "비우기 버그" in w.crashed and not w.running and w.crashes == 1
    ex = [e for e in evs if e.kind == "thread_exit"]
    assert len(ex) == 1 and ex[0].level == "error" and ex[0].code == "INTERNAL_ERROR" and "통신하지 않음" in ex[0].detail
    w.stop()
    c.close()


def test_4_always_on_worker_restarts_with_backoff_and_error_event_each_time():
    evs, got = [], []
    c, w = _vw(evs, restart_on_crash=True, reconnect_start_s=1.0)
    _break_reset(w, "비우기 버그")

    def fmt_err(s):
        raise ValueError("응답 형식")
    t_crash = []
    for n in (1, 2):
        w.submit(Request("write", fmt_err, on_done=got.append, name=f"inflight{n}"))
        assert _wait(c, lambda: len(got) == 2 * n - 1)
        t_crash.append(c.monotonic())
        assert got[-1].status is Status.LINK_DOWN and "비우기 버그" in got[-1].error
        assert not w.crashed and w.running and w.crashes == n
        w.submit(Request("read", lambda s: 1, on_done=got.append, name=f"during{n}"))   # 다시 시작 전 — 통신 끊김
        assert _wait(c, lambda: len(got) == 2 * n)
        assert got[-1].status is Status.LINK_DOWN and not got[-1].error
        assert _wait(c, lambda: w.connected)
    ex = [e for e in evs if e.kind == "thread_exit"]
    assert len(ex) == 2 and all(e.level == "error" and e.code == "INTERNAL_ERROR" for e in ex)
    assert "1번째" in ex[0].detail and "1s 뒤" in ex[0].detail
    assert "2번째" in ex[1].detail and "2s 뒤" in ex[1].detail                         # 백오프가 늘어남
    del w._reset_input
    w.submit(Request("read", lambda s: 9, on_done=got.append, name="after"))
    assert _wait(c, lambda: len(got) == 5) and got[-1].status is Status.OK and got[-1].value == 9
    w.stop()
    c.close()


def test_4_system_always_on_workers_restart_after_crash(tmp_path):
    rig = R.make(tmp_path, chambers=("ch2",))
    assert sorted(rig.workers) and all(w.restart_on_crash for w in rig.workers.values())
    pw = rig.workers["plc"]
    orig = pw._execute
    state = {"armed": False}

    def execute(req):
        if state["armed"]:
            state["armed"] = False
            raise RuntimeError("PLC 본문 버그")
        return orig(req)
    pw._execute = execute
    R.run(rig, lambda: pw.crashes == 1 and pw.ready, max_ticks=60, hooks=[R.at(3, lambda: state.update(armed=True))],
          stop=False)
    assert pw.crashes == 1 and pw.ready and pw.running and not pw.crashed
    rig.stop()
    ev = [e for e in rig.events if e.source == "plc" and e.kind == "thread_exit" and e.level == "error"]
    assert len(ev) == 1 and ev[0].level == "error" and ev[0].code == "INTERNAL_ERROR" and "다시 시작" in ev[0].detail


# ───────────── 5. 죽은 worker 의 not_before ─────────────
def _dead(evs):
    c, w = _vw(evs)
    _break_reset(w, "죽은 worker")

    def fmt_err(s):
        raise ValueError("x")
    w.submit(Request("write", fmt_err, name="kill"))
    assert _wait(c, lambda: bool(w.crashed))
    return c, w


def test_5_dead_worker_returns_link_down_at_not_before():
    evs, got = [], []
    c, w = _dead(evs)
    t0 = c.monotonic()
    w.submit(Request("safety", lambda s: None, not_before=t0 + 2.0, on_done=got.append, name="timer"))
    assert got == []                                               # 바로 돌려주지 않는다
    w.submit(Request("read", lambda s: 1, on_done=got.append, name="now"))
    assert len(got) == 1 and got[0].request.name == "now" and got[0].status is Status.LINK_DOWN
    assert _wait(c, lambda: len(got) == 2)
    assert got[1].request.name == "timer" and got[1].status is Status.LINK_DOWN and got[1].finished >= t0 + 2.0
    w.stop()
    c.close()


class _WPlc:
    """RfPower 가 쓰는 PLC 쓰기 — 진짜 worker 로(가짜 시계·큐 없이)."""

    def __init__(self, w):
        self.worker = w

    def register_decoder(self, *a):
        pass

    def rf_write_w(self, w, rf_ch, source, on_done, kind="write", guard=None):
        self.worker.submit(Request(kind, lambda s: True, on_done=on_done, name=f"rf_write:{w:g}"))

    def rf_enable(self, on, rf_ch, source, on_done, kind="write", not_before=None):
        self.worker.submit(Request(kind, lambda s: True, on_done=on_done, not_before=not_before, name="rf_enable"))


def test_5_rf_rampdown_and_zero_retry_on_dead_plc_worker_end_with_warning():
    """죽은 PLC worker 위 RF 정지 — 예전에는 즉시 LINK_DOWN 이 not_before 를 무시해 램프 타이머·0 W 재시도가 동기 재귀
    (RecursionError)로 끊겼다. 지금은 시각대로 재시도하다 POWER_OFF_ZERO_DEADLINE_S 뒤 출력 OFF 미확인 경고."""
    evs = []
    c, w = _dead(evs)
    rev = []
    cfg = dict(G.BASE, **G.OFF, CHAMBER_RF_CONT_RAMPDOWN_INTERVAL_MS=100, RF_RAMP_STEP=5.0)
    rf = G.RF.RfPower(c, _WPlc(w), cfg, True, on_event=rev.append, mode="ch2")
    rf.running, rf.enabled, rf.last_sent, rf.current_step, rf.state = True, True, 30.0, 30.0, "MAINTAINING"
    got = []
    rf.stop(on_done=got.append)
    assert _wait(c, lambda: bool(got), 60.0)
    assert got == ["POWER_OFF_UNCONFIRMED"] and rf.output_off_unconfirmed and not rf.ramping_down
    msgs = [e.detail for e in rev if e.kind == "status"]
    assert sum("Ramp-Down step" in m for m in msgs) == 6                  # 30 → 0 W 다섯 걸음 + 끝(0 W)까지 끊기지 않음
    pf = [e for e in rev if e.kind == "power_off_failed"]
    assert len(pf) == 1 and pf[0].reason == "POWER_OFF_UNCONFIRMED" and "출력 상태 미확인" in pf[0].detail
    n = int(pf[0].detail.split("초, ")[1].split("회")[0])
    assert n >= 15                                                         # 0.5 s 간격으로 10 s 동안 다시 시도
    assert not [e for e in evs if e.kind == "internal_error"]              # 재귀 오류가 콜백 오류로 삼켜지지 않음
    w.stop()
    c.close()
