"""수정 검증에서 나온 결함 고침 시험(2026-12-17 — D450~).

1. RF 연속 ramp-down 중 start() 는 STATE_NOT_ALLOWED 로 거부(공정 단계는 E707), 하강은 끝까지(0 W·SET OFF).
2. RF retarget 은 켜진 REF 감시를 끄지 않는다(목표를 Blind 임계 위로 올려도 REF 대기·비율 한계 B 가 남음). Ref.p 대기 중 retarget 은
   거부 — 공정 중 값 바꾸기는 ADJUST_NOT_APPLICABLE.
4. worker: 예외 처리 안의 입력 비우기가 포트 오류를 내도 스레드가 죽지 않고 끊고 재연결, 실행 중 요청은 어떤 경우에도 결과를 받는다.
   상시 worker(restart_on_crash)는 본문이 오류로 끝나면 매번 error 사건 + 백오프 뒤 다시 시작.
5. 죽은 worker 는 not_before 가 있는 요청을 그 시각에 LINK_DOWN 으로 돌려준다 — RF 정지 램프·ZeroThenOff 재시도가 동기 재귀로
   끊기지 않고 끝까지 가서 출력 OFF 미확인 경고(power_off_failed)를 낸다.
6. INTERNAL_ERROR 사건은 같은 곳·같은 예외 종류별로 첫 번째만 바로, 그 뒤 60 s 묶음. 작업 스레드 끝(thread_exit)은 늘 낸다.
   1초 행이 S37 한도 동안 연속으로 만들어지지 않으면 S37 과 같게 전원을 켠 공정을 멈춘다(TICK_ROW_LOST).
7. 쓰기 실패 알림(E908)이 공정 로그(proc-chN)·PC 로그·TSP·로봇 CSV writer 에도 붙고, v1 형식 출력이 안에서 삼키는 실패도
   출력마다 notice(처음·계속 60 s 마다·다시 됨)로 — 매 행 로그 대신.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace as NS

from v2.common.clock import VirtualClock
from v2.common.commands import Source
from v2.common.recorder import ErrorThrottle
from v2.common.simdev import LineDevice
from v2.common.transport import ReadTimeout, SimTransport, TransportError
from v2.common.worker import Request, Result, Status, Worker, WorkerEvent
from v2.ch12.outputs.base import QueueWriter
from v2.ch12.safety import Ch12Safety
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


# ───────────── 6. 내부 오류 묶음·1초 행 끊김 ─────────────
def test_6_error_throttle_first_now_then_60s_batch():
    t = [0.0]
    th = ErrorThrottle(60.0, lambda: t[0])
    assert th.hit(("a", "ValueError"), "x1") == "x1"
    assert th.hit(("b", "ValueError"), "y1") == "y1"                 # 다른 곳 — 바로
    assert th.hit(("a", "KeyError"), "k1") == "k1"                   # 다른 예외 종류 — 바로
    for i in range(5):
        t[0] += 1.0
        assert th.hit(("a", "ValueError"), f"x{i + 2}") is None
    assert th.due() == []
    t[0] = 60.0
    assert th.due() == [(("a", "ValueError"), "같은 오류 5건 더(지난 60 s 묶음) — 마지막: x6")]
    assert th.due() == []                                             # 낸 뒤에는 다시 묶음 시간
    t[0] = 61.0
    assert th.hit(("a", "ValueError"), "x7") is None
    t[0] = 120.0
    assert th.hit(("a", "ValueError"), "x8") == "같은 오류 2건 더(지난 60 s 묶음) — 마지막: x8"
    assert th.total == 10 and th.held == 6


class _BadTick:
    """1초 tick 마다 예외 — 10번째는 다른 종류."""

    def __init__(self):
        self.n = 0

    def on_tick_start(self, t):
        self.n += 1
        if self.n == 10:
            raise KeyError("다른 종류")
        raise ValueError(f"틱 버그 {self.n}")


def test_6_system_internal_error_same_place_same_type_batched(tmp_path):
    rig = R.make(tmp_path, chambers=())
    bad = _BadTick()
    rig.register_engine("bad", bad)
    R.run(rig, lambda: bad.n >= 130, max_ticks=200)
    ev = [e.detail for e in rig.events if e.kind == "internal_error" and e.source == "engine:bad"]
    assert len(ev) == 4, ev
    assert ev[0] == "ValueError('틱 버그 1')" and ev[1] == "KeyError('다른 종류')"
    assert ev[2].startswith("같은 오류 58건 더(지난 60 s 묶음) — 마지막: ValueError(")      # 2~60번째(10번째 빼고)
    assert ev[3].startswith("같은 오류 60건 더(지난 60 s 묶음) — 마지막: ValueError(")
    assert rig.internal_errors >= 130                                  # 세기는 모두


def test_6_worker_callback_errors_batched_by_place_and_thread_exit_always(tmp_path):
    rig = R.make(tmp_path, chambers=())
    on = rig._ev_for("plc")
    for i in range(3):
        on(WorkerEvent("plc", "internal_error", f"plc:x#{i} 결과 콜백 오류: ValueError('{i}')", 0.0, "INTERNAL_ERROR",
                       "error", "on_done:plc:x##:ValueError"))
    on(WorkerEvent("plc", "internal_error", "plc:y 결과 콜백 오류: ValueError('a')", 0.0, "INTERNAL_ERROR", "error",
                   "on_done:plc:y:ValueError"))
    for i in range(2):
        on(WorkerEvent("plc", "thread_exit", f"작업 스레드가 오류로 끝남({i + 1}번째)", 0.0, "INTERNAL_ERROR", "error"))
    ie = [e.detail for e in rig.events if e.source == "plc" and e.kind == "internal_error"]
    assert ie == ["plc:x#0 결과 콜백 오류: ValueError('0')", "plc:y 결과 콜백 오류: ValueError('a')"]
    assert len([e for e in rig.events if e.source == "plc" and e.kind == "thread_exit"]) == 2


def test_6_worker_result_callback_key_ignores_values():
    evs = []
    c, w = _vw(evs)

    def bad(res):
        raise ValueError("받는 쪽 버그")
    for v in (1.5, 22.0):
        w.submit(Request("write", lambda s: 1, on_done=bad, name=f"plc:ch2.rf:rf_write={v}"))
    assert _wait(c, lambda: len([e for e in evs if e.kind == "internal_error"]) == 2)
    keys = {e.key for e in evs if e.kind == "internal_error"}
    assert keys == {"on_done:plc:ch#.rf:rf_write=#:ValueError"}
    w.stop()
    c.close()


class _Clk:
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def wall(self):
        return 1_760_000_000.0 + self.t


class _Eng:
    def __init__(self, armed=True):
        self.runner = NS(is_running=True, shutdown=False, failed=False, stop_requested=False,
                         trace=[(0.0, 5, "RF_PULSE_START", "RF Pulse 설정 및 ON", False)] if armed else
                         [(0.0, 1, "MFC_CMD", "Ch1(AR) Flow Off", False)])
        self.aborts = []
        self.busy = True

    def abort(self, code, detail="", source="SAFETY"):
        self.aborts.append((code, detail))
        self.runner.failed = True


def _fake_sys(cfg):
    s = NS(clock=_Clk(), cfg=dict(cfg), policy=NS(device_writes=True), emitted=[],
           plc=NS(worker=NS(connected=True)), mfc={"ch1": NS(worker=NS(connected=True)), "ch2": NS(worker=NS(connected=True))},
           rf={"ch2": None, "pc": None}, dc={1: None, 2: None})
    s.emit = lambda *a, **k: s.emitted.append((a, k))
    return s


def test_6_missing_rows_for_s37_limit_abort_powered_process_only():
    from v2.ch12 import snapshot_fields as SF
    s = _fake_sys({"PLC_COMM_LOSS_ABORT_SEC": 15.0, "MFC_COMM_LOSS_ABORT_SEC": 30.0})
    e1, e2 = _Eng(armed=True), _Eng(armed=False)
    sf = Ch12Safety(s, {"ch1": e1, "ch2": e2})
    for _ in range(3):
        s.clock.t += 1.0
        sf.on_row(SF.RowView({"plc.q": "ok", "ch1.mfc.q": "ok", "ch2.mfc.q": "ok"}))
    for _ in range(14):                                       # 마지막 행부터 14 s — 아직
        s.clock.t += 1.0
        sf.on_missing_row()
    assert e1.aborts == [] and not [e for e in sf.events if e.rule == "S37"]
    s.clock.t += 1.0
    sf.on_missing_row()                                       # 15 s — S37 한도(PLC 15·MFC 30 중 작은 것)
    assert [c for c, _ in e1.aborts] == ["TICK_ROW_LOST"] and e2.aborts == []      # 전원 켜기 전 공정은 그대로
    ev = [(e.kind, e.code, e.level) for e in sf.events if e.rule == "S37"]
    assert ev == [("fired", "TICK_ROW_LOST", "warn")]
    assert "1초 기록 행이 15 s 동안 만들어지지 않아" in e1.aborts[0][1]
    for _ in range(5):
        s.clock.t += 1.0
        sf.on_missing_row()
    assert len(e1.aborts) == 1                                # 판정 구간마다 한 번


def test_6_missing_rows_zero_limits_is_off():
    s = _fake_sys({"PLC_COMM_LOSS_ABORT_SEC": 0.0, "MFC_COMM_LOSS_ABORT_SEC": 0.0})
    e1 = _Eng()
    sf = Ch12Safety(s, {"ch1": e1})
    for _ in range(100):
        s.clock.t += 1.0
        sf.on_missing_row()
    assert e1.aborts == []


def test_6_full_rig_row_close_error_aborts_like_s37(tmp_path):
    c = VirtualClock(start_wall=1_760_000_000.0)
    c.register()
    from v2.ch12.sim.rig import Ch12FullRig
    rig = Ch12FullRig(c, Path(tmp_path), cfg={"CAMERA_MIN_FREE_GB": 0.0, "PLC_COMM_LOSS_ABORT_SEC": 8.0},
                      robot_api=False)
    try:
        assert rig.start()
        rig.loop.run(20)
        S = rig.sims
        row = {"Process_name": "ROWS", "base_pressure": "7.00E-06", "working_pressure": "2", "Ar": "T", "Ar_flow": "20",
               "shutter_delay": "0.1", "process_time": "5", "main_shutter": "T", "use_dc_power": "T", "dc_power": "100",
               "gun1": "T"}
        assert rig.command("RECIPE_LOAD", {"ch": 2, "rows": [row], "name": "rows"}, source=Source.WEB).ok
        assert rig.command("PROCESS_START", {"ch": 2}, source=Source.WEB).ok
        for _ in range(900):
            rig.loop.run(1)
            if S["plc"].out_w[0] > 1.0:
                break
        rig.loop.run(3)
        assert S["plc"].out_w[0] > 1.0
        orig = rig.bus.close

        def broken(t, extra):
            raise RuntimeError("행 닫기 버그")
        rig.bus.close = broken
        t0 = c.monotonic()
        fired = None
        for _ in range(30):
            rig.loop.run(1)
            if [e for e in rig.safety.events if e.rule == "S37" and e.code == "TICK_ROW_LOST"]:
                fired = c.monotonic()
                break
        assert fired is not None and 7.0 <= fired - t0 <= 10.0
        rig.bus.close = orig                                    # 행이 돌아오면 정지 순서가 끝까지
        for _ in range(120):
            rig.loop.run(1)
            if [e for e in rig.events if e.kind == "run_end"]:
                break
        ends = [e for e in rig.events if e.kind == "run_end"]
        assert ends and ends[-1].code == "TICK_ROW_LOST"
        ie = [e for e in rig.events if e.kind == "internal_error" and e.source == "snapshot_bus.close"]
        assert len(ie) == 1                                     # 매초 같은 오류는 묶음(D455)
        assert rig.loop.no_rows >= 7
    finally:
        rig.stop()
        c.close()


# ───────────── 7. 쓰기 실패 알림(E908) ─────────────
def test_7_writers_of_process_pc_tsp_robot_have_e908_notice(tmp_path):
    c = VirtualClock(start_wall=1_760_000_000.0)
    c.register()
    from v2.ch12.sim.rig import Ch12FullRig
    rig = Ch12FullRig(c, Path(tmp_path), cfg={"CAMERA_MIN_FREE_GB": 0.0}, robot_api=False)
    try:
        asm = rig.engines["assembly"]
        writers = {"proc.ch1": rig.engines["proc.ch1"].writer, "proc.ch2": rig.engines["proc.ch2"].writer,
                   "pc": rig.engines["pc"].run_log.writer, "tsp": rig.engines["tsp"].txt.writer}
        if getattr(asm, "robot_csv", None) is not None:
            writers["robot"] = asm.robot_csv.writer
        assert all(w.notice.notify is not None for w in writers.values()), writers
        for name, w in writers.items():
            w.notice.fail("시험 실패")
        got = [e for e in rig.events if e.kind == "write_failed"]
        assert len(got) >= 3 and all(e.code == "E908" and e.source == "outputs" for e in got)
        assert {"기록 출력(proc-ch1) 쓰기 실패: 시험 실패", "기록 출력(proc-ch2) 쓰기 실패: 시험 실패",
                "기록 출력(pc-runlog) 쓰기 실패: 시험 실패"} <= {e.detail for e in got}
    finally:
        rig.stop()
        c.close()


class _FailingApp:
    def __init__(self):
        self.fail = True
        self.rows = []
        self.current_path = None

    def append_row(self, dt=None, header=None, row=None):
        if self.fail:
            raise OSError("디스크")
        self.rows.append(row)

    def consume_switched_flag(self):
        return False

    def close(self):
        pass


def _notes(w):
    got = []
    w.notice.notify = lambda kind, text, level: got.append((kind, text, level))
    return got


def test_7_plc_coil_and_mfc_state_swallowed_failures_go_to_notice_not_every_row_log(tmp_path):
    from datetime import datetime
    from v2.ch12.outputs.mfc_state_csv import MfcStateCsv
    from v2.ch12.outputs.plc_coil_csv import PlcCoilCsv
    w = QueueWriter("t")
    got = _notes(w)
    logs = []
    cfg = {"LOG_ROOT": str(tmp_path), "LOCAL_FALLBACK_ROOT": str(tmp_path / "fb")}
    coil = PlcCoilCsv(cfg, writer=w, log=logs.append, coil_keys=["A"], reg_keys=[])
    coil.appender = _FailingApp()
    ts = datetime(2026, 12, 17, 10, 0, 0)
    for i in range(5):
        coil._append(ts, float(i), ["x"])
    assert not [m for m in logs if "write failed" in m]                   # 매 행 로그 없음
    assert coil.stats["write_failed"] == 5
    mfc = MfcStateCsv(cfg, writer=w, log=logs.append)
    app = _FailingApp()
    mfc._apps = {"ch1": app}
    for _ in range(4):
        mfc._append("ch1", ts, ["a", "b", "c"])
    assert not [m for m in logs if "기록 실패" in m]
    assert [k for k, _, _ in got] == ["write_failed", "write_failed"]        # 출력마다 처음 한 번
    assert got[0][1].startswith("기록 출력(plc-coil-csv) 쓰기 실패: PLC COIL LOG write failed: OSError")
    assert got[1][1].startswith("기록 출력(mfc-state-csv) 쓰기 실패: CH1 MFC 상태 CSV 기록 실패: OSError")
    coil.appender.fail = False
    coil._append(ts, 9.0, ["y"])                                         # 다시 됨 — 그 출력만
    assert got[-1][0] == "write_recovered" and "plc-coil-csv" in got[-1][1] and "5건" in got[-1][1]
    assert coil.fail_notice.failing is False and mfc.fail_notice.failing is True
    w.stop()


def test_7_device_timing_heater_thickness_process_txt_notice(tmp_path):
    from datetime import datetime
    from v2.ch12.outputs.device_timing_csv import DeviceTimingCsv
    from v2.ch12.outputs.heater_csv import HeaterCsv
    from v2.ch12.outputs.thickness_csv import ThicknessFile
    w = QueueWriter("t")
    got = _notes(w)
    logs, warns = [], []
    cfg = {"LOG_ROOT": str(tmp_path), "LOCAL_FALLBACK_ROOT": str(tmp_path / "fb")}
    dt = DeviceTimingCsv(cfg, writer=w, log=logs.append)
    dt.cfg = dict(cfg)
    import v2.ch12.outputs.device_timing_csv as DTM
    orig_open = DTM.open if hasattr(DTM, "open") else None

    def bad_open(*a, **k):
        raise OSError("디스크")
    DTM.open = bad_open
    try:
        rows = [dict(device="plc", cmd="read", count=1, min_ms=1.0, avg_ms=1.0, max_ms=1.0, p95_ms=1.0, timeouts=0)]
        for _ in range(3):
            dt._append(datetime(2026, 12, 17, 10, 0, 0), rows)
    finally:
        if orig_open is None:
            del DTM.open
        else:
            DTM.open = orig_open
    assert not logs and [k for k, _, _ in got].count("write_failed") == 1
    assert "device-timing-csv" in got[-1][1] and "장비 응답 시간 CSV 기록 실패" in got[-1][1]
    h = HeaterCsv(cfg, writer=w, warn=warns.append)
    h._app = _FailingApp()
    h._ensure = lambda: h._app
    for _ in range(3):
        h._do_write(datetime(2026, 12, 17, 10, 0, 0), ["r"])
    assert len(warns) == 1 and warns[0].startswith("히터 CSV 기록 실패(이후 경고 생략)")     # v1 경고 1회는 그대로
    assert "heater-csv" in got[-1][1] and got[-1][0] == "write_failed"
    h._app.fail = False
    h._do_write(datetime(2026, 12, 17, 10, 0, 1), ["r"])
    assert got[-1][0] == "write_recovered" and "heater-csv" in got[-1][1]
    tf_notice = w.notice_for("thickness-csv-ch1")
    tf = ThicknessFile("", 1, tmp_path / "thk", warns.append, lambda: 0.0, notice=tf_notice)

    class _BadWriter:
        def writerow(self, r):
            raise OSError("디스크")
    tf._fp, tf._writer, tf._day = open(tmp_path / "x.csv", "w"), _BadWriter(), "20261217"
    tf.write_row({}, datetime(2026, 12, 17, 10, 0, 0), 0.0)
    assert got[-1][0] == "write_failed" and "thickness-csv-ch1" in got[-1][1] and "두께 기록 CSV 쓰기 실패" in got[-1][1]
    w.stop()


# ───────────── 8. 히터 종료 결과 — on_done(ok), '인자 없음 = 성공' 없음 ─────────────
def _heater_on():
    from v2.ch12.sim.heater_rig import FastHeaterRig
    r = FastHeaterRig()
    r.run(3)
    assert r.call(r.eng.turn_on, 150.0)[0]
    r.run(3)
    return r


def test_8_heater_shutdown_reports_success_or_failure():
    from v2.ch12.sim.heater_rig import FastHeaterRig
    ok = []
    r = _heater_on()
    r.eng.shutdown(on_done=ok.append)                                          # RUN=0 쓰기 성공
    assert ok == [True] and not r.plc.M[640]
    bad = []
    r = _heater_on()
    r.plc.connected = False                                                    # 링크 없음 — 보내지 못함
    r.eng.shutdown(on_done=bad.append)
    assert bad == [False]
    bad = []
    r = _heater_on()
    r.plc.fail_writes = True                                                   # 보냈지만 쓰기 실패
    r.eng.shutdown(on_done=bad.append)
    assert bad == [False] and r.plc.M[640] and r.log_texts("⚠ 종료 시 히터 OFF 실패")
    idle = []
    r = FastHeaterRig()
    r.run(3)
    r.plc.connected = False                                                    # RUN 이 아니면 끌 것이 없음 = 꺼져 있음
    r.eng.shutdown(on_done=idle.append)
    assert idle == [True]


class _OffHeater:
    def __init__(self, ok):
        self.ok, self.calls = ok, 0

    def shutdown(self, on_done=None):
        self.calls += 1
        on_done(self.ok)


def test_8_power_off_only_counts_heater_failure_as_unconfirmed(tmp_path):
    from v2.tests.test_safety import done as sdone, make as smake
    rig = smake(tmp_path)
    try:
        rig.loop.run(2)
        rig.safety.heater = h = _OffHeater(False)
        res = rig.safety.power_off_only("PROGRAM_EXIT")
        assert h.calls == 1 and "히터 RUN=0" in res["failed"] and "히터 RUN=0" not in res["done"], res
        rel = [x for x in rig.safety.events if x.kind == "released" and x.rule == "S32"]
        assert rel[-1].level == "warn" and "히터 RUN=0" in rel[-1].detail
    finally:
        sdone(rig)


def test_8_resume_power_off_only_heater_result(tmp_path, monkeypatch):
    from v2.ch12 import journal as J, resume as RS
    from v2.tests.test_safety import done as sdone, make as smake
    rig = smake(tmp_path)
    try:
        rig.loop.run(2)
        for ok, key in ((False, "failed"), (True, "done")):
            h = _OffHeater(ok)
            monkeypatch.setattr(J, "heater_of", lambda s, h=h: h)
            res = RS.power_off_only(rig, "TEST", 0.0, heater=True, plc_idx=[], pulses=False, drivers=[])
            assert res[key] == ["히터 RUN=0"] and res["pending"] == [], res
    finally:
        sdone(rig)


# ───────────── 9. 재시작 판단 오류 — 부분별 _fallback 을 따로, 실패한 부분은 새 시작을 계속 막음 ─────────────
def _resumer(monkeypatch, parts, bad):
    from v2.ch12 import journal as J, resume as RS
    ev, released = [], []
    engs = {J.ENGINE_OF[p]: NS(_restart_pending=True) for p in parts}
    sysm = NS(clock=NS(notify=lambda: None, monotonic=lambda: 0.0), cfg={}, engine=engs.get, row_listeners=[],
              emit=lambda src, kind, text, **k: ev.append((src, kind, text, k.get("level"), k.get("code"))))
    jr = NS(release=released.append)
    m = RS.ResumeManager(sysm, jr)
    m.active = {p: {"run_id": f"R-{p}", "state": {}} for p in parts}
    monkeypatch.setattr(RS, "part_power", lambda s, part, resumed=(), gas_idx=None: {"plc_idx": [part]})

    def off(s, why, **k):
        if k["plc_idx"][0] in bad:
            raise RuntimeError("시험 — 비상 끄기 오류")
        return {"done": ["x"], "failed": [], "pending": []}
    monkeypatch.setattr(RS, "power_off_only", off)
    monkeypatch.setattr(m, "_tsp_off", lambda: None)
    return m, engs, ev, released


def test_9_judgement_error_fallback_each_part_failed_part_stays_pending(monkeypatch):
    m, engs, ev, released = _resumer(monkeypatch, ("ch1", "ch2", "pc"), bad={"ch1"})

    def boom():
        raise RuntimeError("시험 — 판단 오류")
    m._run = boom
    m.run()
    assert m.done and "판단 오류" in m.error
    assert set(m.failed) == {"ch1"} and "비상 끄기 오류" in m.failed["ch1"]
    assert m.decisions["ch1"]["result"] == "fallback_failed" and m.decisions["ch1"]["error"]
    assert m.decisions["ch2"]["result"] == m.decisions["pc"]["result"] == "fallback"            # ch1 실패가 뒤 부분을 막지 않음
    assert m.decisions["ch2"]["power_off"]["done"] == ["x"]
    assert sorted(released) == ["ch2", "pc"]                                                   # 실패한 ch1 저널은 그대로
    assert engs["proc.ch1"]._restart_pending is True                                          # 새 시작 계속 거부
    assert engs["proc.ch2"]._restart_pending is False and engs["pc"]._restart_pending is False
    errs = [x for x in ev if x[1] == "internal_error"]
    assert len(errs) == 1 and errs[0][0] == "engine:ch1" and errs[0][3] == "error" and errs[0][4] == "INTERNAL_ERROR"
    assert "재시작 정리 실패" in errs[0][2] and "프로그램을 다시 켜십시오" in errs[0][2]
    ends = {x[0]: x[2] for x in ev if x[1] == "run_end"}
    assert set(ends) == {"engine:ch1", "engine:ch2", "engine:pc"} and "정리 실패" in ends["engine:ch1"]


def test_9_fallback_failure_inside_judgement_does_not_stop_other_parts(monkeypatch):
    """_chamber 안의 _fallback(엔진 없음)이 실패해도 run 은 계속 — 다음 부분(ch2)을 판단한다."""
    m, engs, ev, released = _resumer(monkeypatch, ("ch1", "ch2"), bad={"ch1"})
    seen = []

    def run_():
        for ch in ("ch1", "ch2"):
            seen.append(ch)
            m._fallback(ch, "엔진 없음")
    m._run = run_
    m.run()
    assert seen == ["ch1", "ch2"] and m.error is None
    assert set(m.failed) == {"ch1"} and m.decisions["ch2"]["result"] == "fallback"
    assert released == ["ch2"] and engs["proc.ch1"]._restart_pending and not engs["proc.ch2"]._restart_pending


def test_9_real_rig_fallback_failure_keeps_restart_pending_and_journal(tmp_path, monkeypatch):
    from v2.ch12 import resume as RS
    from v2.tests import test_resume as TR
    rig, e = TR.start_run(tmp_path, "ch1")
    TR.kill_at_block(rig, e, "main", 5.0)

    def boom(rig2):
        def raise_(*a, **k):
            raise RuntimeError("시험 — 이어가기 중 예외")
        rig2.eng["ch1"].resume_from = raise_

        def off(*a, **k):
            raise RuntimeError("시험 — 비상 끄기 오류")
        monkeypatch.setattr(RS, "power_off_only", off)
    rig2, e2, dec = TR.revive(tmp_path, rig, 2.0, to_end=False, before_start=boom)
    try:
        assert dec["result"] == "fallback_failed" and "비상 끄기 오류" in rig2.resumer.failed["ch1"]
        TR.RR.drive(rig2, lambda: False, 3)
        assert e2._restart_pending and e2.start_guard() == "RESTART_PENDING"
        rig2.journal.flush()
        assert TR.journal_of(tmp_path, "ch1").get("resume_pending") is True                 # 다음 시작이 다시 판단
        errs = [x for x in rig2.events if x.code == "INTERNAL_ERROR" and x.source == "engine:ch1"]
        assert errs and "재시작 정리 실패" in errs[0].detail
    finally:
        TR.RR.finish(rig2)


# ───────────── 10. power_on 블록 설명 = 실제 켜는 순서(RF 연속 먼저) ─────────────
def test_10_power_on_block_text_follows_power_on_steps_order():
    from v2.ch12 import blocks as BK, process_steps as PS
    from v2.tests.test_blocks import CFG
    d = next(b for b in BK.BLOCK_DEFS if b.type == "power_on")
    sc = PS.step_cfg(CFG, 2)
    for kw in (dict(rf=100.0, dc=100.0, dc2=50.0, dcp=80.0),                 # RF 연속 + DC 계열
               dict(dc=100.0, dc2=50.0, dcp=80.0, rfp=60.0)):                 # RF Pulse(RF 연속 없음 — 레시피 검사가 같이 못 쓰게 함)
        acts = [s.action for s in PS.power_on_steps(sc, **kw) if s.action != "PLC_CMD"]
        pos = [d.steps.index(a) for a in acts]
        assert pos == sorted(pos), (acts, d.steps)
    assert d.steps.index("RF_POWER_SET") < d.steps.index("DC_POWER_SET") < d.steps.index("RF_PULSE_START")
    assert d.steps.index("SW_POWER_SELECT OFF") < d.steps.index("RF_POWER_SET")
    assert d.steps.index("SW_POWER_SELECT ON") < d.steps.index("RF_PULSE_START")
