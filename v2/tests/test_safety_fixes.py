"""검토에서 나온 안전 결함 고침 시험(2026-12-15 — v1 main da1986e 맞추기와 같이).

a. 공정 끝 정리(cleanup_devices)가 DC1·DC2·RF 연속 끄기를 보내고 결과를 기다린다 — 미확인이면 '⚠ 정리 중 … 출력 OFF 미확인'.
b. DC·RF 연속 SET ON 이 실패하면 그 단계를 실패로(예전: 목표 도달을 끝없이 기다림).
c. worker 콜백(on_done·on_event) 예외 → INTERNAL_ERROR 사건, 스레드 끝 → connected=False·thread_exit 사건,
   1초 tick(묶기 시작·추가 열·PLC on_tick) 예외 → INTERNAL_ERROR 사건으로 남기고 tick 은 계속, 시작 때 시스템 로그.
d. 웹 명령 잠금·STOP 바로 실행·종료 표시 순서는 test_uplink·test_shutdown 에.
e. 로드락 CH1 IG 대기 = CH1 스퍼터 러너가 돌고 스텝이 None·IG_CMD(v1 _ch1_is_waiting_ig).
f. 재시작 뒤 이어가기 판단 중 — 로봇에게 running, busy 검사·START 는 E205.
g. 재시작 정리 _fallback(그 부분만 끄고 가스 닫기)은 test_resume 에, 여기서는 끄기 결과 세기만.
h. 둘로 나뉜 메인의 남은 시간 조정은 test_process_free_control 에.
i. S32 즉시 끄기가 돌던 ramp-down 사슬을 멈춤, 파워만 끄기가 실패·결과 없음을 '끝남'으로 세지 않음,
   1초 기록·v1 출력 쓰기 실패 → E908 사건(처음·계속·다시 됨).
"""
from __future__ import annotations

from v2.common.clock import VirtualClock
from v2.common.simdev import LineDevice
from v2.common.snapshot import DeviceBlock, FieldDef, FType
from v2.common.snapshot_bus import SnapshotBus, Source, TickLoop
from v2.common.transport import SimTransport
from v2.common.worker import Request, Result, Status, Worker
from v2.tests import proc_rig as R

BOOST = dict(base_pressure=7e-6, working_pressure=2.0, process_time=0.1, shutter_delay=0.1, use_ar=True, ar_flow=20,
             use_dc_power=True, dc_power=100, use_rf_power=True, rf_power=80, use_ms=True, use_g1=True, use_g2=True)


def _fail_res(why: str = "rejected") -> Result:
    return Result(Request("write", lambda s: None), Status.REJECTED, reason="DEVICE_REJECTED", error=why)


def _boost(tmp_path, patch=None, max_ticks=1500, cfg=None, until=None):
    rig = R.make(tmp_path, cfg=cfg, sp=(3.0, 2.0), chambers=("ch2",))
    e = rig.eng["ch2"]
    if patch:
        patch(rig, e)
    R.run(rig, until(e) if until else R.idle(e), max_ticks=max_ticks,
          hooks=[R.at(2, lambda: e.start(params=dict(BOOST, process_note="boost"), owner="local", source="local"))])
    return rig, e


FAST_RAMP = {"RF_RAMP_STEP": 20.0}       # RF ramp-down 80 W → 4 단계(정리 대기 한도 15 s 안에 끝남)


# ───────────── b. SET ON 실패 → 단계 실패 ─────────────
def test_rf_set_on_failure_fails_step(tmp_path):
    def patch(rig, e):
        plc = e.actions.rf.plc
        orig = plc.rf_enable

        def rf_enable(on, *a, on_done=None, **kw):
            if on:
                on_done(_fail_res())
                return
            return orig(on, *a, on_done=on_done, **kw)
        plc.rf_enable = rf_enable
    rig, e = _boost(tmp_path, patch)
    assert R.ends(e) == [("error", "E707")], R.logs(e)[-20:]
    assert R.has_log(e, "RF SET ON 실패")
    assert R.has_log(e, "RF SET ON 시작 실패(DEVICE_REJECTED) — 목표 출력에 도달할 수 없음")
    acts = [a for _t, _i, a, _m, sd in e.traces[-1] if not sd]
    assert acts[-1] == "RF_POWER_SET" and "DC_POWER_SET" not in acts       # RF 가 먼저(fb7069b) — DC 는 켜지 않음


def test_dc_set_on_failure_fails_step(tmp_path):
    def patch(rig, e):
        dc1 = e.actions.dc.get(1)
        plc, idx = dc1.plc, dc1.u["set_idx"]
        orig = plc.power_enable

        def power_enable(on, *a, family=None, on_done=None, **kw):
            if on and family == "DCV" and kw.get("set_idx") == idx:          # RF 도 DCV SET 묶음을 쓴다(다른 번호)
                on_done(_fail_res())
                return
            return orig(on, *a, family=family, on_done=on_done, **kw)
        plc.power_enable = power_enable
    rig, e = _boost(tmp_path, patch)
    assert R.ends(e) == [("error", "E701")], R.logs(e)[-20:]
    assert R.has_log(e, "DCV SET ON 실패") and R.has_log(e, "DC1 SET ON 시작 실패(DEVICE_REJECTED)")
    sd = [a for _t, _i, a, _m, s in e.traces[-1] if s]
    assert "RF_POWER_STOP" in sd                                           # 켜 둔 RF 는 종료 절차가 끈다


# ───────────── a. 정리 때 연속 전원 끄기 ─────────────
def _skip_rf_stop(rig, e):
    """종료 절차의 RF 끄기를 '끈 것처럼' 넘긴다(드라이버는 켜진 채) — 정리 안전망이 꺼야 한다."""
    e.actions._a_rf_power_stop = lambda step: e.actions._match("RF_OFF")


def test_cleanup_turns_off_rf_left_on(tmp_path):
    rig, e = _boost(tmp_path, _skip_rf_stop, max_ticks=4000, cfg=FAST_RAMP)
    assert R.ends(e) == [("done", None)], R.logs(e)[-20:]
    rf = e.actions.rf
    assert not rf.running and not rf.ramping_down and not rf.enabled and rf.last_sent == 0.0
    lines = R.logs(e)
    i = max(k for k, l in enumerate(lines) if "정지 신호 수신됨." in l)
    assert any("RF 파워 ramp-down 완료" in l for l in lines[i:])
    assert not R.has_log(e, "정리 중 RF Power 출력 OFF 미확인") and not R.has_log(e, "device cleanup timeout")


def test_cleanup_timeout_15s_warns_and_leaves_rampdown_running(tmp_path):
    """v1 cleanup_timeout_s 15 s — 넘기면 timeout 줄·미확인 경고, 진행 중인 ramp-down 은 취소하지 않고 끝까지(0 W·SET OFF)."""
    rig, e = _boost(tmp_path, _skip_rf_stop, max_ticks=4000,
                    until=lambda e: (lambda: not e.busy and not e.actions.rf.ramping_down))
    assert R.ends(e) == [("done", None)], R.logs(e)[-20:]
    assert R.has_log(e, "⚠ device cleanup timeout: ['RF Power']")
    assert R.has_log(e, "⚠ 정리 중 RF Power 출력 OFF 미확인 — 장비 출력 상태 확인 필요")
    rf = e.actions.rf
    assert not rf.ramping_down and not rf.enabled and rf.last_sent == 0.0              # 정리가 끝난 뒤에도 끝까지 끔


def test_cleanup_warns_when_rf_off_unconfirmed(tmp_path):
    def patch(rig, e):
        _skip_rf_stop(rig, e)
        rf = e.actions.rf
        orig = rf._finish_power_off
        rf._finish_power_off = lambda cb: cb(False)                         # 0 W 확인 실패(미확인)
        rf._orig_finish = orig
    rig, e = _boost(tmp_path, patch, max_ticks=4000)
    assert R.ends(e) == [("done", None)], R.logs(e)[-20:]
    assert R.has_log(e, "⚠ 정리 중 RF Power 출력 OFF 미확인 — 장비 출력 상태 확인 필요")


def test_cleanup_skips_power_already_off(tmp_path):
    """종료 절차가 정상으로 끈 장비에는 정리 때 다시 보내지 않는다(정지 신호 줄은 종료 절차의 한 번뿐)."""
    rig, e = _boost(tmp_path)
    assert R.ends(e) == [("done", None)]
    lines = R.logs(e)
    assert sum("정지 신호 수신됨." in l for l in lines) == 1
    assert sum("DC 파워 ramp-down 시작" in l for l in lines) == 1
    assert not R.has_log(e, "출력 OFF 미확인")


# ───────────── c. worker 콜백·스레드 끝 ─────────────
def _vworker(events, **kw):
    c = VirtualClock(start_wall=1_760_000_000.0)
    c.register()
    w = Worker("dev", SimTransport(c, LineDevice("dev", {"x": 1})), on_event=events.append, **kw)
    return c, w


def _done_in(c, pred, s=5.0) -> bool:
    return c.wait_until(c.monotonic() + s, pred)


def test_worker_on_done_exception_is_internal_error_and_thread_lives():
    evs, got = [], []
    c, w = _vworker(evs)
    with c.hold():
        w.start()

    def bad(res):
        raise ValueError("받는 쪽 버그")
    w.submit(Request("write", lambda s: 1, on_done=bad, name="bad"))
    w.submit(Request("write", lambda s: 2, on_done=got.append, name="next"))
    assert _done_in(c, lambda: bool(got))
    assert got[0].status is Status.OK and got[0].value == 2          # 다음 요청도 처리(스레드 살아 있음)
    ie = [e for e in evs if e.kind == "internal_error"]
    assert len(ie) == 1 and ie[0].code == "INTERNAL_ERROR" and ie[0].level == "error"
    assert "bad 결과 콜백 오류" in ie[0].detail and "받는 쪽 버그" in ie[0].detail
    assert w.callback_errors == 1 and w.running
    w.stop()
    c.close()


def test_worker_on_event_exception_is_internal_error():
    evs = []

    def on_event(e):
        if e.kind == "connected":
            raise RuntimeError("사건 처리 버그")
        evs.append(e)
    c = VirtualClock(start_wall=1_760_000_000.0)
    c.register()
    w = Worker("dev", SimTransport(c, LineDevice("dev", {"x": 1})), on_event=on_event)
    with c.hold():
        w.start()
    assert _done_in(c, lambda: w.connected and any(e.kind == "internal_error" for e in evs))
    ie = [e for e in evs if e.kind == "internal_error"][0]
    assert ie.code == "INTERNAL_ERROR" and "사건 콜백 오류(connected)" in ie.detail
    w.stop()
    c.close()


def test_worker_thread_crash_sets_disconnected_and_returns_pending():
    evs, got, late = [], [], []
    c, w = _vworker(evs)
    orig = w._execute

    def execute(req):
        if req.name == "boom":
            raise RuntimeError("worker 내부 버그")
        return orig(req)
    w._execute = execute
    with c.hold():
        w.start()
    assert _done_in(c, lambda: w.connected)
    with c.hold():                                       # 터지는 요청 뒤에 하나 더 — 큐에 남은 것도 결과를 받아야
        w.submit(Request("write", lambda s: 1, name="boom"))
        w.submit(Request("write", lambda s: 1, on_done=got.append, name="after", not_before=c.monotonic() + 0.5))
    assert _done_in(c, lambda: bool(got))
    assert got[0].status is Status.LINK_DOWN and "worker 내부 버그" in got[0].error
    # 죽은 worker — 포트는 닫혔고 일하지 않는다. 스레드는 남은 not_before 요청을 그 시각에 돌려주려고 stop 까지 남는다(D454)
    assert not w.connected and not w.running and not w.transport.is_open and "worker 내부 버그" in w.crashed
    ex = [e for e in evs if e.kind == "thread_exit"]
    assert len(ex) == 1 and ex[0].code == "INTERNAL_ERROR" and ex[0].level == "error"
    assert "작업 스레드가 오류로 끝남" in ex[0].detail
    w.submit(Request("read", lambda s: 1, on_done=late.append, name="late"))     # 그 뒤 요청은 바로 LINK_DOWN
    assert late and late[0].status is Status.LINK_DOWN
    w.stop()
    c.close()


def test_worker_normal_stop_emits_thread_exit():
    evs = []
    c, w = _vworker(evs)
    with c.hold():
        w.start()
    assert _done_in(c, lambda: w.connected)
    w.stop()
    assert not w.connected
    ex = [e for e in evs if e.kind == "thread_exit"]
    assert len(ex) == 1 and ex[0].code is None and "정지" in ex[0].detail
    c.close()


# ───────────── c. 1초 tick 예외 ─────────────
def test_tickloop_call_wraps_begin_extra_and_sinks():
    c = VirtualClock(start_wall=1_760_000_000.4)
    c.register()
    blocks = (DeviceBlock("a", "A", (FieldDef("x", FType.FLOAT, "", "x"),)),)
    bus = SnapshotBus(c, blocks, [Source("a", None, lambda s, n: {}, ("a",), 900, enabled=False)], 900)
    errs, rows = [], []

    def call(where, fn, *a):
        try:
            return fn(*a)
        except Exception as e:
            errs.append((where, repr(e)))
            return None
    orig_begin = bus.begin
    n = {"begin": 0}

    def begin(t):
        n["begin"] += 1
        if n["begin"] == 1:
            raise RuntimeError("묶기 시작 오류")
        return orig_begin(t)
    bus.begin = begin

    def extra(t):
        raise KeyError("추가 열 오류")

    def bad_sink(row):
        raise OSError("받는 곳 오류")
    loop = TickLoop(c, bus, [bad_sink, rows.append], extra_fn=extra, call=call)
    loop.run(3)
    wheres = [w for w, _ in errs]
    assert wheres.count("snapshot_bus.begin") == 1 and wheres.count("snapshot_bus.extra") == 3
    assert wheres.count("sink") >= 2 and len(rows) >= 2          # 오류가 나도 다음 받는 곳·다음 tick 은 계속
    c.close()


def test_system_tick_plc_on_tick_exception_is_internal_error(tmp_path):
    s = rig = R.make(tmp_path, chambers=("ch2",))         # Ch12Rig 이 곧 Ch12System
    n = {"bad": 0}

    def bad_tick(t):
        n["bad"] += 1
        raise RuntimeError("PLC tick 버그")
    s.plc.on_tick = bad_tick
    rows0 = s.loop.rows
    R.run(rig, lambda: n["bad"] >= 3, max_ticks=10)
    assert n["bad"] >= 3 and s.loop.rows - rows0 >= 3          # tick·기록은 계속
    ie = [e for e in s.events if e.code == "INTERNAL_ERROR" and e.source == "plc"]
    assert ie and "PLC tick 버그" in ie[0].detail and ie[0].level == "error"


def test_app_main_turns_on_system_logging(monkeypatch):
    from v2.ch12 import app as A
    seen = {}

    def run(self):
        seen["app_logging"] = self.app_logging
        return A.EXIT_CONFIG
    monkeypatch.setattr(A.App, "run", run)
    A.main(["--config-dir", "unused"])
    assert seen["app_logging"] is True
    assert A.App("unused", print_fn=lambda s: None).app_logging is False     # 시험이 만든 App 은 전역 훅을 건드리지 않음


def test_app_start_calls_setup_app_logging(monkeypatch):
    from v2.ch12 import app as A
    from v2.ch12.outputs import app_log
    calls = []
    monkeypatch.setattr(app_log, "setup_app_logging", lambda cfg, *a, **k: calls.append(cfg))
    a = A.App("unused", print_fn=lambda s: None)
    a.cfg = {"LOG_ROOT_DIR": "x"}
    a.setup_app_logging()
    assert calls == []                                          # 꺼져 있으면 부르지 않음
    a.app_logging = True
    a.setup_app_logging()
    assert calls == [a.cfg]
    monkeypatch.setattr(app_log, "setup_app_logging", lambda cfg, *a, **k: (_ for _ in ()).throw(OSError("권한 없음")))
    said = []
    b = A.App("unused", print_fn=said.append)
    b.app_logging = True
    b.setup_app_logging()                                       # 실패해도 시작은 막지 않음
    assert said and "시스템 로그" in said[0] and "권한 없음" in said[0]


# ───────────── e. 로드락 상태의 CH1 IG 대기(v1 host/handlers.py:586-646) ─────────────
class _Runner:
    def __init__(self, running, actions, idx=0):
        from types import SimpleNamespace
        self.is_running, self.idx = running, idx
        self.steps = [SimpleNamespace(action=a) for a in actions]


class _Asm:
    def __init__(self, runner, pc=None):
        self.proc = {"ch1": type("E", (), {"runner": runner})()}
        self.pc = pc


class _Pc:
    def __init__(self, ch1_running=False):
        self.run = {1: ch1_running, 2: False}

    def pc_state_for_robot(self):
        return {"ready": True, "running": dict(self.run), "cleaning": False, "selected_ch": 1}


def test_ch1_ig_wait_follows_ch1_sputter_runner_not_pc():
    from v2.ch12.assembly import EngineAdapter

    def ig(runner, pc=None):
        return EngineAdapter(_Asm(runner, pc)).pc_state()["ch1_ig_wait"]
    assert ig(_Runner(True, ["IG_CMD", "GAS_ON"]), _Pc()) is True             # PC 가 쉬어도(예전 v2: 늘 False)
    assert ig(_Runner(True, ["IG_CMD", "GAS_ON"])) is True                     # PC 엔진이 없어도(v1 도 PC 와 무관)
    assert ig(_Runner(True, [], idx=0), _Pc()) is True                        # 시작 직후 스텝 없음(v1 current_step None)
    assert ig(_Runner(True, ["IG_CMD", "GAS_ON"], idx=1), _Pc()) is False      # IG 단계 지남
    assert ig(_Runner(False, ["IG_CMD"]), _Pc(ch1_running=True)) is False     # CH1 스퍼터가 쉬면 PC 가 돌아도 False


# ───────────── f. 재시작 뒤 이어가기 판단 중 — 로봇에게 running·E205 ─────────────
def test_restart_pending_is_running_and_busy_for_robot(tmp_path):
    import json
    from v2.ch12.sim import robot_rig as RB
    rig = RB.RobotRig(out_dir=tmp_path)
    try:
        fe = rig.set_engines({"rs": {}, "rt": {"1": {}, "2": {}}, "pc": {"selected_ch": 1, "is_running": False}})
        orig = fe.chamber_state
        fe.chamber_state = lambda ch: dict(orig(ch), restart_pending=(ch == 1))
        body = rig.run("GET_SPUTTER_STATUS")["body"]
        st = body if isinstance(body, dict) else json.loads(body)
        assert st["Chamber_1"] == "running" and st["Chamber_2"] == "idle"
        for cmd, data, act in (("START_SPUTTER", {"ch": 1, "recipe": "x.csv"}, "START_SPUTTER_CH1"),
                               ("CH1_GATE_OPEN", {}, "CH1_GATE_OPEN"), ("CH1_CHUCK_UP", {}, "CH1_CHUCK_UP")):
            b = rig.run(cmd, data)["body"]
            b = b if isinstance(b, dict) else json.loads(b)
            assert b["result"] == "fail" and b["error_code"] == "E205", (cmd, b)
            assert b["detail"] == f"{act} 불가 — CH1 재시작 뒤 이어가기 판단 중", b
    finally:
        rig.done()


def test_engine_adapter_reports_restart_pending(tmp_path):
    from v2.ch12.assembly import EngineAdapter
    from v2.ch12.run_state import RunState
    rig = R.make(tmp_path, chambers=("ch1",))
    try:
        e = rig.eng["ch1"]
        ad = EngineAdapter(type("A", (), {"proc": {"ch1": e}, "run_state": RunState(rig.clock)})())
        assert ad.chamber_state(1)["restart_pending"] is False
        e._restart_pending = True
        assert ad.chamber_state(1)["restart_pending"] is True
    finally:
        rig.clock.close()


# ───────────── i. S32 즉시 끄기와 진행 중인 ramp-down 사슬 ─────────────
def test_s32_rf_zero_off_stops_running_rampdown_chain():
    """정상 정지의 ramp-down(1 W 씩) 도중 의도적 종료(S32 rf_zero_off) — 0 W 쓰기가 한 번 실패해 재시도하는 사이에도 남은
    하강 타이머가 다음 값(89·88 …)을 다시 쓰지 않는다(전: 사슬이 _gen 을 보지 않아 0 W 뒤에 하강 값을 다시 씀)."""
    from v2.ch12.safety import rf_zero_off
    from v2.tests.test_rf_power_guards import _mk, _reach, _run
    rf, st = _mk(RF_BLIND_RAMP_FWD_THRESHOLD_W=0.0, RF_RAMP_STEP=50.0)
    _reach(rf, st, 90.0)
    st["cfg"]["RF_RAMP_STEP"] = 1.0                        # 하강은 1 W 씩(설정은 실시간 반영)
    rf.stop()
    _run(st, 0.004)                                        # 하강 몇 단계(시험 간격 1 ms)
    assert rf.ramping_down and 80.0 < rf.rampdown_w < 90.0
    plc = st["plc"]
    zero = rf.xform_write(0.0)
    orig = plc.rf_write_w
    box = {"fail": 1}

    def flaky(w, *a, **k):
        if abs(w - zero) < 1e-9 and box["fail"]:
            box["fail"] -= 1
            k["on_done"](Result(None, Status.FAIL, None))
            return
        return orig(w, *a, **k)
    plc.rf_write_w = flaky
    n0 = len(plc.writes)
    got = []
    rf_zero_off(rf, got.append)
    _run(st, 3.0)
    after = [w for w, _k in plc.writes[n0:]]
    assert after and all(abs(w - zero) < 1e-9 for w in after), after
    assert got == [None] and plc.enabled is False and not rf.ramping_down


# ───────────── i. 파워만 끄기 — 실패한 끄기는 '끝남'이 아니다 ─────────────
def test_s32_power_off_only_counts_failed_off_as_unconfirmed(tmp_path):
    from v2.tests.test_safety import done as sdone, make as smake
    rig = smake(tmp_path)
    try:
        rig.loop.run(2)
        rig.dc[1].stop = lambda on_done=None: on_done("POWER_OFF_UNCONFIRMED")
        res = rig.safety.power_off_only("PROGRAM_EXIT")
        assert "DC1 OFF" in res["failed"] and "DC1 OFF" not in res["done"], res
        rel = [x for x in rig.safety.events if x.kind == "released" and x.rule == "S32"]
        assert rel and rel[-1].level == "warn" and "끄기 미확인" in rel[-1].detail and "DC1 OFF" in rel[-1].detail
    finally:
        sdone(rig)


def test_resume_power_off_only_counts_failed_and_missing_results(tmp_path):
    from v2.ch12 import resume as RS
    from v2.tests.test_safety import done as sdone, make as smake
    rig = smake(tmp_path)
    try:
        rig.loop.run(2)
        rig.plc.power_enable = lambda *a, on_done=None, **k: on_done(_fail_res())    # SET OFF 거부
        logs = []
        res = RS.power_off_only(rig, "TEST", 0.0, heater=False, plc_idx=[0], pulses=False, drivers=[], log=logs.append)
        assert res["failed"] == ["CH2 DC1 SET OFF"] and "CH2 DC1 SET OFF" not in res["done"], res
        assert set(res["sent"]) == {"CH2 DC1 0 W", "CH2 DC1 SET OFF"}
        assert "미확인" in logs[-1] and "CH2 DC1 SET OFF" in logs[-1]
    finally:
        sdone(rig)


def test_off_ok_reads_each_callback_shape():
    from v2.ch12.safety import off_ok
    assert off_ok(True) and not off_ok(False)                                   # 히터 RUN=0(확인 bool)
    assert off_ok() is False                                                    # 인자 없음 = 결과 모름 → 미확인(D457)
    assert off_ok(Result(None, Status.OK, 1)) and not off_ok(_fail_res())      # PLC
    assert off_ok(None) and not off_ok("POWER_OFF_UNCONFIRMED")                # DC·RF 연속
    assert off_ok(None, True) and not off_ok(None, False) and not off_ok("DCP_OFF_UNCONFIRMED", False)   # 펄스


# ───────────── i. 1초 기록·v1 출력 쓰기 실패 → 사건 ─────────────
def test_fail_notice_first_repeat_and_recovered():
    from v2.common.recorder import FailNotice
    n = FailNotice("시험", every_s=3600.0)
    got = []
    n.notify = lambda *a: got.append(a)
    n.fail("디스크 가득")
    n.fail("디스크 가득")
    n.fail("디스크 가득")
    assert got == [("write_failed", "시험 쓰기 실패: 디스크 가득", "warn")] and n.n == 3
    n.ok()
    n.ok()
    assert got[-1] == ("write_recovered", "시험 쓰기 다시 됨(실패 3건 뒤)", "info") and len(got) == 2
    n.every_s = 0.0
    n.fail("a")
    n.fail("b")
    assert [g[0] for g in got[2:]] == ["write_failed", "write_failed"] and "계속 — 2건(마지막: b)" in got[-1][1]


def test_recorder_row_write_failure_emits_event(tmp_path):
    import datetime as dt
    import time as _t
    from v2.common.recorder import Recorder
    r = Recorder(tmp_path, ["ts", "a"], today_fn=lambda: dt.date(2026, 10, 16))
    got = []
    r.notice.notify = lambda *a: got.append(a)
    real = r._open_day
    r._open_day = lambda day: (_ for _ in ()).throw(OSError("No space left on device"))
    r.start()
    try:
        for i in range(3):
            r.put_row({"ts": f"2026-10-16 00:00:0{i}", "a": i})
        t0 = _t.monotonic()
        while r._q.unfinished_tasks and _t.monotonic() - t0 < 5:
            _t.sleep(0.01)
        assert [g[0] for g in got] == ["write_failed"] and "No space left on device" in got[0][1], got
        assert got[0][1].startswith("1초 기록 쓰기 실패") and len(r.errors) == 3
        r._open_day = real
        r.put_row({"ts": "2026-10-16 00:00:09", "a": 9})
        t0 = _t.monotonic()
        while r._q.unfinished_tasks and _t.monotonic() - t0 < 5:
            _t.sleep(0.01)
        assert got[-1][0] == "write_recovered" and "실패 3건 뒤" in got[-1][1]
    finally:
        r.stop()


def test_system_wires_record_and_output_write_failures_to_events(tmp_path):
    """조립: 1초 기록(recorder)·v1 출력(outputs 쓰기 스레드) 실패가 E908 사건으로 나간다."""
    import time as _t
    rig = R.make(tmp_path, chambers=("ch1",))
    try:
        def broken():
            raise OSError("파일 잠김")
        rig.outputs.writer.put(broken)
        rig.outputs.writer.flush(5)
        rig.recorder.notice.fail("시험 — 디스크 가득")
        t0 = _t.monotonic()
        while _t.monotonic() - t0 < 2 and len([x for x in rig.events if x.code == "E908"]) < 2:
            _t.sleep(0.01)
        ev = {x.source: x for x in rig.events if x.code == "E908"}
        assert ev["outputs"].kind == "write_failed" and "파일 잠김" in ev["outputs"].detail and ev["outputs"].level == "warn"
        assert ev["recorder"].kind == "write_failed" and "디스크 가득" in ev["recorder"].detail
    finally:
        rig.clock.close()
