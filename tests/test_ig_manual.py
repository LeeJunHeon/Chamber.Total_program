# -*- coding: utf-8 -*-
"""IG 수동 ON/OFF(IgManualService) + 공정 우선 양보(device/ig.py 수동 점유 관문) + IgPanel.

가짜 IG TCP 서버(tests/ig_fake.py)로 실제 AsyncIG·서비스를 돌린다(장비·네트워크 접근 없음).
서버는 동시 접속 수 최대값과 받은 명령 순서를 기록한다.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import sys
import time
from types import SimpleNamespace

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest                                                    # noqa: E402
from lib import config_common as cfgc                            # noqa: E402
from device import ig as ig_mod                                  # noqa: E402
from device.ig import AsyncIG                                    # noqa: E402
from controller.ig_manual_service import IgManualService        # noqa: E402
from ig_fake import FakeIGServer, drain_events, fast_cfg         # noqa: E402

FAST = dict(IG_MANUAL_POLL_INTERVAL_MS=50, IG_MANUAL_GUARD_PERIOD_S=0.1, IG_MANUAL_NO_REPLY_OFF_S=1.0,
            IG_MANUAL_YIELD_TIMEOUT_S=2.5, IG_MANUAL_REQUIRE_MAIN_VALVE=True, IG_FIRST_READ_DELAY_MS=50,
            CHAMBER_MAINVALVE_READ_TIMEOUT_S=0.3)


@pytest.fixture(autouse=True)
def _fast_cfg(monkeypatch):
    """빠른 설정 + 점유 등록부 비우기. main 을 import 하면 Windows 이벤트 루프 정책이 Selector 로 바뀌어
    (main.py 기존 동작) 뒤에 도는 다른 테스트의 하위 프로세스(asyncio subprocess)가 깨지므로 원래 정책으로 되돌린다."""
    import asyncio as _aio
    policy = _aio.get_event_loop_policy()
    for k, v in FAST.items():
        monkeypatch.setattr(cfgc, k, v, raising=False)
    ig_mod._MANUAL_CLAIMS.clear()
    yield
    ig_mod._MANUAL_CLAIMS.clear()
    _aio.set_event_loop_policy(policy)


class Gauge:
    """가짜 게이지: SIG 1/0 → OK(on 상태 바뀜), RDI → on 이면 val, 아니면 'IG OFF'. mute=True 면 무응답."""

    def __init__(self, val: str = "3.2x10e-6") -> None:
        self.val = val
        self.on = False
        self.mute = False
        self.once: list = []

    def __call__(self, cmd: str):
        if self.mute:
            return None
        if cmd.startswith("SIG"):
            self.on = cmd.endswith("1")
            return "OK"
        if cmd == "RDI":
            if self.once:
                return self.once.pop(0)
            return self.val if self.on else "IG OFF"
        return None


class Env:
    """서비스 1개 + 공유 ig + 가짜 PLC·공정 상태."""

    def __init__(self, srv: FakeIGServer, ch: int = 1) -> None:
        self.srv = srv
        self.shared = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg())
        self.busy = ""
        self.mv = {"sw": True, "itlk": True}
        self.plc_fail = False
        self.side: list = []
        self.chamber: list = []
        self.created: list = []

        async def read_bit(key: str):
            if self.plc_fail:
                raise TimeoutError("plc")
            return self.mv["sw"] if key.endswith("_SW") else self.mv["itlk"]

        def factory(**kw):
            kw["cfg"] = fast_cfg()
            ig = AsyncIG(**kw)
            self.created.append(ig)
            return ig

        self.svc = IgManualService(
            ch, shared_ig=self.shared, cfg_mod=None,
            busy_reason=lambda: self.busy, read_bit=read_bit,
            log_side=self.side.append, log_chamber=self.chamber.append,
            ig_factory=factory,
        )

    def manual_ig(self):
        return self.svc._ig


async def _until(cond, timeout: float = 8.0, step: float = 0.02) -> bool:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if cond():
            return True
        await asyncio.sleep(step)
    return bool(cond())


async def _mk(gauge: Gauge | None = None, ch: int = 1):
    g = gauge or Gauge()
    srv = await FakeIGServer(respond=g).start()
    env = Env(srv, ch)
    env.svc.start(asyncio.get_running_loop())
    return g, srv, env


async def _close(env: Env) -> None:
    with contextlib.suppress(Exception):
        await env.svc.shutdown(timeout=3.0)
    with contextlib.suppress(Exception):
        await asyncio.wait_for(env.shared.cleanup(), 5)
    await env.srv.stop()


async def _on(env: Env) -> None:
    assert await env.svc.turn_on(), env.svc.reason
    assert await _until(lambda: env.svc.pressure is not None), (env.svc.state, env.svc.reason)


# ───────────────────────── 1. ON ─────────────────────────
def test_01_on_sig1_then_periodic_rdi():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        assert env.svc.state == "on"
        assert env.svc.pressure == pytest.approx(3.2e-6)
        n0 = srv.lines.count("RDI")
        await asyncio.sleep(0.5)
        assert srv.lines.count("RDI") >= n0 + 4                # 50ms 주기
        assert srv.lines[0] == "SIG 1"
        st = env.svc.status()
        assert st["state"] == "on" and st["can_off"] and not st["can_on"]
        assert any("수동 IG ON" in m for m in env.side) and any("첫 압력" in m for m in env.side)
        assert sum("첫 압력" in m for m in env.side) == 1      # 폴링 값은 줄마다 안 남김
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 2. OFF ─────────────────────────
def test_02_off_confirms_and_closes():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        ok = await env.svc.turn_off()
        assert ok and env.svc.state == "off"
        assert await _until(lambda: srv.open == 0)
        i0 = srv.lines.index("SIG 0")
        assert "RDI" in srv.lines[i0:]                         # SIG 0 → RDI 로 IG OFF 확인
        assert ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        await _close(env)
    asyncio.run(main())


def test_02b_off_unconfirmed_is_red():
    async def main():
        g = Gauge()
        _, srv, env = await _mk(g)
        await _on(env)
        g.once = ["3.2x10e-6"] * 20                             # SIG 0 뒤에도 값이 나옴 → 꺼짐 확인 실패
        ok = await env.svc.turn_off()
        assert not ok
        st = env.svc.status()
        assert st["state"] == "unconfirmed" and st["reason_red"]
        assert "OFF 미확인 — 게이지 전면 확인" in st["reason"]
        assert st["can_on"] and st["can_off"]
        await _close(env)
    asyncio.run(main())


def test_02c_off_button_when_off_sends_sig0_if_nobody_uses():
    async def main():
        g = Gauge()
        g.on = True                                             # 프로그램이 죽어 게이지가 켜진 채
        _, srv, env = await _mk(g)
        assert env.svc.status()["can_off"]
        ok = await env.svc.turn_off()
        assert ok and "SIG 0" in srv.lines and g.on is False
        env.busy = "공정 중"
        n = len(srv.lines)
        assert not await env.svc.turn_off()                    # 누가 쓰면 안 보냄
        assert len(srv.lines) == n and "공정 중" in env.svc.reason
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 3. 게이지 스스로 꺼짐 ─────────────────────────
def test_03_gauge_reports_ig_off_no_reignite():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        g.on = False                                            # 게이지가 스스로 꺼짐
        assert await _until(lambda: env.svc.state in ("auto_off", "unconfirmed"))
        assert env.svc.state == "auto_off" and "스스로 꺼짐" in env.svc.reason
        assert srv.lines.count("SIG 1") == 1                    # 재점등 없음
        await _close(env)
    asyncio.run(main())


# ───────────────────────── 4. ON 거부 ─────────────────────────
@pytest.mark.parametrize("case", ["chamber", "pc", "tsp", "shared", "mv_closed", "itlk", "plc_fail"])
def test_04_on_rejected(case):
    async def main():
        g, srv, env = await _mk()
        if case == "chamber":
            env.busy = "공정 중"
        elif case == "pc":
            env.busy = "Plasma Cleaning 중"
        elif case == "tsp":
            env.busy = "TSP 중"
        elif case == "shared":
            await env.shared.start()
            assert await _until(lambda: env.shared.is_connected())
        elif case == "mv_closed":
            env.mv["sw"] = False
        elif case == "itlk":
            env.mv["itlk"] = False
        elif case == "plc_fail":
            env.plc_fail = True
        n = len(srv.lines)
        ok = await env.svc.turn_on()
        assert not ok
        assert env.svc._ig is None and ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        assert len(srv.lines) == n                               # 아무 명령도 안 보냄
        assert env.svc.reason.startswith("거부: ")
        st = env.svc.status()
        if case in ("chamber", "pc", "tsp", "shared"):
            assert st["state"] == "in_use" and not st["can_on"] and not st["can_off"]
        await _close(env)
    asyncio.run(main())


def test_04b_main_tsp_busy_reason_wiring():
    """main 의 _ig_busy_reason: 챔버 is_busy / PC(같은 CH) / TSP(CH1 만)."""
    import main as M
    from controller.runtime_state import RuntimeState
    rs = RuntimeState()
    fake = SimpleNamespace(ch1=SimpleNamespace(is_busy=False, is_running=False),
                           ch2=SimpleNamespace(is_busy=False, is_running=False))
    orig = M.runtime_state
    M.runtime_state = rs
    try:
        f = lambda ch: M.MainWindow._ig_busy_reason(fake, ch)   # noqa: E731
        assert f(1) == "" and f(2) == ""
        fake.ch2.is_busy = True
        assert f(2) == "공정 중" and f(1) == ""
        fake.ch2.is_busy = False
        rs.mark_started("pc", 1)
        assert f(1) == "Plasma Cleaning 중" and f(2) == ""
        rs.mark_finished("pc", 1)
        rs.mark_started("tsp")
        assert f(1) == "TSP 중" and f(2) == ""
    finally:
        M.runtime_state = orig


# ───────────────────────── 5. 양보: 공정(wait_for_base_pressure) ─────────────────────────
def test_05_yield_to_process_base_wait():
    async def main():
        g, srv, env = await _mk(Gauge("9.0x10e-6"))
        await _on(env)
        evs: list = []
        stop = asyncio.Event()
        pump = asyncio.create_task(drain_events(env.shared, evs, stop))
        n_manual = len(srv.lines)
        t0 = time.monotonic()
        ok = await asyncio.wait_for(env.shared.wait_for_base_pressure(1e-5, interval_ms=50, hold_s=0.3), 20)
        assert ok is True                                      # 유지 측정 포함 새 동작으로 성공
        await asyncio.sleep(0.5)
        stop.set()
        await pump
        after = srv.lines[n_manual:]
        # 수동 SIG 0 이 공정 SIG 1 보다 먼저
        i_off = after.index("SIG 0")
        i_on = after.index("SIG 1")
        assert i_off < i_on
        assert any(e.kind == "base_reached" for e in evs)
        assert any("끄고 공정에 넘김" in m for m in env.chamber)
        assert env.svc._ig is None and env.svc.state == "off"
        # 수동 쪽 이벤트가 공유 ig 이벤트로 섞이지 않음
        assert not any("[MANUAL RDI]" in (e.message or "") for e in evs)
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 6. 양보: TSP 방식(새 인스턴스 ensure_on), 동시 start 2번 ─────────────────────────
def test_06_yield_to_new_instance_ensure_on_and_single_release():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        calls = {"n": 0}
        claim = ig_mod._MANUAL_CLAIMS[env.shared.endpoint()]
        orig = claim.release

        async def counted():
            calls["n"] += 1
            await orig()
        claim.release = counted

        tsp_ig = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg())
        n_manual = len(srv.lines)
        await asyncio.gather(tsp_ig.start(), tsp_ig.start())   # 같은 인스턴스 start() 동시에 2번
        assert calls["n"] == 1
        await tsp_ig.ensure_on()
        after = srv.lines[n_manual:]
        assert after.index("SIG 0") < len(after) - 1 - after[::-1].index("SIG 1")
        await tsp_ig.cleanup()
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 7. 양보 상한 초과(게이지 무응답) ─────────────────────────
def _stall_manual_cleanup(manual: AsyncIG, delay: float = 10.0) -> None:
    """수동 인스턴스 cleanup 이 오래 걸리는 상황(게이지·MOXA 무응답으로 정리가 막힘)을 흉내 낸다.
    취소되지 않으면 delay 뒤 원래 cleanup(SIG 0)을 보낸다 — 늦은 SIG 0 이 나가면 테스트가 잡는다."""
    orig = manual.cleanup

    async def slow_cleanup():
        await asyncio.sleep(delay)
        await orig()
    manual.cleanup = slow_cleanup


def test_07_yield_timeout_force_close_then_silence():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        manual = env.manual_ig()
        g.mute = True                                           # 게이지 무응답
        _stall_manual_cleanup(manual)
        await asyncio.sleep(0.1)
        t0 = time.monotonic()
        await asyncio.wait_for(env.shared.connect(), 3.0)      # (1) PC 프리플라이트처럼 3초 안
        dt = time.monotonic() - t0
        assert 2.4 <= dt < 3.0
        assert ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        assert await _until(lambda: env.shared.is_connected())
        mark = len(srv.cmds)
        total0 = srv.total
        # (2) 그 뒤 수동 쪽에서 SIG 0 이나 새 접속이 없음 — 공유 ig 는 RDI 만 하지 않으므로 명령 0
        g.mute = False
        await asyncio.sleep(3.0)
        assert srv.lines[mark:] == []
        assert srv.total == total0
        # (3) 상태 꺼짐 + 화면 '공정 사용 중'
        assert env.svc._ig is None
        st = env.svc.status()
        assert st["state"] == "in_use"
        assert "강제" in env.svc.reason
        assert manual in ig_mod._SILENCED_IGS
        assert await manual._send_off_best_effort(wait_gap_ms=10) is False   # 임시 TCP 경로도 막힘
        await manual.start()                                    # 연결도 막힘(워치독 다시 안 띄움)
        assert manual._watchdog_task is None or manual._watchdog_task.done()
        await _close(env)
        return srv, dt
    srv, dt = asyncio.run(main())
    assert srv.max_open == 1


def test_07b_no_late_sig0_for_10s():
    """지시 (2): 강제로 넘긴 뒤 10초 동안 수동 쪽 SIG 0·새 접속 없음(정리가 10초 뒤 SIG 0 을 보내려 해도)."""
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        g.mute = True
        _stall_manual_cleanup(env.manual_ig(), delay=5.0)
        await asyncio.sleep(0.1)
        await asyncio.wait_for(env.shared.connect(), 3.0)
        assert await _until(lambda: env.shared.is_connected())
        g.mute = False
        mark, total0 = len(srv.cmds), srv.total
        await asyncio.sleep(10.0)
        assert srv.lines[mark:] == [] and srv.total == total0
        assert env.svc.status()["state"] == "in_use"
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 7c. 임시 TCP 경로(연결 없이 cancel_wait / cleanup / ensure_off) ─────────────────────────
@pytest.mark.parametrize("call", ["cancel_wait", "cleanup", "ensure_off"])
def test_07c_oneshot_paths_yield_first(call):
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        n_manual = len(srv.lines)
        await asyncio.wait_for(getattr(env.shared, call)(), 6)
        assert env.svc._ig is None
        after = srv.lines[n_manual:]
        assert after.count("SIG 0") >= 2                       # 수동 해제 SIG 0 → 공유 임시 TCP SIG 0
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


def test_07d_caller_timeout_release_continues():
    """cancel_wait 를 짧은 타임아웃으로 불러 취소돼도 수동 해제는 끝까지 간다(shield)."""
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(env.shared.cancel_wait(), 0.05)
        assert await _until(lambda: env.svc._ig is None, 4.0)
        assert await _until(lambda: srv.open == 0, 4.0)
        assert ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


def test_07e_manual_own_oneshot_off_does_not_wait_itself():
    async def main():
        g, srv, env = await _mk()
        ig = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg())
        assert ig_mod.register_manual_claim(ig, lambda: asyncio.sleep(0), lambda w: None)
        t0 = time.monotonic()
        assert await asyncio.wait_for(ig._send_off_best_effort(wait_gap_ms=10), 2.0) is True
        assert time.monotonic() - t0 < 1.0
        ig_mod.unregister_manual_claim(ig)
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert "SIG 0" in srv.lines


# ───────────────────────── 8. ON 중 Main Valve 감시 ─────────────────────────
def test_08_main_valve_closes_auto_off():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        env.mv["sw"] = False
        assert await _until(lambda: env.svc.state == "auto_off")
        assert "Main Valve" in env.svc.reason
        assert "SIG 0" in srv.lines
        await _close(env)
    asyncio.run(main())


def test_08b_plc_fail_3x_auto_off():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        env.plc_fail = True
        assert await _until(lambda: env.svc.state == "auto_off")
        assert "PLC 읽기 3회 연속 실패" in env.svc.reason
        await _close(env)
    asyncio.run(main())


# ───────────────────────── 9. 무응답 ─────────────────────────
def test_09_no_reply_turns_unconfirmed():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        g.mute = True
        assert await _until(lambda: env.svc.state == "unconfirmed", 10)
        assert "통신 끊김 — OFF 미확인" in env.svc.reason and env.svc.reason_red
        assert ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        await _close(env)
    asyncio.run(main())


# ───────────────────────── 10. 프로그램 종료 ─────────────────────────
def test_10_shutdown_sends_sig0():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        n = len(srv.lines)
        await env.svc.shutdown(timeout=3.0)
        assert "SIG 0" in srv.lines[n:]
        assert await _until(lambda: srv.open == 0)
        assert env.svc._ig is None
        await env.srv.stop()
    asyncio.run(main())


# ───────────────────────── 11. 공정 로그·DataLogger 에 안 섞임 ─────────────────────────
def test_11_manual_reads_not_in_shared_events_or_logs():
    from runtime.chamber_runtime import ChamberRuntime

    async def main():
        g, srv, env = await _mk()
        evs: list = []
        stop = asyncio.Event()
        pump = asyncio.create_task(drain_events(env.shared, evs, stop))
        logs, dl = [], []
        fake = SimpleNamespace(
            ig=env.shared, ch=1, data_logger=SimpleNamespace(log_ig_pressure=dl.append),
            _ig_in_use_by_pc=lambda: False, append_log=lambda s, m: logs.append(m),
            _dl_fire_and_forget=lambda fn, *a: dl.append(a[0]),
            process_controller=SimpleNamespace(on_ig_ok=lambda: None),
        )
        cpump = asyncio.create_task(ChamberRuntime._pump_ig_events(fake))
        await _on(env)
        await asyncio.sleep(0.5)
        await env.svc.turn_off()
        stop.set()
        await pump
        cpump.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cpump
        assert evs == [] and logs == [] and dl == []
        assert env.shared._event_q.qsize() == 0
        await _close(env)
    asyncio.run(main())


# ───────────────────────── 12. 점유 없음 / 비활성: start() 그대로 ─────────────────────────
def test_12_no_claim_start_unchanged():
    async def main():
        srv = await FakeIGServer().start()
        ig = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg())
        t0 = time.monotonic()
        await ig.start()
        assert time.monotonic() - t0 < 0.05
        assert ig._watchdog_task is not None and ig._cmd_worker_task is not None
        assert getattr(ig, "_manual_yield_pending", 0) == 0
        await ig.cleanup()
        await srv.stop()
    asyncio.run(main())


def test_12b_disabled_creates_nothing(monkeypatch):
    import main as M
    monkeypatch.setattr(cfgc, "IG_MANUAL_ENABLED", False)
    fake = SimpleNamespace(ig_manual_services={}, ig_panel=None)
    M.MainWindow._init_ig_manual(fake)
    assert fake.ig_manual_services == {} and fake.ig_panel is None


# ───────────────────────── 13. CH1 수동이 CH2 에 영향 없음 ─────────────────────────
def test_13_channels_independent():
    async def main():
        g1, srv1, env1 = await _mk(ch=1)
        g2 = Gauge()
        srv2 = await FakeIGServer(respond=g2).start()
        await _on(env1)
        ig2 = AsyncIG(host="127.0.0.1", port=srv2.port, cfg=fast_cfg())
        t0 = time.monotonic()
        await ig2.start()
        assert time.monotonic() - t0 < 0.05
        assert env1.svc.state == "on" and env1.svc._ig is not None   # CH1 수동 그대로
        await ig2.cleanup()
        await srv2.stop()
        await _close(env1)
    asyncio.run(main())


# ───────────────────────── 공정 끝난 직후 ON → 정리 경로 cancel_wait ─────────────────────────
def test_15_on_right_after_process_then_cleanup_cancel_wait():
    """is_busy 가 풀린 뒤 정리 경로 cancel_wait 가 아직 안 돈 순간 ON → cancel_wait 가 수동을 먼저 끄게 하고 SIG 0."""
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        n = len(srv.lines)
        await asyncio.wait_for(env.shared.cancel_wait(reason="cleanup"), 2.0)
        assert env.svc._ig is None and env.svc.state == "off" and env.svc.reason == "공정에 넘김"
        assert srv.lines[n:].count("SIG 0") >= 2
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


# ───────────────────────── 14. 패널 ─────────────────────────
def test_14_panel_states_offscreen():
    from PySide6.QtWidgets import QApplication
    from ui.ig_panel import IgPanel, PANEL_H, PANEL_W
    app = QApplication.instance() or QApplication([])

    class _S:
        def __init__(self, ch):
            self.ch = ch
            self.on = self.off = 0

        def status(self):
            return {"ch": self.ch, "state": "off", "state_text": "OFF", "pressure": None, "age_s": None,
                    "reason": "", "reason_red": False, "can_on": True, "can_off": True}

        def request_on(self):
            self.on += 1

        def request_off(self):
            self.off += 1

        def remove_listener(self, cb):
            pass

    s1, s2 = _S(1), _S(2)
    p = IgPanel({1: s1, 2: s2})
    assert p.width() == PANEL_W and p.height() == PANEL_H
    r1 = p.rows[1]
    assert r1.btn_on.isEnabled() and r1.btn_off.isEnabled()
    r1.btn_on.click()
    r1.btn_off.click()
    assert s1.on == 1 and s1.off == 1
    cases = [
        ({"state": "on", "state_text": "ON", "pressure": 3.2e-6, "age_s": 1.4, "can_on": False, "can_off": True},
         "ON", "3.20e-06 Torr", "1초 전", False, True),
        ({"state": "starting", "state_text": "켜는 중", "can_on": False, "can_off": False}, "켜는 중", "--- Torr", "", False, False),
        ({"state": "in_use", "state_text": "공정 사용 중", "pressure": 5e-6, "age_s": 2, "reason": "Plasma Cleaning 중",
          "can_on": False, "can_off": False}, "공정 사용 중", "5.00e-06 Torr", "2초 전", False, False),
        ({"state": "auto_off", "state_text": "자동 OFF(Main Valve 닫힘)", "reason": "Main Valve 닫힘", "can_on": True, "can_off": True},
         "자동 OFF(Main Valve 닫힘)", "--- Torr", "", True, True),
        ({"state": "unconfirmed", "state_text": "OFF 미확인", "reason": "OFF 미확인 — 게이지 전면 확인", "reason_red": True,
          "can_on": True, "can_off": True}, "OFF 미확인", "--- Torr", "", True, True),
    ]
    for st, lamp, pres, age, can_on, can_off in cases:
        d = {"ch": 1, "pressure": None, "age_s": None, "reason": "", "reason_red": False}
        d.update(st)
        p.update_status(d)
        assert r1.lamp.text() == lamp and r1.pressure.text() == pres and r1.age.text() == age
        assert r1.btn_on.isEnabled() is can_on and r1.btn_off.isEnabled() is can_off
    assert "c62828" in r1.reason.styleSheet()                  # 빨강
    assert r1.reason.text() == "OFF 미확인 — 게이지 전면 확인"
    p.update_status({"ch": 1, "state": "in_use", "state_text": "공정 사용 중", "pressure": None, "age_s": None,
                     "reason": "TSP 중", "reason_red": False, "can_on": False, "can_off": False})
    assert r1.reason.text() == "TSP 중" and r1.pressure.text() == "--- Torr"
    p.shutdown()
    p.deleteLater()


def test_14b_status_in_use_shows_shared_pressure():
    async def main():
        g, srv, env = await _mk()
        env.busy = "공정 중"
        await env.shared._emit_pressure(4.5e-6)
        st = env.svc.status()
        assert st["state"] == "in_use" and st["pressure"] == pytest.approx(4.5e-6) and st["source"] == "shared"
        env.shared._last_pressure_mono -= 100                  # 오래된 값
        st = env.svc.status()
        assert st["pressure"] is None
        await _close(env)
    asyncio.run(main())


# ───────────────────────── 14c. 오른쪽 열 배치(main._layout_side_panels) ─────────────────────────
def test_14c_layout_ig_panel_below_thickness():
    from PySide6.QtCore import QRect
    from PySide6.QtWidgets import QApplication, QFrame, QWidget
    from ui import ig_panel as IP
    import main
    app = QApplication.instance() or QApplication([])

    class Win:
        def __init__(self, heater: bool, thick: bool, ig: bool):
            self.root = QWidget()
            self.heater_panel = None
            if heater:
                self.heater_panel = QFrame(self.root)
                self.heater_panel.setGeometry(QRect(1086, 10, 240, 340))
            self.thickness_panels = {}
            if thick:
                tp = QFrame(self.root)
                self.thickness_panels = {2: tp}
            self.ig_panel = IP.IgPanel({}, self.root) if ig else None
            self.sizes = []

        def resize(self, w, h):
            self.sizes.append((w, h))

        def _broadcast_log(self, *_a):
            raise AssertionError(_a)

    from ui.thickness_panel import PANEL_H as T_H
    w = Win(True, True, True)
    main.MainWindow._layout_side_panels(w)
    y = 10 + 340 + 10 + T_H + 10
    assert w.ig_panel.geometry() == QRect(1086, y, IP.PANEL_W, IP.PANEL_H)
    assert y + IP.PANEL_H <= 1010 - 10                                    # 창 높이 1010 안
    assert w.sizes == [(1086 + 240 + 12, 1010)]
    w = Win(False, False, True)                                            # IG 만 — 맨 위로, 창 폭 맞춤
    main.MainWindow._layout_side_panels(w)
    assert w.ig_panel.geometry().topLeft().y() == 10 and w.sizes == [(1086 + IP.PANEL_W + 12, 1010)]
    w = Win(True, False, True)                                             # 히터 + IG — 히터 밑
    main.MainWindow._layout_side_panels(w)
    assert w.ig_panel.geometry().topLeft().y() == 10 + 340 + 10


# ───────────────────────── 리뷰 지적 회귀 ─────────────────────────
def test_r1_user_off_in_progress_then_process_no_late_sig0():
    """사용자 OFF 확인이 길어지는 중(게이지 무응답) 공정이 start → OFF 작업이 취소되고 늦은 SIG 0·두 번째 접속 없음."""
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        g.mute = True
        off = asyncio.create_task(env.svc.turn_off())
        await asyncio.sleep(0.3)
        await asyncio.wait_for(env.shared.start(), 3.0)
        assert await _until(lambda: env.shared.is_connected())
        g.mute = False
        await env.shared.ensure_on()
        mark = len(srv.lines)
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(off, 5)
        await asyncio.sleep(2.0)
        assert "SIG 0" not in srv.lines[mark:]
        assert g.on is True                                     # 공정이 켠 게이지가 꺼지지 않음
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


def test_r2_caller_cancelled_release_timeout_forces_bound_instance():
    """공정 쪽이 짧은 타임아웃으로 먼저 포기 + 수동 정리가 멈춤 → 2.5초 상한에서 그 수동 인스턴스를 강제 종료."""
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        manual = env.manual_ig()
        _stall_manual_cleanup(manual)
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(env.shared.connect(), 0.05)
        await asyncio.sleep(3.5)
        assert manual in ig_mod._SILENCED_IGS
        assert not manual.is_connected() and not manual.session_active()
        assert ig_mod.manual_claim_owner(env.shared.endpoint()) is None
        assert await _until(lambda: srv.open == 0)
        await _close(env)
    asyncio.run(main())


def test_r3_on_rejected_while_shared_oneshot_in_progress():
    async def main():
        g, srv, env = await _mk()
        t = asyncio.create_task(env.shared.cancel_wait())      # 연결 없음 → 임시 TCP SIG 0
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not await env.svc.turn_on()
        assert "사용 중" in env.svc.reason
        await t
        await _close(env)
        return srv
    srv = asyncio.run(main())
    assert srv.max_open == 1


def test_r4_shutdown_failure_is_red_unconfirmed():
    async def main():
        g, srv, env = await _mk()
        await _on(env)
        _stall_manual_cleanup(env.manual_ig(), delay=10.0)

        async def stuck_off():
            await asyncio.sleep(10)
            return True
        env.manual_ig().send_off = stuck_off
        await env.svc.shutdown(timeout=0.5)
        assert env.svc.state == "unconfirmed" and env.svc.reason_red
        assert any("OFF 미확인" in m for m in env.side)
        assert await _until(lambda: srv.open == 0)
        await env.srv.stop()
    asyncio.run(main())


def test_r5_reject_keeps_unconfirmed_warning():
    async def main():
        g, srv, env = await _mk()
        env.svc._set("unconfirmed", "통신 끊김 — OFF 미확인", red=True)
        env.busy = "공정 중"
        await env.svc.turn_on()
        assert env.svc.reason.startswith("통신 끊김 — OFF 미확인 / 거부: 공정 중") and env.svc.reason_red
        await _close(env)
    asyncio.run(main())
