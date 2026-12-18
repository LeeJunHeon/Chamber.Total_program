# -*- coding: utf-8 -*-
"""스퍼터 base 대기: 목표 도달 뒤 유지 측정(hold) + 1초 주기 + Base Pressure = 마지막 값.

가짜 IG TCP 서버(tests/ig_fake.py)에 실제 AsyncIG 를 붙여 돌린다(장비·네트워크 접근 없음).
 1. hold_s=0: 명령·이벤트·status 순서가 수정 전(f130633) 기준 파일과 같다
 2. 유지 측정: 도달 뒤 같은 주기로 RDI → hold_s 뒤 최종값 ≤ 목표 → base_reached(pressure=최종값) → SIG 0.
    유지 측정 동안 SIG 0 이 나가지 않는다
 3. 최종값 > 목표: base_reached 없이 계속 대기 → 다시 도달하면 유지 측정 처음부터 → 통과
 4. 유지 측정 중 IG OFF: 재점등 → 처음부터
 5. 유지 측정 중 무응답 몇 회: 최종값은 실제로 읽은 값
 6. 유지 측정 중 cancel_wait: 바로 끝남, SIG 0, base_reached 없음
 7. 전체 한도 직전 도달: 유지 측정이 끝까지 진행
 8. DataLogger·gdrive_logger: Base Pressure = 최종값(중간에 더 낮은 값이 있어도) / 실패 시 마지막 값 / 없으면 레시피
 9. 챔버 연결: cb_ig_wait 가 PROCESS_IG_POLL_INTERVAL_MS·PROCESS_BASE_PRESSURE_HOLD_S 를 넘긴다,
    base_reached 의 pressure 가 IG_OK 전에 DataLogger 최종값으로 저장된다
10. 실제 로더: 장비 settings.json 형태(새 키 없음, IG_POLLING_INTERVAL_MS=10000) → CH1·CH2 1000ms·20초.
    ch2 구역에만 다른 값 → CH2 만 바뀜
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest                                                    # noqa: E402
from device.ig import AsyncIG                                    # noqa: E402
from ig_fake import FakeIGServer, drain_events, fast_cfg         # noqa: E402
import ig_trace                                                  # noqa: E402

HOLD = 0.6        # 테스트용 유지 측정 시간(초)
IV = 50           # 테스트용 폴링 주기(ms)


class Gauge:
    """시간·상황에 따라 값이 바뀌는 가짜 게이지. val 을 바꿔 다음 RDI 응답을 정한다."""

    def __init__(self, val: str = "5.0x10e-5") -> None:
        self.val = val
        self.on = False
        self.once: list = []          # 다음 RDI 들에 한 번씩 쓸 응답(None = 무응답)
        self.sent: list = []          # 실제로 응답한 RDI 값(무응답 제외)

    def __call__(self, cmd: str):
        if cmd.startswith("SIG"):
            self.on = cmd.endswith("1")
            return "OK"
        if cmd == "RDI":
            if self.once:
                r = self.once.pop(0)
            else:
                r = self.val if self.on else "IG OFF"
            if r is not None:
                self.sent.append(r)
            return r
        return None


async def _run(gauge: Gauge, target: float, *, hold_s: float, cfg_over=None, driver=None):
    """가짜 서버 + AsyncIG 로 wait_for_base_pressure 를 돌린다. driver(ig, evs) 코루틴이 상황을 바꾼다."""
    srv = await FakeIGServer(respond=gauge).start()
    ig = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg(**(cfg_over or {})))
    evs: list = []
    stop = asyncio.Event()
    pump = asyncio.create_task(drain_events(ig, evs, stop))
    await asyncio.sleep(0.05)
    drv = asyncio.create_task(driver(ig, evs)) if driver else None
    t0 = time.monotonic()
    try:
        ok = await asyncio.wait_for(ig.wait_for_base_pressure(target, interval_ms=IV, hold_s=hold_s), 30)
        dt = time.monotonic() - t0
        await asyncio.sleep(0.6)
    finally:
        if drv:
            drv.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await drv
        with contextlib.suppress(Exception):
            await asyncio.wait_for(ig.cleanup(), 5)
        stop.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(pump, 2)
        await srv.stop()
    return ok, evs, srv, dt


def _status(evs):
    return [e.message for e in evs if e.kind == "status"]


async def _wait_status(evs, needle: str, n: int = 1, timeout: float = 10.0) -> None:
    t0 = time.monotonic()
    while sum(1 for m in _status(evs) if needle in (m or "")) < n:
        if time.monotonic() - t0 > timeout:
            raise AssertionError(f"status '{needle}' x{n} 안 나옴: {_status(evs)[-10:]}")
        await asyncio.sleep(0.01)


# ───────────────────────── 1. hold_s=0 = 수정 전과 같음 ─────────────────────────
def test_1_hold0_trace_same_as_before():
    base = json.loads((Path(_ROOT) / "tests" / "data" / "ig_base_wait_hold0_trace.json").read_text(encoding="utf-8"))
    now = asyncio.run(ig_trace.run_all(AsyncIG))
    assert now == base


def test_1b_hold0_explicit_arg_same_as_default():
    """hold_s=0 을 명시해도 인자를 안 준 것과 같다(Plasma Cleaning 은 인자를 주지 않는다)."""
    name, script, target, over = ig_trace.SCENARIOS[0]
    a = asyncio.run(ig_trace.run_scenario(AsyncIG, script, target, over))
    b = asyncio.run(ig_trace.run_scenario(AsyncIG, script, target, over, hold_s=0.0))
    assert a == b


# ───────────────────────── 2. 유지 측정 기본 흐름 ─────────────────────────
def test_2_hold_then_base_reached_with_final_value():
    g = Gauge("5.0x10e-5")

    async def drv(ig, evs):
        await asyncio.sleep(0.25)
        g.val = "9.0x10e-6"                            # 도달
        await _wait_status(evs, "유지 측정 시작")
        await asyncio.sleep(HOLD * 0.3)
        g.val = "2.0x10e-6"                            # 중간에 더 낮은 값
        await asyncio.sleep(HOLD * 0.3)
        g.val = "7.0x10e-6"                            # 마지막 값

    ok, evs, srv, _ = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv))
    assert ok is True
    kinds = [e.kind for e in evs]
    br = [e for e in evs if e.kind == "base_reached"]
    assert len(br) == 1 and br[0].pressure == pytest.approx(7e-6)
    st = _status(evs)
    assert any(m.startswith("목표 압력 도달(9.000e-06 Torr) → 0.6초 유지 측정 시작") for m in st)
    assert any(m.startswith("유지 측정 완료: 최종 7.000e-06 Torr (도달 시 9.000e-06 Torr)") for m in st)
    # 유지 측정 시작 ~ base_reached 사이에 SIG 0 송신 없음, base_reached 뒤에 SIG 0
    i_start = next(i for i, e in enumerate(evs) if e.kind == "status" and "유지 측정 시작" in e.message)
    i_br = kinds.index("base_reached")
    assert not any(e.kind == "status" and "SIG 0" in (e.message or "") for e in evs[i_start:i_br])
    assert any(e.kind == "status" and "[SEND] SIG 0" in (e.message or "") for e in evs[i_br:])
    # 유지 측정 동안 pressure 이벤트가 계속 나감(공정 로그·DataLogger 대상)
    n_p = sum(1 for e in evs[i_start:i_br] if e.kind == "pressure")
    assert n_p >= 5
    # '목표 미도달' 로그는 유지 측정 중 안 나감
    assert not any("목표 미도달" in (e.message or "") for e in evs[i_start:i_br] if e.kind == "status")
    # 서버 기준: 유지 측정 시작 뒤 HOLD 초 동안 SIG 0 없음
    cmds = srv.cmds
    first_sig0 = next(t for t, c in cmds if c == "SIG 0")
    on_t = next(t for t, c in cmds if c == "SIG 1")
    assert first_sig0 - on_t >= HOLD


def test_2b_poll_interval_same_before_and_during_hold():
    """도달 전·유지 측정 모두 같은 주기(interval_ms)로 RDI."""
    g = Gauge("5.0x10e-5")

    async def drv(ig, evs):
        await asyncio.sleep(0.4)
        g.val = "9.0x10e-6"

    ok, evs, srv, _ = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv,
                                       cfg_over={"IG_GAP_MS": 10}))
    assert ok
    ts = [t for t, c in srv.cmds if c == "RDI"]
    gaps = [b - a for a, b in zip(ts[1:], ts[2:])]       # 첫 읽기 뒤부터
    assert gaps and max(gaps) < 0.5 and min(gaps) >= IV / 1000.0 * 0.8


# ───────────────────────── 3. 최종값 > 목표 → 계속 대기 → 재도달 ─────────────────────────
def test_3_final_above_target_keeps_waiting_then_retries():
    g = Gauge("9.0x10e-6")

    async def drv(ig, evs):
        await _wait_status(evs, "유지 측정 시작")
        g.val = "3.0x10e-5"                            # 유지 측정 동안 다시 올라감 → 최종값 > 목표
        await _wait_status(evs, "→ 미도달, 일반 폴링으로 계속 대기")
        await asyncio.sleep(0.2)
        g.val = "8.0x10e-6"                            # 다시 도달

    ok, evs, srv, _ = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv))
    assert ok
    st = _status(evs)
    assert sum("유지 측정 시작" in m for m in st) == 2
    br = [e for e in evs if e.kind == "base_reached"]
    assert len(br) == 1 and br[0].pressure == pytest.approx(8e-6)
    i_fail = next(i for i, e in enumerate(evs) if e.kind == "status" and "→ 미도달" in e.message)
    assert not any(e.kind == "base_reached" for e in evs[:i_fail])
    # 미도달 복귀 뒤에는 '목표 미도달 … 재시도' 로그가 다시 나온다(일반 폴링)
    assert any("목표 미도달" in (e.message or "") for e in evs[i_fail:] if e.kind == "status")


# ───────────────────────── 4. 유지 측정 중 IG OFF → 재점등 → 처음부터 ─────────────────────────
def test_4_ig_off_during_hold_reignites_and_restarts():
    g = Gauge("9.0x10e-6")

    async def drv(ig, evs):
        await _wait_status(evs, "유지 측정 시작")
        await asyncio.sleep(HOLD * 0.4)
        g.once = ["IG OFF"]

    ok, evs, srv, _ = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv))
    assert ok
    st = _status(evs)
    assert any("유지 측정 중 IG OFF 응답 → 유지 측정 취소" in m for m in st)
    assert any("자동 재점등 시도(1/3)" in m for m in st)
    assert sum("유지 측정 시작" in m for m in st) == 2
    assert srv.lines.count("SIG 1") == 2
    assert len([e for e in evs if e.kind == "base_reached"]) == 1


# ───────────────────────── 5. 무응답은 건너뜀, 최종값은 실제 읽은 값 ─────────────────────────
def test_5_no_reply_skipped_final_is_real_reading():
    g = Gauge("9.0x10e-6")

    async def drv(ig, evs):
        await _wait_status(evs, "유지 측정 시작")
        await asyncio.sleep(HOLD * 0.9)
        g.once = [None, None, "6.0x10e-6"]             # hold 경과 즈음 무응답 2회 → 그다음 실제 값

    ok, evs, srv, _ = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv,
                                       cfg_over={"IG_TIMEOUT_MS": 150}))
    assert ok
    br = [e for e in evs if e.kind == "base_reached"]
    assert len(br) == 1
    final = br[0].pressure
    assert final is not None
    sent = [float(s.lower().replace("x10e", "e")) for s in g.sent if s and s != "IG OFF"]
    assert final in sent
    assert final == pytest.approx(6e-6)


# ───────────────────────── 6. 유지 측정 중 cancel_wait ─────────────────────────
def test_6_cancel_during_hold():
    g = Gauge("9.0x10e-6")

    async def main():
        srv = await FakeIGServer(respond=g).start()
        ig = AsyncIG(host="127.0.0.1", port=srv.port, cfg=fast_cfg())
        evs: list = []
        stop = asyncio.Event()
        pump = asyncio.create_task(drain_events(ig, evs, stop))
        await asyncio.sleep(0.05)
        w = asyncio.create_task(ig.wait_for_base_pressure(1e-5, interval_ms=IV, hold_s=5.0))
        await _wait_status(evs, "유지 측정 시작")
        t0 = time.monotonic()
        await ig.cancel_wait()
        ok = await asyncio.wait_for(w, 5)
        dt = time.monotonic() - t0
        await asyncio.sleep(0.3)
        assert ig._hold_active is False and ig._hold_first_p is None
        stop.set()
        await pump
        await srv.stop()
        return ok, dt, evs, srv

    ok, dt, evs, srv = asyncio.run(main())
    assert ok is False
    assert dt < 3.0
    assert "SIG 0" in srv.lines
    assert not any(e.kind == "base_reached" for e in evs)


# ───────────────────────── 7. 한도 직전 도달 → 유지 측정 끝까지 ─────────────────────────
def test_7_reached_just_before_limit_hold_completes():
    g = Gauge("5.0x10e-5")
    limit = 0.8

    async def drv(ig, evs):
        await asyncio.sleep(limit - 0.25)
        g.val = "9.0x10e-6"

    ok, evs, srv, dt = asyncio.run(_run(g, 1e-5, hold_s=HOLD, driver=drv,
                                        cfg_over={"IG_WAIT_TIMEOUT": limit}))
    assert ok is True, _status(evs)[-8:]
    assert dt > limit
    assert not any(e.kind == "base_failed" for e in evs)


def test_7b_limit_still_applies_without_reaching():
    g = Gauge("5.0x10e-5")
    ok, evs, srv, dt = asyncio.run(_run(g, 1e-5, hold_s=HOLD, cfg_over={"IG_WAIT_TIMEOUT": 0.5}))
    assert ok is False
    assert any(e.kind == "base_failed" for e in evs)
    assert dt < 3.0


# ───────────────────────── 8. DataLogger · gdrive_logger ─────────────────────────
def _mk_dl(tmp_path):
    from controller.data_logger import DataLogger
    dl = DataLogger(ch=2, csv_dir=tmp_path, defer_fs_init=True)
    dl.start_new_log_session({"base_pressure": 1e-5, "process_name": "t"})
    return dl


def test_8_datalogger_uses_final_value(tmp_path):
    dl = _mk_dl(tmp_path)
    # 순서가 섞여 쌓인 readings(to_thread) — 최솟값은 1e-7
    for p in (5e-5, 1e-7, 9e-6, 7e-6):
        dl.log_ig_pressure(p)
    for p in (5e-5, 9e-6, 1e-7, 7e-6):
        dl.note_ig_pressure(p)
    dl.set_ig_base_final(7e-6)
    assert dl.resolve_base_pressure() == pytest.approx(7e-6)

    from util import gdrive_logger as G
    rows = G._build_data(2, dl, "op", "sub", "", None)
    assert rows and rows[0]["base_pressure"] == pytest.approx(7e-6)

def test_8b_failure_uses_last_read_then_recipe(tmp_path):
    dl = _mk_dl(tmp_path)
    for p in (5e-5, 1e-7, 3e-5):
        dl.log_ig_pressure(p)
        dl.note_ig_pressure(p)
    assert dl.resolve_base_pressure() == pytest.approx(3e-5)        # 대기 실패: 마지막으로 읽은 값
    from util import gdrive_logger as G
    assert G._build_data(2, dl, "op", "sub", "", None)[0]["base_pressure"] == pytest.approx(3e-5)

    dl.start_new_log_session({"base_pressure": 2e-6})               # 새 세션에서 초기화
    assert dl.ig_base_final is None and dl.ig_last_pressure is None
    assert dl.resolve_base_pressure() is None
    assert G._build_data(2, dl, "op", "sub", "", None)[0]["base_pressure"] == 2e-6   # 레시피 값


def test_8c_finalize_row_has_final_value(tmp_path, monkeypatch):
    """finalize_and_write_log 가 만든 CSV 행의 Base Pressure = 최종값(최솟값 아님)."""
    dl = _mk_dl(tmp_path)
    for p in (5e-5, 1e-7, 7e-6):
        dl.log_ig_pressure(p)
        dl.note_ig_pressure(p)
    dl.set_ig_base_final(7e-6)
    seen = []
    monkeypatch.setattr(dl, "_write_row_sync", lambda row: seen.append(row))
    dl.finalize_and_write_log(True)                                   # 루프 없음 → 동기 쓰기 경로
    assert seen and seen[0]["Base Pressure"] == f"{7e-6:.2e}"

    dl.start_new_log_session({"base_pressure": 4e-6})
    seen.clear()
    dl.finalize_and_write_log(False)
    assert seen[0]["Base Pressure"] == f"{4e-6:.2e}"                  # IG 값 없음 → 레시피




# ───────────────────────── 9. 챔버 연결 ─────────────────────────
def _cfg_adapter(mod):
    from runtime.chamber_runtime import _CfgAdapter
    return _CfgAdapter(mod=mod, ch=getattr(mod, "CH_ID", 1))


def test_9_cb_ig_wait_passes_interval_and_hold():
    from runtime.chamber_runtime import ChamberRuntime
    src = Path(_ROOT, "runtime", "chamber_runtime.py").read_text(encoding="utf-8")
    m = re.search(r"def cb_ig_wait\(base_pressure: float\) -> None:(.*?)def cb_ig_cancel", src, re.S)
    body = m.group(1)
    assert "interval_ms=self._process_ig_poll_interval_ms()" in body
    assert "hold_s=self._process_base_hold_s()" in body
    assert "IG_POLLING_INTERVAL_MS" not in body.split("ok = await")[1]

    logs = []
    fake = SimpleNamespace(cfg=_cfg_adapter(SimpleNamespace(PROCESS_IG_POLL_INTERVAL_MS=0,
                                                            PROCESS_BASE_PRESSURE_HOLD_S="x")),
                           append_log=lambda s, m: logs.append(m))
    assert ChamberRuntime._process_ig_poll_interval_ms(fake) == 1000
    assert ChamberRuntime._process_base_hold_s(fake) == 20.0
    assert len(logs) == 2


def test_9b_pump_saves_final_before_ig_ok():
    from runtime.chamber_runtime import ChamberRuntime
    from device.ig import IGEvent

    order = []

    class _IG:
        async def events(self):
            yield IGEvent(kind="pressure", pressure=9e-6)
            yield IGEvent(kind="base_reached", pressure=7e-6)

    dl = SimpleNamespace(
        note_ig_pressure=lambda p: order.append(("last", p)),
        set_ig_base_final=lambda p: order.append(("final", p)),
        log_ig_pressure=lambda p: None,
    )
    fake = SimpleNamespace(
        ig=_IG(), ch=1, data_logger=dl,
        _ig_in_use_by_pc=lambda: False,
        append_log=lambda s, m: None,
        _dl_fire_and_forget=lambda fn, *a: order.append(("dl", a[0])),
        process_controller=SimpleNamespace(on_ig_ok=lambda: order.append(("ok", None))),
    )
    asyncio.run(ChamberRuntime._pump_ig_events(fake))
    assert order == [("dl", 9e-6), ("last", 9e-6), ("final", 7e-6), ("ok", None)]


# ───────────────────────── 10. 실제 로더 ─────────────────────────
def _snapshot_mods():
    from lib import config_common as cfgc, config_ch1, config_ch2
    mods = (cfgc, config_ch1, config_ch2)
    return {m: dict(vars(m)) for m in mods}


def _restore_mods(snap):
    for m, d in snap.items():
        for k in list(vars(m)):
            if k not in d:
                delattr(m, k)
        for k, v in d.items():
            setattr(m, k, v)


def _equipment_settings_text() -> str:
    """수정 전(f130633) settings.json = 장비 파일 형태(새 키 없음, IG_POLLING_INTERVAL_MS=10000)."""
    out = subprocess.run(["git", "show", "f130633:config/settings.json"], cwd=_ROOT,
                         capture_output=True, timeout=30)
    if out.returncode != 0:
        pytest.skip("git 기준 파일을 읽을 수 없음")
    return out.stdout.decode("utf-8")


def test_10_loader_equipment_settings_gives_defaults(tmp_path):
    from lib import _config_loader, config_ch1, config_ch2
    from runtime.chamber_runtime import ChamberRuntime
    txt = _equipment_settings_text()
    assert "PROCESS_IG_POLL_INTERVAL_MS" not in txt and "PROCESS_BASE_PRESSURE_HOLD_S" not in txt
    assert re.search(r'"IG_POLLING_INTERVAL_MS":\s*10000', txt)
    snap = _snapshot_mods()
    try:
        p = tmp_path / "settings.json"
        p.write_text(txt, encoding="utf-8")
        res = _config_loader.check_and_load_settings(p, require_file=True)
        assert not res.problems, res.problems
        for mod in (config_ch1, config_ch2):
            fake = SimpleNamespace(cfg=_cfg_adapter(mod), append_log=lambda s, m: None)
            assert ChamberRuntime._process_ig_poll_interval_ms(fake) == 1000
            assert ChamberRuntime._process_base_hold_s(fake) == 20.0
            assert int(_cfg_adapter(mod).IG_POLLING_INTERVAL_MS) == 10000    # 기존 키는 그대로
    finally:
        _restore_mods(snap)


def test_10b_loader_ch2_only_override(tmp_path):
    from lib import _config_loader, config_ch1, config_ch2
    from runtime.chamber_runtime import ChamberRuntime
    txt = _equipment_settings_text()
    # ch2 구역 맨 앞에 새 키 2개를 넣는다
    i = txt.index('"ch2"')
    j = txt.index("{", i) + 1
    txt2 = txt[:j] + '\n    "PROCESS_BASE_PRESSURE_HOLD_S": 5.0,\n    "PROCESS_IG_POLL_INTERVAL_MS": 2000,' + txt[j:]
    snap = _snapshot_mods()
    try:
        p = tmp_path / "settings.json"
        p.write_text(txt2, encoding="utf-8")
        res = _config_loader.check_and_load_settings(p, require_file=True)
        assert not res.problems, res.problems
        f1 = SimpleNamespace(cfg=_cfg_adapter(config_ch1), append_log=lambda s, m: None)
        f2 = SimpleNamespace(cfg=_cfg_adapter(config_ch2), append_log=lambda s, m: None)
        assert ChamberRuntime._process_base_hold_s(f1) == 20.0
        assert ChamberRuntime._process_ig_poll_interval_ms(f1) == 1000
        assert ChamberRuntime._process_base_hold_s(f2) == 5.0
        assert ChamberRuntime._process_ig_poll_interval_ms(f2) == 2000
    finally:
        _restore_mods(snap)


def test_10c_current_settings_json_has_keys_in_ch_sections():
    txt = Path(_ROOT, "config", "settings.json").read_text(encoding="utf-8")
    i1, i2 = txt.index('"ch1"'), txt.index('"ch2"')
    common = txt[:i1]
    assert "PROCESS_BASE_PRESSURE_HOLD_S" not in common and "PROCESS_IG_POLL_INTERVAL_MS" not in common
    assert txt.count('"PROCESS_BASE_PRESSURE_HOLD_S": 20.0') == 2
    assert txt.count('"PROCESS_IG_POLL_INTERVAL_MS": 1000') == 2
    assert "PROCESS_BASE_PRESSURE_HOLD_POLL_MS" not in txt


def test_10d_sequence_golden_unchanged_from_f130633():
    for rel in ("tests/data/process_sequences_golden.json", "tests/data/thickness_time_mode_golden.json"):
        out = subprocess.run(["git", "show", f"f130633:{rel}"], cwd=_ROOT, capture_output=True, timeout=30)
        if out.returncode != 0:
            pytest.skip("git 기준 파일을 읽을 수 없음")
        assert Path(_ROOT, rel).read_bytes().replace(b"\r\n", b"\n") == out.stdout.replace(b"\r\n", b"\n")
