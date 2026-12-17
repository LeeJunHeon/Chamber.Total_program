# -*- coding: utf-8 -*-
"""메인 루프 멈춤 감지기(util/loop_stall_watch.py) — 2026-12-16 16:09 메인 루프 32초 정지 재발 시 원인 자동 기록.

1) 인위적 time.sleep 멈춤(경고 기준 초과) → 스택 파일에 1회만 기록(멈춘 함수가 스택에 보임),
   루프가 다시 돌면 "메인 루프 N.N초 멈춤 (스택: 파일명)" 1줄
2) 기준보다 짧은 멈춤·평소 동작에서는 아무것도 남기지 않는다
3) 두 번 멈추면 두 번 기록(멈춤마다 1회)
4) 설정 LOOP_STALL_WATCH_ENABLED=false 면 시작하지 않는다, stop 뒤에는 하트비트가 멈춘다
5) qasync(QEventLoop) 에서도 같은 동작
"""
import os
import re
import sys
import time
import asyncio
import threading
import contextlib

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
with contextlib.suppress(Exception):
    sys.stdout.reconfigure(encoding="utf-8")

import util.loop_stall_watch as lsw                                 # noqa: E402

_LINE = re.compile(r"^메인 루프 (\d+\.\d)초 멈춤 \(스택: (loop_stall_\d{8}\.log)\)$")


def _blocking_nas_call_simulation(sec: float) -> None:
    time.sleep(sec)       # 메인 스레드가 네트워크 호출에서 막힌 상황 흉내


async def _scenario(tmp_path, stalls, warn_s=0.6):
    logs = []
    w = lsw.LoopStallWatch(asyncio.get_running_loop(), warn_s=warn_s, log=logs.append, out_dir=tmp_path,
                           main_thread_id=threading.get_ident())
    w.start()
    try:
        await asyncio.sleep(0.8)
        for s in stalls:
            _blocking_nas_call_simulation(s)
            await asyncio.sleep(1.0)
    finally:
        w.stop()
    return w, logs


def test_1_stall_writes_stack_once_and_logs_recovery(tmp_path):
    w, logs = asyncio.run(_scenario(tmp_path, [2.0]))
    files = list(tmp_path.glob("loop_stall_*.log"))
    assert len(files) == 1
    text = files[0].read_text(encoding="utf-8")
    assert text.count("=====") == 2                               # 머리 줄 1개(===== … =====) = 스택 1회
    assert "_blocking_nas_call_simulation" in text and "time.sleep(sec)" in text
    assert w.stall_count == 1
    assert len(logs) == 1, logs
    m = _LINE.match(logs[0])
    assert m, logs[0]
    assert 1.8 <= float(m.group(1)) <= 3.0
    assert m.group(2) == files[0].name


def test_2_short_or_no_stall_leaves_nothing(tmp_path):
    w, logs = asyncio.run(_scenario(tmp_path, [0.2]))
    assert list(tmp_path.glob("*")) == [] and logs == [] and w.stall_count == 0


def test_3_each_stall_recorded_once(tmp_path):
    w, logs = asyncio.run(_scenario(tmp_path, [1.5, 1.5]))
    text = next(tmp_path.glob("loop_stall_*.log")).read_text(encoding="utf-8")
    assert text.count("=====") == 4
    assert w.stall_count == 2 and len(logs) == 2 and all(_LINE.match(x) for x in logs)


def test_4_disabled_and_stop(monkeypatch, tmp_path):
    from lib import config_common as cfgc
    monkeypatch.setattr(cfgc, "LOOP_STALL_WATCH_ENABLED", False, raising=False)

    async def _off():
        return lsw.start_loop_stall_watch(asyncio.get_running_loop(), log=lambda m: None)
    assert asyncio.run(_off()) is None

    monkeypatch.setattr(cfgc, "LOOP_STALL_WATCH_ENABLED", True, raising=False)
    monkeypatch.setattr(cfgc, "LOOP_STALL_WARN_S", 0.6, raising=False)
    monkeypatch.setattr(cfgc, "LOG_ROOT_DIR", str(tmp_path), raising=False)
    logs = []

    async def _on():
        w = lsw.start_loop_stall_watch(asyncio.get_running_loop(), log=logs.append)
        assert w is not None and w._warn_s == 0.6
        await asyncio.sleep(0.6)
        time.sleep(1.2)
        await asyncio.sleep(0.8)
        lsw.stop_loop_stall_watch()
        await asyncio.sleep(0.2)
        hb = w._hb
        await asyncio.sleep(1.2)
        assert w._hb == hb                                        # stop 뒤 하트비트 없음
    asyncio.run(_on())
    assert (tmp_path / "CH1&2_Server").is_dir()                   # LOG_ROOT_DIR\CH1&2_Server\loop_stall_YYYYMMDD.log
    assert len(list((tmp_path / "CH1&2_Server").glob("loop_stall_*.log"))) == 1
    assert len(logs) == 1 and _LINE.match(logs[0])


def test_5_qasync_loop(tmp_path):
    import qasync
    from PySide6.QtWidgets import QApplication
    app = QApplication.instance() or QApplication(sys.argv)
    loop = qasync.QEventLoop(app)
    asyncio.set_event_loop(loop)
    try:
        w, logs = loop.run_until_complete(_scenario(tmp_path, [1.5]))
    finally:
        asyncio.set_event_loop(None)
        with contextlib.suppress(Exception):
            loop.close()
    assert w.stall_count == 1 and len(logs) == 1 and _LINE.match(logs[0])


# ───────────────────────── 6 ─────────────────────────
def test_6_stall_line_goes_to_system_log_once(monkeypatch):
    """멈춤 1줄: SYSTEM 일자 로그 1번, CH1·CH2·PC 화면 로그 각 1번, 공정 중인 런타임만 공정 로그 파일.
    (예전: 런타임 append_log 가 공정 로그 파일이 없으면 SYSTEM 으로 보내 같은 줄이 SYSTEM 에 최대 4번)"""
    import ast
    import textwrap
    from pathlib import Path
    import runtime.chamber_runtime as CR
    import runtime.plasma_cleaning_runtime as PR
    from runtime.chamber_runtime import ChamberRuntime
    from runtime.plasma_cleaning_runtime import PlasmaCleaningRuntime

    system = []
    monkeypatch.setattr(CR, "_system_log_append", lambda s, m: system.append(("CR", s, m)))
    monkeypatch.setattr(PR, "_system_log_append", lambda s, m: system.append(("PR", s, m)))

    def _mk_ch(ch, file_open):
        c = ChamberRuntime.__new__(ChamberRuntime)
        c.ch = ch
        c.ui, c.file = [], []
        c._soon = lambda fn, *a: fn(*a)
        c._enqueue_ui_log = c.ui.append
        c._log_enqueue_nowait = c.file.append
        c._prestart_buf = []
        c._log_file_path = "C:/logs/run.txt" if file_open else None
        return c

    class _W:
        def __init__(self):
            self.lines = []

        def verticalScrollBar(self):
            class _SB:
                def value(self): return 0
                def maximum(self): return 0
                def setValue(self, v): pass
            return _SB()

        def appendPlainText(self, t):
            self.lines.append(t)

    def _mk_pc(file_open):
        p = PlasmaCleaningRuntime.__new__(PlasmaCleaningRuntime)
        p._on_loop_thread = lambda: True
        p._w_log = _W()
        p.file = []
        p._log_fp = object() if file_open else None
        p._runlog_buf = p.file
        return p

    src = Path(_ROOT, "main.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    fn_src = next(ast.get_source_segment(src, f) for n in ast.walk(tree)
                  if isinstance(n, ast.ClassDef) and n.name == "MainWindow"
                  for f in n.body if isinstance(f, ast.FunctionDef) and f.name == "_log_loop_stall")
    ns = {"contextlib": contextlib}
    exec(textwrap.dedent(fn_src), ns)

    class _Win:
        pass
    w = _Win()
    w.server = []
    w.server_page = type("SP", (), {"append_log": lambda self, t, m: w.server.append((t, m))})()
    w._system_log_append = lambda s, m: system.append(("MAIN", s, m))
    w.ch1, w.ch2, w.pc = _mk_ch(1, False), _mk_ch(2, True), _mk_pc(False)
    msg = "메인 루프 6.8초 멈춤 (스택: loop_stall_20261217.log)"
    ns["_log_loop_stall"](w, msg)

    assert system == [("MAIN", "WARN/LOOP", msg)]                              # SYSTEM 1번
    assert w.server == [("LOOP", f"WARN {msg}")]
    assert len(w.ch1.ui) == 1 and msg in w.ch1.ui[0] and w.ch1.file == [] and w.ch1._prestart_buf == []
    assert len(w.ch2.ui) == 1 and len(w.ch2.file) == 1 and msg in w.ch2.file[0]   # 공정 중 → 공정 로그 파일
    assert len(w.pc._w_log.lines) == 1 and msg in w.pc._w_log.lines[0] and w.pc.file == []
    # 시작했지만 공정 로그 파일이 아직 안 열린 구간 → 프리스타트 버퍼(그 공정 로그에 들어감), 대기 중이면 넣지 않음
    c3 = _mk_ch(1, False)
    c3._runner_state = "PREFLIGHT"
    c3.append_log_no_system("WARN/LOOP", msg)
    assert len(c3._prestart_buf) == 1 and msg in c3._prestart_buf[0] and c3.file == []
    pc2 = _mk_pc(True)
    pc2.append_log_no_system("WARN/LOOP", msg)
    assert len(pc2.file) == 1 and msg in pc2.file[0] and system == [("MAIN", "WARN/LOOP", msg)]
