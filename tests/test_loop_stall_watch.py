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
